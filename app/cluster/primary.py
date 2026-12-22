"""Replica-side view of the primary: HTTP clients, health monitor, token checks."""

from __future__ import annotations

import asyncio
import hashlib
import random
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from http.cookiejar import CookieJar
from typing import Any

import httpx

from app.auth_service import AuthPrincipal
from app.cluster.config import ClusterConfig
from app.cluster.internal import INTERNAL_TOKEN_HEADER
from app.logging_utils import get_logger

LOGGER = get_logger("cluster.primary")

STATE_UNKNOWN = "unknown"
STATE_AVAILABLE = "available"
STATE_UNAVAILABLE = "unavailable"
# The primary answered but rejected our token or is not a primary: retrying
# will not help until an operator fixes the configuration.
STATE_MISCONFIGURED = "misconfigured"


class _DiscardingCookieJar(CookieJar):
    """A jar that never stores anything.

    httpx clients keep every Set-Cookie they see and replay it on later
    requests. A proxy client shared by all users must not: one user's session
    cookie would be attached to the next user's request.
    """

    def extract_cookies(self, response, request) -> None:  # noqa: D401
        return None

    def set_cookie(self, cookie) -> None:
        return None


class PrimaryClient:
    """httpx clients bound to the primary's dedicated endpoint."""

    def __init__(
        self,
        config: ClusterConfig,
        *,
        async_transport: httpx.AsyncBaseTransport | None = None,
        sync_transport: httpx.BaseTransport | None = None,
    ) -> None:
        self._config = config
        self._async_transport = async_transport
        self._sync_transport = sync_transport
        self._async_client: httpx.AsyncClient | None = None
        self._sync_client: httpx.Client | None = None
        self._sync_lock = threading.Lock()

    @property
    def base_url(self) -> str:
        return self._config.primary_url

    def _timeout(self, total: float | None = None) -> httpx.Timeout:
        return httpx.Timeout(
            total if total is not None else self._config.primary_request_timeout,
            connect=self._config.primary_connect_timeout,
        )

    def internal_headers(self) -> dict[str, str]:
        return {INTERNAL_TOKEN_HEADER: self._config.internal_token}

    def _client_kwargs(self) -> dict[str, Any]:
        return {
            "base_url": self._config.primary_url,
            "timeout": self._timeout(),
            # Redirects belong to the end user's client, not to us.
            "follow_redirects": False,
            # Never pick up HTTP(S)_PROXY / netrc credentials from the host.
            "trust_env": False,
            "cookies": _DiscardingCookieJar(),
        }

    def get_async(self) -> httpx.AsyncClient:
        """The shared async client; created on first use inside the server loop."""
        if self._async_client is None:
            limits = httpx.Limits(max_connections=200, max_keepalive_connections=50)
            self._async_client = httpx.AsyncClient(
                transport=self._async_transport, limits=limits, **self._client_kwargs()
            )
        return self._async_client

    def get_sync(self) -> httpx.Client:
        with self._sync_lock:
            if self._sync_client is None:
                self._sync_client = httpx.Client(
                    transport=self._sync_transport, **self._client_kwargs()
                )
            return self._sync_client

    def sync_request(
        self,
        method: str,
        path: str,
        *,
        timeout: float | None = None,
        **kwargs,
    ) -> httpx.Response:
        headers = dict(kwargs.pop("headers", None) or {})
        headers.update(self.internal_headers())
        return self.get_sync().request(
            method, path, headers=headers, timeout=self._timeout(timeout), **kwargs
        )

    async def aclose(self) -> None:
        client, self._async_client = self._async_client, None
        if client is not None:
            await client.aclose()

    def close(self) -> None:
        with self._sync_lock:
            client, self._sync_client = self._sync_client, None
        if client is not None:
            client.close()


@dataclass
class MonitorSnapshot:
    state: str
    since: float
    last_success_at: float | None
    last_failure_at: float | None
    last_error: str | None
    consecutive_failures: int
    consecutive_successes: int


class PrimaryMonitor:
    """Tracks whether the primary is reachable, with hysteresis.

    Active probes run on a background thread; forwarding and token checks also
    report their outcome so an outage is noticed without waiting for a probe.
    Callers never block on the monitor: ``state`` is a plain read.
    """

    def __init__(
        self,
        config: ClusterConfig,
        client: PrimaryClient,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._config = config
        self._client = client
        self._clock = clock
        self._lock = threading.Lock()
        self._state = STATE_UNKNOWN
        self._since = clock()
        self._last_success_at: float | None = None
        self._last_failure_at: float | None = None
        self._last_error: str | None = None
        self._failures = 0
        self._successes = 0
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._thread: threading.Thread | None = None
        self._listeners: list[Callable[[str, str], None]] = []
        self.primary_info: dict[str, Any] = {}

    # -- state ---------------------------------------------------------------
    @property
    def state(self) -> str:
        return self._state

    def is_available(self) -> bool:
        return self._state == STATE_AVAILABLE

    def should_attempt(self) -> bool:
        """Whether a request should even try the primary right now."""
        return self._state in (STATE_AVAILABLE, STATE_UNKNOWN)

    def add_listener(self, listener: Callable[[str, str], None]) -> None:
        self._listeners.append(listener)

    def snapshot(self) -> MonitorSnapshot:
        with self._lock:
            return MonitorSnapshot(
                state=self._state,
                since=self._since,
                last_success_at=self._last_success_at,
                last_failure_at=self._last_failure_at,
                last_error=self._last_error,
                consecutive_failures=self._failures,
                consecutive_successes=self._successes,
            )

    def _set_state(self, new_state: str) -> None:
        # Caller holds the lock.
        old_state = self._state
        if new_state == old_state:
            return
        self._state = new_state
        self._since = self._clock()
        LOGGER.warning(
            "primary state changed node_id=%s from=%s to=%s error=%s",
            self._config.node_id,
            old_state,
            new_state,
            self._last_error,
        )
        for listener in list(self._listeners):
            try:
                listener(old_state, new_state)
            except Exception:  # pragma: no cover - listener bugs must not kill probes
                LOGGER.exception("primary state listener failed")

    def record_success(self) -> None:
        with self._lock:
            self._successes += 1
            self._failures = 0
            self._last_success_at = self._clock()
            if self._state == STATE_UNKNOWN or (
                self._successes >= self._config.primary_recovery_threshold
            ):
                self._last_error = None
                self._set_state(STATE_AVAILABLE)

    def record_failure(self, error: str) -> None:
        """Confirm an external failure promptly, without probes waking themselves."""
        self._record_failure(error)
        self._wake.set()

    def _record_failure(self, error: str) -> None:
        with self._lock:
            self._failures += 1
            self._successes = 0
            self._last_failure_at = self._clock()
            self._last_error = error
            if self._state == STATE_UNKNOWN or (
                self._failures >= self._config.primary_failure_threshold
            ):
                self._set_state(STATE_UNAVAILABLE)

    def record_misconfigured(self, error: str) -> None:
        with self._lock:
            self._failures += 1
            self._successes = 0
            self._last_failure_at = self._clock()
            self._last_error = error
            self._set_state(STATE_MISCONFIGURED)

    # -- probing -------------------------------------------------------------
    def probe_once(self) -> str:
        try:
            response = self._client.sync_request(
                "GET",
                "/internal/v1/status",
                timeout=min(5.0, self._config.primary_request_timeout),
            )
        except httpx.TimeoutException:
            self._record_failure("timeout")
            return self._state
        except httpx.HTTPError:
            self._record_failure("connect_error")
            return self._state

        if response.status_code in (401, 403, 404):
            # 404: the internal API is disabled (no PRIMARY_INTERNAL_TOKEN there).
            self.record_misconfigured("internal_auth_rejected")
            return self._state
        if response.status_code == 508:
            self.record_misconfigured("forwarding_loop")
            return self._state
        if response.status_code != 200:
            self._record_failure(f"http_{response.status_code}")
            return self._state
        try:
            payload = response.json()
        except ValueError:
            self._record_failure("invalid_response")
            return self._state
        if not isinstance(payload, dict) or payload.get("role") != "primary":
            # A replica (or anything else) behind PRIMARY_SERVER_URL.
            self.record_misconfigured("not_a_primary")
            return self._state
        self.primary_info = {
            "node_id": payload.get("node_id"),
            "static_generation": payload.get("static_generation"),
        }
        self.record_success()
        return self._state

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._run, name="primary-monitor", daemon=True
        )
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self.probe_once()
            except Exception:  # pragma: no cover - defensive
                LOGGER.exception("primary probe crashed")
            interval = self._config.primary_health_interval
            # Small jitter so many replicas do not probe in lockstep.
            interval *= 1.0 + random.uniform(-0.1, 0.1)
            self._wake.wait(timeout=interval)
            self._wake.clear()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        thread, self._thread = self._thread, None
        if thread is not None:
            thread.join(timeout=10)


def _token_key(token: str) -> str:
    # Never keep raw bearer tokens as dict keys (they would show up in dumps).
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


class TokenIntrospector:
    """Resolves bearer tokens to principals by asking the primary.

    Results are cached briefly (positive and negative separately) and
    concurrent lookups of the same token share one request. Anything that is
    not a definite answer from the primary -- timeout, connection error, 5xx,
    guest mode -- yields ``(None, False)``: anonymous, never an error and never
    a revocation.
    """

    MAX_ENTRIES = 20_000
    MAX_PREFETCH = 32

    def __init__(
        self,
        config: ClusterConfig,
        client: PrimaryClient,
        monitor: PrimaryMonitor,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._config = config
        self._client = client
        self._monitor = monitor
        self._clock = clock
        self._cache: dict[str, tuple[float, AuthPrincipal | None]] = {}
        self._lock = threading.Lock()
        self._inflight: dict[str, asyncio.Future] = {}
        self._prefetch_tasks: set[asyncio.Task] = set()

    def cached(self, token: str) -> tuple[bool, AuthPrincipal | None]:
        """Cache-only lookup usable from any thread. Returns (hit, principal)."""
        if not self._monitor.is_available():
            return False, None
        key = _token_key(token)
        with self._lock:
            entry = self._cache.get(key)
            if entry is None:
                return False, None
            expires_at, principal = entry
            if expires_at <= self._clock():
                self._cache.pop(key, None)
                return False, None
            return True, principal

    def _store(self, key: str, principal: AuthPrincipal | None) -> None:
        ttl = (
            self._config.introspection_cache_ttl
            if principal is not None
            else self._config.introspection_negative_ttl
        )
        if ttl <= 0:
            return
        now = self._clock()
        with self._lock:
            if len(self._cache) >= self.MAX_ENTRIES:
                for stale_key in [k for k, (exp, _p) in self._cache.items() if exp <= now]:
                    self._cache.pop(stale_key, None)
                while len(self._cache) >= self.MAX_ENTRIES:
                    self._cache.pop(next(iter(self._cache)))
            self._cache[key] = (now + ttl, principal)

    def invalidate_all(self) -> None:
        with self._lock:
            self._cache.clear()

    def prefetch(self, token: str) -> None:
        """Warm the cache in the background without delaying the caller.

        Bounded so a flood of random tokens cannot turn into a flood of
        introspection requests; excess lookups are simply skipped (anonymous).
        """
        if not self._monitor.should_attempt():
            return
        if len(self._prefetch_tasks) >= self.MAX_PREFETCH:
            return
        if f"{_token_key(token)}:cached" in self._inflight:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        task = loop.create_task(self.resolve(token))
        self._prefetch_tasks.add(task)
        task.add_done_callback(self._prefetch_tasks.discard)

    async def resolve(self, token: str, *, fresh: bool = False) -> tuple[AuthPrincipal | None, bool]:
        """Return ``(principal, verified)``.

        ``verified`` is True only when the primary answered (now, or within the
        cache TTL unless ``fresh``). ``fresh`` bypasses the cache; use it for
        anything that grants privileges.
        """
        if not self._monitor.should_attempt():
            return None, False
        if not fresh:
            hit, principal = self.cached(token)
            if hit:
                return principal, True

        key = _token_key(token)
        inflight_key = f"{key}:{'fresh' if fresh else 'cached'}"
        future = self._inflight.get(inflight_key)
        if future is not None:
            return await asyncio.shield(future)

        loop = asyncio.get_running_loop()
        future = loop.create_future()
        self._inflight[inflight_key] = future
        try:
            result = await self._introspect(token, key)
            future.set_result(result)
            return result
        except BaseException as exc:
            if not future.done():
                future.set_result((None, False))
            if isinstance(exc, asyncio.CancelledError):
                raise
            LOGGER.exception("token introspection failed unexpectedly")
            return None, False
        finally:
            self._inflight.pop(inflight_key, None)

    async def _introspect(self, token: str, key: str) -> tuple[AuthPrincipal | None, bool]:
        client = self._client.get_async()
        try:
            response = await client.post(
                "/internal/v1/auth/introspect",
                json={"token": token},
                headers=self._client.internal_headers(),
                timeout=httpx.Timeout(
                    self._config.introspection_timeout,
                    connect=min(
                        self._config.primary_connect_timeout,
                        self._config.introspection_timeout,
                    ),
                ),
            )
        except httpx.TimeoutException:
            self._monitor.record_failure("timeout")
            return None, False
        except httpx.HTTPError:
            self._monitor.record_failure("connect_error")
            return None, False

        if response.status_code in (401, 403):
            self._monitor.record_misconfigured("internal_auth_rejected")
            return None, False
        if response.status_code != 200:
            if response.status_code >= 500:
                self._monitor.record_failure(f"http_{response.status_code}")
            return None, False
        try:
            payload = response.json()
        except ValueError:
            return None, False
        self._monitor.record_success()
        principal = _principal_from_payload(payload)
        self._store(key, principal)
        return principal, True


def _principal_from_payload(payload: Any) -> AuthPrincipal | None:
    if not isinstance(payload, dict) or payload.get("active") is not True:
        return None
    data = payload.get("principal")
    if not isinstance(data, dict):
        return None
    try:
        return AuthPrincipal(
            account_id=int(data["account_id"]),
            device_id=int(data["device_id"]),
            token_id=int(data["token_id"]),
            role=str(data["role"]),
        )
    except (KeyError, TypeError, ValueError):
        return None


def principal_to_payload(principal: AuthPrincipal | None) -> dict[str, Any]:
    if principal is None:
        return {"active": False}
    return {
        "active": True,
        "principal": {
            "account_id": principal.account_id,
            "device_id": principal.device_id,
            "token_id": principal.token_id,
            "role": principal.role,
        },
    }
