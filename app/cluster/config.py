"""Cluster role configuration (``SERVER_ROLE`` and friends).

Every variable is optional: with none of them set the node is a primary with
node id ``1`` and the server behaves exactly as a single-server deployment.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import ipaddress
import os
from pathlib import Path
import re
from urllib.parse import urlsplit

ROLE_PRIMARY = "primary"
ROLE_REPLICA = "replica"
VALID_ROLES = (ROLE_PRIMARY, ROLE_REPLICA)

MIN_INTERNAL_TOKEN_LENGTH = 32
MIN_REPLICA_SYNC_INTERVAL = 30
_NODE_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")


class ClusterConfigError(ValueError):
    """Raised for a cluster configuration that must not be started."""


def _env_float(name: str, default: float, *, minimum: float = 0.0) -> float:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise ClusterConfigError(f"{name} must be a number") from exc
    if value < minimum:
        raise ClusterConfigError(f"{name} must be >= {minimum}")
    return value


def _env_int(name: str, default: int, *, minimum: int = 0) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ClusterConfigError(f"{name} must be an integer") from exc
    if value < minimum:
        raise ClusterConfigError(f"{name} must be >= {minimum}")
    return value


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _hostname(url: str) -> str:
    try:
        return (urlsplit(url).hostname or "").lower().rstrip(".")
    except ValueError:
        return ""


def _is_private_host(host: str) -> bool:
    if host in {"localhost"} or host.endswith(".localhost"):
        return True
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    return address.is_private or address.is_loopback or address.is_link_local


@dataclass(frozen=True)
class ClusterConfig:
    role: str = ROLE_PRIMARY
    node_id: str = "1"
    primary_url: str = ""
    # repr=False keeps the secret out of logs, tracebacks and debug dumps.
    internal_token: str = field(default="", repr=False)
    data_dir: Path | None = None
    replica_sync_interval: float = 300.0
    replica_sync_retry_base: float = 15.0
    replica_sync_retry_max: float = 900.0
    replica_integrity_check: str = "full"
    replica_activation_grace: float = 60.0
    primary_request_timeout: float = 30.0
    primary_connect_timeout: float = 3.0
    primary_health_interval: float = 5.0
    primary_failure_threshold: int = 2
    primary_recovery_threshold: int = 2
    introspection_timeout: float = 2.0
    introspection_cache_ttl: float = 60.0
    introspection_negative_ttl: float = 30.0
    forward_max_body_bytes: int = 2 * 1024 * 1024
    analytics_spool_max_rows: int = 200_000
    analytics_ship_interval: float = 30.0
    snapshot_check_interval: float = 60.0
    allow_insecure_http: bool = False
    public_hostnames: tuple[str, ...] = ()
    supervisor_status_file: Path | None = None

    @property
    def is_primary(self) -> bool:
        return self.role == ROLE_PRIMARY

    @property
    def is_replica(self) -> bool:
        return self.role == ROLE_REPLICA

    @property
    def internal_api_enabled(self) -> bool:
        """Whether this node accepts internal (node-to-node) requests at all."""
        return bool(self.internal_token)

    @classmethod
    def from_env(cls, settings) -> "ClusterConfig":
        role = (os.getenv("SERVER_ROLE") or ROLE_PRIMARY).strip().lower()
        data_dir_raw = (os.getenv("CLUSTER_DATA_DIR") or "").strip()
        data_dir = (
            Path(data_dir_raw).resolve()
            if data_dir_raw
            else Path(settings.db_path).resolve().parent / "cluster"
        )
        hostnames = {
            host
            for host in (
                _hostname(getattr(settings, "auth_public_base_url", "") or ""),
                _hostname(getattr(settings, "app_public_base_url", "") or ""),
            )
            if host
        }
        for item in (os.getenv("CLUSTER_PUBLIC_HOSTNAMES") or "").split(","):
            item = item.strip().lower().rstrip(".")
            if item:
                hostnames.add(_hostname(item) if "://" in item else item)
        status_file_raw = (os.getenv("YABUS_SUPERVISOR_STATUS_FILE") or "").strip()
        config = cls(
            role=role,
            node_id=(os.getenv("SERVER_NODE_ID") or "1").strip(),
            primary_url=(os.getenv("PRIMARY_SERVER_URL") or "").strip().rstrip("/"),
            internal_token=(os.getenv("PRIMARY_INTERNAL_TOKEN") or "").strip(),
            data_dir=data_dir,
            replica_sync_interval=_env_float(
                "REPLICA_SYNC_INTERVAL", 300.0, minimum=MIN_REPLICA_SYNC_INTERVAL
            ),
            replica_sync_retry_base=_env_float("REPLICA_SYNC_RETRY_BASE", 15.0, minimum=1.0),
            replica_sync_retry_max=_env_float("REPLICA_SYNC_RETRY_MAX", 900.0, minimum=1.0),
            replica_integrity_check=(
                os.getenv("REPLICA_SYNC_INTEGRITY_CHECK") or "full"
            ).strip().lower(),
            replica_activation_grace=_env_float("REPLICA_ACTIVATION_GRACE", 60.0),
            primary_request_timeout=_env_float("PRIMARY_REQUEST_TIMEOUT", 30.0, minimum=1.0),
            primary_connect_timeout=_env_float("PRIMARY_CONNECT_TIMEOUT", 3.0, minimum=0.1),
            primary_health_interval=_env_float("PRIMARY_HEALTH_INTERVAL", 5.0, minimum=0.5),
            primary_failure_threshold=_env_int("PRIMARY_FAILURE_THRESHOLD", 2, minimum=1),
            primary_recovery_threshold=_env_int("PRIMARY_RECOVERY_THRESHOLD", 2, minimum=1),
            introspection_timeout=_env_float("AUTH_INTROSPECTION_TIMEOUT", 2.0, minimum=0.1),
            introspection_cache_ttl=_env_float("AUTH_INTROSPECTION_CACHE_TTL", 60.0),
            introspection_negative_ttl=_env_float("AUTH_INTROSPECTION_NEGATIVE_TTL", 30.0),
            forward_max_body_bytes=_env_int(
                "PRIMARY_FORWARD_MAX_BODY_BYTES", 2 * 1024 * 1024, minimum=1024
            ),
            analytics_spool_max_rows=_env_int(
                "REPLICA_ANALYTICS_SPOOL_MAX_ROWS", 200_000, minimum=1000
            ),
            analytics_ship_interval=_env_float("REPLICA_ANALYTICS_SHIP_INTERVAL", 30.0, minimum=1.0),
            allow_insecure_http=_env_bool("PRIMARY_ALLOW_INSECURE_HTTP"),
            public_hostnames=tuple(sorted(hostnames)),
            supervisor_status_file=Path(status_file_raw) if status_file_raw else None,
        )
        config.validate()
        return config

    def validate(self) -> None:
        if self.role not in VALID_ROLES:
            raise ClusterConfigError(
                f"SERVER_ROLE must be one of {', '.join(VALID_ROLES)}"
            )
        if not _NODE_ID_PATTERN.fullmatch(self.node_id):
            raise ClusterConfigError(
                "SERVER_NODE_ID must be 1-64 characters of letters, digits, '.', '_' or '-'"
            )
        if self.internal_token and len(self.internal_token) < MIN_INTERNAL_TOKEN_LENGTH:
            raise ClusterConfigError(
                f"PRIMARY_INTERNAL_TOKEN must be at least {MIN_INTERNAL_TOKEN_LENGTH} characters"
            )
        if self.replica_integrity_check not in {"full", "quick"}:
            raise ClusterConfigError("REPLICA_SYNC_INTEGRITY_CHECK must be 'full' or 'quick'")
        if self.is_primary:
            return

        if not self.internal_token:
            raise ClusterConfigError("a replica requires PRIMARY_INTERNAL_TOKEN")
        if not self.primary_url:
            raise ClusterConfigError("a replica requires PRIMARY_SERVER_URL")
        try:
            parts = urlsplit(self.primary_url)
            parts.port  # raises ValueError for a malformed port
        except ValueError as exc:
            raise ClusterConfigError("PRIMARY_SERVER_URL is not a valid URL") from exc
        if parts.scheme not in {"http", "https"} or not parts.hostname:
            raise ClusterConfigError("PRIMARY_SERVER_URL must be an http(s) URL with a host")
        if parts.username or parts.password:
            raise ClusterConfigError("PRIMARY_SERVER_URL must not contain credentials")
        if parts.query or parts.fragment:
            raise ClusterConfigError("PRIMARY_SERVER_URL must not contain a query or fragment")
        if parts.path not in ("", "/"):
            raise ClusterConfigError("PRIMARY_SERVER_URL must not contain a path")
        host = parts.hostname.lower().rstrip(".")
        if host in self.public_hostnames:
            # Through the shared tunnel hostname a "forwarded" request could be
            # routed straight back to a replica (or itself): a loop, and the
            # internal token would travel over the public edge.
            raise ClusterConfigError(
                "PRIMARY_SERVER_URL must be a dedicated primary endpoint, not the "
                "shared public hostname"
            )
        if parts.scheme == "http" and not (
            _is_private_host(host) or self.allow_insecure_http
        ):
            raise ClusterConfigError(
                "PRIMARY_SERVER_URL must use https unless it is a private/loopback "
                "address or PRIMARY_ALLOW_INSECURE_HTTP=1"
            )

    @property
    def generations_dir(self) -> Path:
        assert self.data_dir is not None
        return self.data_dir / "generations"

    @property
    def snapshots_dir(self) -> Path:
        assert self.data_dir is not None
        return self.data_dir / "snapshots"

    @property
    def analytics_spool_path(self) -> Path:
        assert self.data_dir is not None
        return self.data_dir / "analytics-spool.db"
