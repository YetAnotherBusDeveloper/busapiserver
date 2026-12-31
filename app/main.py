from __future__ import annotations

import asyncio
from collections.abc import Sequence
import contextlib
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
import os
import threading
import time

from fastapi import FastAPI, Request
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette_compress import CompressMiddleware

from app.announcement_push import AnnouncementDispatcher
from app.api.admin import router as admin_router
from app.api.analytics import router as analytics_router
from app.api.announcements import router as announcements_router
from app.api.account_sync import router as account_sync_router
from app.api.auth import router as auth_router
from app.api.feedback import router as feedback_router
from app.api.legal import router as legal_router
from app.api.push import router as push_router
from app.api.public_bus import router as public_bus_router
from app.api.routes import WEB_ROOT, router
from app.api.metro import router as metro_router
from app.api.rail import router as rail_router
from app.api.bike import router as bike_router
from app.api.journeys import router as journeys_router
from app.api.city_buses import router as city_buses_router
from app.api.cluster import router as cluster_router
from app.api.integrations import router as integrations_router
from app.auth_service import DEFAULT_WEB_REDIRECT_URI
from app.city_buses import CityBusesService
from app.cluster.config import ClusterConfig
from app.cluster.middleware import ClusterMiddleware
from app.cluster.runtime import ClusterRuntime
from app.config import SUPERVISED_ENV_VAR, get_settings
from app.eta_observations import build_collector
from app.integrations.common import install_error_handler
from app.integrations.engine import IntegrationEngine
from app.db import (
    export_download_db_if_stale,
    init_app_db,
    init_db,
    migrate_app_tables_from_main,
    refresh_database_versions,
)
from app.logging_utils import get_logger, setup_logging, shutdown_logging
from app.ntpc_opendata import NtpcOpenDataClient
from app.taichung_ebus import TaichungEbusClient
from app.request_analytics import AnalyticsWriter, should_record_analytics
from app.request_budget import request_budget
from app.static_sync_control import StaticSyncCoordinator
from app.sync_realtime import RealtimeService, RouteBusesService
from app.sync_static import sync_static
from app.tdx_auth import TDXTokenManager
from app.tdx_client import TDXClient

LOGGER = get_logger("main")
# DELETE covers account deletion, unlinking, push and reminder removal.
# Only the Apple link start needs a cross-origin browser binding cookie.
CORS_ALLOW_METHODS = ("GET", "POST", "PATCH", "PUT", "DELETE")
# How often the scheduler thread surfaces to check for shutdown or a queued
# manual sync. Short enough that stopping the server is not perceptibly delayed.
_SCHEDULER_TICK_SECONDS = 1.0


def _next_monday_4am(now: datetime) -> datetime:
    scheduled = now.replace(hour=4, minute=0, second=0, microsecond=0)
    days_until_monday = (7 - now.weekday()) % 7
    if days_until_monday:
        scheduled = scheduled + timedelta(days=days_until_monday)
    if scheduled <= now:
        scheduled = scheduled + timedelta(days=7)
    return scheduled


def _reconcile_database_versions(settings, *, exact: bool = False) -> None:
    """Rebuild the download database and republish version numbers if data changed.

    Runs after startup rather than during it. The stored versions are already
    correct on a normal restart -- only sync_static changes static data, and it
    refreshes versions itself -- so this exists to catch a database replaced out
    of band while the server was down. Hashing 2.7 million rows to discover
    "nothing changed" is not worth blocking startup for.

    ``exact`` re-hashes everything instead of trusting file fingerprints; the
    snapshot publisher uses it when a copied database does not match its
    recorded content hash.
    """
    started = time.perf_counter()
    if export_download_db_if_stale(
        settings.db_path, settings.download_db_path, settings.app_db_path
    ):
        LOGGER.info("rebuilt download db at %s", settings.download_db_path)
    refresh_database_versions(
        settings.db_path,
        download_db_path=settings.download_db_path,
        city_db_paths={
            city: settings.city_db_path(city)
            for city in settings.tdx_cities
            if settings.city_db_path(city).exists()
        },
        app_db_path=settings.app_db_path,
        trust_fingerprints=not exact,
    )
    LOGGER.info(
        "database versions reconciled in %.2fs", time.perf_counter() - started
    )


def _publish_static_snapshot(app: FastAPI) -> None:
    """Primary in a cluster: publish a replica snapshot of the current versions.

    Runs on the scheduler thread, which is also the only thread that runs static
    syncs, so a snapshot never interleaves with a sync.
    """
    cluster = getattr(app.state, "cluster", None)
    if cluster is not None:
        cluster.after_static_change()


def _run_weekly_static_sync(app: FastAPI, stop_event: threading.Event) -> None:
    settings = app.state.settings
    coordinator: StaticSyncCoordinator = app.state.static_sync_coordinator
    cluster = getattr(app.state, "cluster", None)
    snapshot_interval = (
        cluster.config.snapshot_check_interval if cluster is not None else None
    )

    try:
        _reconcile_database_versions(settings)
    except Exception as exc:
        LOGGER.exception("database version reconcile failed: %s", exc)
    _publish_static_snapshot(app)
    next_snapshot_check = time.monotonic() + (snapshot_interval or 0)

    while not stop_event.is_set():
        now = datetime.now()
        target = _next_monday_4am(now)
        wait_seconds = max(0.0, (target - now).total_seconds())

        # Wait in short ticks on the trigger event so that both an admin-queued
        # run and a shutdown are noticed within a second. Servicing manual runs
        # on this thread is what keeps two syncs from racing over bus.db.tmp.
        deadline = time.monotonic() + wait_seconds
        triggered = False
        while not stop_event.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            if coordinator.wait_for_trigger(timeout=min(_SCHEDULER_TICK_SECONDS, remaining)):
                triggered = True
                break
            if snapshot_interval and time.monotonic() >= next_snapshot_check:
                # Catches versions changed outside this thread's own syncs.
                _publish_static_snapshot(app)
                next_snapshot_check = time.monotonic() + snapshot_interval

        if stop_event.is_set():
            break

        if triggered:
            coordinator.run_claimed(
                lambda *, cities, force: sync_static(settings, cities=cities, force=force)
            )
            _publish_static_snapshot(app)
            continue

        try:
            LOGGER.info("weekly static sync started")
            coordinator.begin_scheduled()
            sync_static(settings)
            coordinator.finish()
            LOGGER.info("weekly static sync completed")
            _publish_static_snapshot(app)
        except Exception as exc:
            coordinator.finish(exc)
            LOGGER.exception("weekly static sync failed: %s", exc)
            # Avoid tight error loop.
            if not stop_event.wait(timeout=60):
                continue


def _embedded_tunnel_token() -> str | None:
    """Token for the in-process tunnel, or None when it must not start.

    Under ``python -m app.supervisor`` the supervisor runs the connector and
    marks this process with ``YABUS_SUPERVISED=1`` (and an explicitly empty
    ``CLOUDFLARED_TUNNEL_TOKEN``). Both are in the environment before startup,
    and ``.env`` loading only fills absent variables, so a token kept in
    ``.env`` can never bring back an unsupervised second connector.
    """
    if (os.getenv(SUPERVISED_ENV_VAR) or "").strip().lower() in {"1", "true", "yes", "on"}:
        return None
    return os.getenv("CLOUDFLARED_TUNNEL_TOKEN") or None


async def _start_tunnel(app: FastAPI, token: str) -> None:
    """Embedded (single-process) tunnel connector.

    Kept for single-server deployments. Multi-server deployments should run
    the connector under ``python -m app.supervisor`` instead, which only
    exposes the node while it is ready and restarts the connector on crashes.
    """
    try:
        cluster = getattr(app.state, "cluster", None)
        if cluster is not None and cluster.config.is_replica:
            # Never put an uninitialised replica behind the shared hostname.
            while not cluster.readiness()[0]:
                await asyncio.sleep(2)
        from pycloudflared import Tunnel

        LOGGER.info("Starting Cloudflare tunnel...")
        tunnel = Tunnel(token=token)
        await asyncio.to_thread(tunnel.start, timeout=60)
        # Publish only once started, so a half-started tunnel is never stopped.
        app.state.tunnel = tunnel
        LOGGER.info("Cloudflare tunnel started successfully")
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        LOGGER.exception("Failed to start Cloudflare tunnel: %s", exc)


def _resolve_endpoint_template(request: Request) -> str | None:
    route = request.scope.get("route")
    route_template = getattr(route, "path", None)
    if not isinstance(route_template, str) or not route_template:
        return None
    return route_template


def _record_request_analytics_safe(request: Request, path: str, status_code: int) -> None:
    endpoint = _resolve_endpoint_template(request)
    if not should_record_analytics(endpoint):
        return

    writer = getattr(request.app.state, "analytics_writer", None)
    if writer is None:
        return

    try:
        writer.submit(
            method=request.method,
            endpoint=endpoint,
            path=path,
            status_code=status_code,
            user_agent=request.headers.get("user-agent"),
        )
    except Exception as exc:
        LOGGER.warning(
            "request analytics write failed method=%s path=%s status=%s error=%s",
            request.method,
            path,
            status_code,
            exc,
        )


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with contextlib.AsyncExitStack() as cleanup:
        cluster = _start_services(app, cleanup)
        async with app.state.mcp_lifespan():
            cluster.lifespan_ready = True
            try:
                yield
            finally:
                cluster.lifespan_ready = False


def _start_services(app: FastAPI, cleanup: contextlib.AsyncExitStack) -> ClusterRuntime:
    """Register teardown as we acquire resources, including during startup."""
    settings = app.state.settings
    log_dir = setup_logging(settings.project_dir)
    cleanup.callback(shutdown_logging)
    cluster = ClusterRuntime(
        settings, app.state.cluster_config, **(app.state.cluster_options or {})
    )
    # startup() itself starts several independent workers and may fail partway.
    cleanup.push_async_callback(cluster.ashutdown)
    cleanup.push_async_callback(asyncio.to_thread, cluster.shutdown)
    if cluster.is_app_data_authority:
        init_db(settings.db_path)
        init_app_db(settings.app_db_path)
        # One-time migration for deployments that stored application data in the
        # static database. Moves auth/analytics/announcement/feedback/sync rows into
        # the dedicated application database and drops the legacy tables.
        if migrate_app_tables_from_main(settings.db_path, settings.app_db_path):
            LOGGER.info("migrated legacy application tables into app db")
    else:
        # A replica never opens app.db: account data is served by the primary,
        # and static data comes from snapshot generations pulled from it.
        app.state.auth_token_resolver = cluster.auth_token_resolver
    cluster.startup()
    app.state.cluster = cluster

    # The download db export and version refresh run in the scheduler thread
    # once startup completes -- see _reconcile_database_versions.

    token_manager = TDXTokenManager(settings)
    cleanup.callback(token_manager.close)
    tdx_client = TDXClient(settings, token_manager)
    cleanup.callback(tdx_client.close)
    ntpc_opendata_client = NtpcOpenDataClient(request_timeout=settings.tdx_request_timeout)
    cleanup.callback(ntpc_opendata_client.close)
    taichung_ebus_client = TaichungEbusClient(
        base_url=settings.taichung_ebus_base_url,
        request_timeout=settings.taichung_ebus_timeout,
        cache_ttl_seconds=settings.taichung_ebus_cache_ttl,
    )
    cleanup.callback(taichung_ebus_client.close)
    route_buses_service = RouteBusesService(settings, tdx_client)
    city_buses_service = CityBusesService(settings, tdx_client)
    eta_observations = build_collector(settings)
    realtime_service = RealtimeService(
        settings,
        tdx_client,
        route_buses_service=route_buses_service,
        ntpc_opendata_client=ntpc_opendata_client,
        eta_observations=eta_observations,
        taichung_ebus_client=taichung_ebus_client,
    )
    scheduler_stop_event = threading.Event()
    static_sync_coordinator = StaticSyncCoordinator()
    # Static sync, version publication and snapshot publishing are primary-only:
    # replicas must never generate or bump versions themselves.
    scheduler_thread = (
        threading.Thread(
            target=_run_weekly_static_sync,
            args=(app, scheduler_stop_event),
            daemon=True,
            name="weekly-static-sync",
        )
        if cluster.is_app_data_authority
        else None
    )

    app.state.static_sync_coordinator = static_sync_coordinator
    app.state.log_dir = log_dir
    app.state.token_manager = token_manager
    app.state.tdx_client = tdx_client
    app.state.ntpc_opendata_client = ntpc_opendata_client
    app.state.taichung_ebus_client = taichung_ebus_client
    app.state.realtime_service = realtime_service
    app.state.route_buses_service = route_buses_service
    app.state.city_buses_service = city_buses_service
    app.state.scheduler_stop_event = scheduler_stop_event
    app.state.scheduler_thread = scheduler_thread
    app.state.tunnel = None
    app.state.tunnel_task = None
    # Replicas record into a local spool that is shipped to the primary.
    analytics_writer = AnalyticsWriter(cluster.analytics_db_path)
    app.state.analytics_writer = analytics_writer
    analytics_writer.start()
    cleanup.push_async_callback(asyncio.to_thread, analytics_writer.close)
    app.state.eta_observations = eta_observations
    if eta_observations is not None:
        eta_observations.start()
        cleanup.push_async_callback(asyncio.to_thread, eta_observations.close)

    dispatcher = AnnouncementDispatcher(settings) if cluster.is_app_data_authority else None
    app.state.announcement_dispatcher = dispatcher
    if dispatcher:
        dispatcher.start()
        cleanup.push_async_callback(asyncio.to_thread, dispatcher.stop)

    # Arrival reminders and remote trip-request expiry write app data, so only
    # the app-data authority runs them (a replica copy would double-deliver).
    integration_engine = (
        IntegrationEngine(
            settings,
            batch_snapshot_provider=realtime_service.get_batch_snapshots,
        )
        if cluster.is_app_data_authority and settings.reminder_engine_enabled
        else None
    )
    app.state.integration_engine = integration_engine
    if integration_engine is not None:
        integration_engine.start()
        cleanup.push_async_callback(asyncio.to_thread, integration_engine.stop)

    if scheduler_thread is not None:
        scheduler_thread.start()
        cleanup.push_async_callback(asyncio.to_thread, scheduler_thread.join, timeout=5)
    cleanup.callback(scheduler_stop_event.set)

    # Nothing in the app depends on the tunnel being up, so let it connect in the
    # background instead of holding startup open for it.
    tunnel_token = _embedded_tunnel_token()
    if tunnel_token is None and os.getenv(SUPERVISED_ENV_VAR):
        LOGGER.info("running under app.supervisor; embedded Cloudflare tunnel disabled")
    if tunnel_token:
        app.state.tunnel_task = asyncio.create_task(_start_tunnel(app, tunnel_token))
        cleanup.push_async_callback(_stop_tunnel, app)
    return cluster


async def _stop_tunnel(app: FastAPI) -> None:
    # Settle the start task before checking for a published connector.
    tunnel_task = app.state.tunnel_task
    if tunnel_task is not None and not tunnel_task.done():
        tunnel_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await tunnel_task
    tunnel = app.state.tunnel
    if tunnel is not None:
        try:
            await asyncio.to_thread(tunnel.stop)
            LOGGER.info("Cloudflare tunnel stopped")
        except Exception as exc:
            LOGGER.exception("Failed to stop Cloudflare tunnel: %s", exc)


class _ApiCors(CORSMiddleware):
    def __init__(self, app, *, allow_origins, **kwargs):
        super().__init__(app, allow_origins=allow_origins, **kwargs)
        # Flutter Web sends a bearer token, but the browser also needs to
        # accept Set-Cookie before leaving for Apple. Never enable credentialed
        # CORS for other routes, wildcard origins or development origins.
        web_origin = DEFAULT_WEB_REDIRECT_URI.rstrip("/")
        self.apple_link = CORSMiddleware(
            app,
            allow_origins=[web_origin] if web_origin in allow_origins else [],
            allow_credentials=True,
            allow_methods=["POST"],
            allow_headers=["Authorization", "Content-Type"],
        )

    async def __call__(self, scope, receive, send):
        if scope.get("path") == "/api/v1/auth/link/apple-start":
            return await self.apple_link(scope, receive, send)
        return await super().__call__(scope, receive, send)


def configure_cors(app: FastAPI, origins: Sequence[str]) -> None:
    if not origins:
        return

    app.add_middleware(
        _ApiCors,
        allow_origins=list(origins),
        # Account sync and account management require PUT and DELETE preflights.
        allow_methods=list(CORS_ALLOW_METHODS),
        allow_headers=["*"],
        expose_headers=["Retry-After"],
    )


def configure_response_compression(app: FastAPI) -> None:
    app.add_middleware(
        CompressMiddleware,
        minimum_size=500,
        brotli=True,
        brotli_quality=5,
        gzip=True,
        gzip_level=5,
        zstd=False,
    )


def create_app(
    settings=None,
    *,
    cluster_config: ClusterConfig | None = None,
    cluster_options: dict | None = None,
) -> FastAPI:
    """Build the API application.

    ``cluster_config`` defaults to ``ClusterConfig.from_env``; with no cluster
    variables set the node is a primary and behaves as a single server.
    ``cluster_options`` is passed to ``ClusterRuntime`` (tests inject HTTP
    transports there).
    """
    settings = settings or get_settings()
    cluster_config = cluster_config or ClusterConfig.from_env(settings)

    app = FastAPI(
        title="Bus API Server",
        lifespan=lifespan,
        docs_url="/info/docs",
        redoc_url="/info/redoc",
        openapi_url="/info/openapi.json",
    )
    app.state.settings = settings
    app.state.cluster_config = cluster_config
    app.state.cluster_options = cluster_options

    @app.exception_handler(RequestValidationError)
    async def validation_error(request: Request, exc: RequestValidationError):
        # Pydantic error inputs can contain the token, installation key or
        # even the entire JSON object. Never echo them through the proxy.
        path = request.url.path.rstrip("/")
        if path.startswith("/api/v1/push/") or path == "/api/v1/account/devices/current/push":
            return JSONResponse(
                {"detail": "Invalid push registration."}, status_code=422, headers={"Cache-Control": "no-store"}
            )
        return await request_validation_exception_handler(request, exc)

    # Innermost: decides per request whether a replica forwards it to the
    # primary. CORS, logging and compression all wrap it, so forwarded
    # responses get this node's CORS headers and compression.
    app.add_middleware(ClusterMiddleware)
    install_error_handler(app)
    configure_cors(app, settings.cors_origins)

    @app.middleware("http")
    async def log_requests(request: Request, call_next):
        started_at = time.perf_counter()
        client_host = request.client.host if request.client else "unknown"
        path = request.url.path
        status_code = 500

        try:
            with request_budget(settings.realtime_request_budget_seconds):
                response = await call_next(request)
            if path.rstrip("/") in {
                "/auth", "/auth/complete", "/account",
                "/api/v1/privacy-policy", "/api/v1/terms-of-service",
            }:
                response.headers["X-Robots-Tag"] = "noindex"
            status_code = response.status_code
        except Exception:
            duration_ms = (time.perf_counter() - started_at) * 1000
            LOGGER.exception(
                "request failed method=%s path=%s client=%s duration_ms=%.1f",
                request.method,
                path,
                client_host,
                duration_ms,
            )
            _record_request_analytics_safe(request, path, status_code)
            raise

        duration_ms = (time.perf_counter() - started_at) * 1000
        # Health probes run every few seconds; only failures are worth a line.
        if not (path.startswith("/health/") and status_code < 400):
            LOGGER.info(
                "request method=%s path=%s status=%s client=%s duration_ms=%.1f",
                request.method,
                path,
                status_code,
                client_host,
                duration_ms,
            )
        _record_request_analytics_safe(request, path, status_code)
        return response

    configure_response_compression(app)
    app.include_router(cluster_router)
    app.include_router(auth_router)
    app.include_router(admin_router)
    app.include_router(analytics_router)
    app.include_router(announcements_router)
    app.include_router(account_sync_router)
    app.include_router(feedback_router)
    app.include_router(legal_router)
    app.include_router(push_router)
    app.include_router(integrations_router)
    app.include_router(public_bus_router)
    app.include_router(router)
    app.include_router(city_buses_router)
    app.include_router(metro_router)
    app.include_router(rail_router)
    app.include_router(bike_router)
    app.include_router(journeys_router)
    app.mount(
        "/landing-assets",
        StaticFiles(directory=WEB_ROOT / "landing-assets"),
        name="landing-assets",
    )

    # Keep this last: the MCP ASGI app handles its protocol and OAuth routes after
    # FastAPI has matched the existing REST API and web pages.
    from app.mcp_server import install_mcp

    app.state.mcp_lifespan = install_mcp(app, settings)
    return app


settings = get_settings()
# get_settings() is lru_cache'd so this returns the same instance used in lifespan.
app = create_app(settings)
mcp_lifespan = app.state.mcp_lifespan
