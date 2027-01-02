"""Health, service status and the node-to-node internal API."""

from __future__ import annotations

import hmac
import os

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, Response

from app.auth_service import authenticate_token
from app.cluster.snapshots import manifest_etag
from app.rate_limit import enforce_rate_limit

router = APIRouter()


def _runtime(request: Request):
    return getattr(request.app.state, "cluster", None)


@router.get("/health/live", include_in_schema=False)
async def health_live() -> dict[str, str]:
    """Liveness: the process and its event loop respond."""
    return {"status": "ok"}


@router.get("/health/ready", include_in_schema=False)
async def health_ready(request: Request) -> JSONResponse:
    """Readiness: safe to receive public traffic (startup done, static data present).

    The primary being unreachable does not make a replica unready: it keeps
    serving public data in guest mode.
    """
    runtime = _runtime(request)
    if runtime is None:
        return JSONResponse({"status": "not_ready", "reasons": ["starting"]}, status_code=503)
    ready, reasons = runtime.readiness()
    body = {
        "status": "ready" if ready else "not_ready",
        "role": runtime.config.role,
        "node_id": runtime.config.node_id,
        "mode": runtime.mode(),
    }
    if not ready:
        body["reasons"] = reasons
    return JSONResponse(body, status_code=200 if ready else 503, headers={"Cache-Control": "no-store"})


@router.get(
    "/api/v1/service-status",
    tags=["Service"],
    dependencies=[Depends(enforce_rate_limit)],
)
def service_status(request: Request) -> JSONResponse:
    """Role, mode (normal/guest), capabilities, static data generation and tunnel state."""
    runtime = _runtime(request)
    if runtime is None:
        raise HTTPException(status_code=503, detail="Service status is not available yet.")
    return JSONResponse(runtime.service_status(), headers={"Cache-Control": "no-store"})


@router.get("/health/deployment", include_in_schema=False)
def deployment_probe(request: Request) -> JSONResponse:
    """Node-local, read-only. Never accepts a shared tunnel response as identity."""
    key = os.environ.get("CONTROL_PROBE_KEY", "")
    if len(key) < 32 or not hmac.compare_digest(
        key.encode(), request.headers.get("x-control-probe", "").encode()
    ):
        raise HTTPException(status_code=404)
    runtime = _runtime(request)
    if runtime is None:
        raise HTTPException(status_code=503)
    from app.control_status import probe_status

    return JSONResponse(probe_status(runtime), headers={"Cache-Control": "no-store"})


def require_internal(request: Request):
    """Only authenticated node-to-node calls reach a primary's internal API.

    Everything else gets a 404 so the endpoints are not discoverable.
    """
    runtime = _runtime(request)
    if (
        runtime is None
        or not runtime.config.is_primary
        or not getattr(request.state, "internal_authenticated", False)
    ):
        raise HTTPException(status_code=404, detail="Not Found")
    return runtime


@router.get("/internal/v1/status", include_in_schema=False)
async def internal_status(runtime=Depends(require_internal)) -> dict:
    return runtime.internal_status()


@router.post("/internal/v1/auth/introspect", include_in_schema=False)
def internal_introspect(payload: dict, runtime=Depends(require_internal)) -> dict:
    from app.cluster.primary import principal_to_payload

    token = payload.get("token") if isinstance(payload, dict) else None
    if not isinstance(token, str) or not token.strip() or len(token) > 4096:
        return principal_to_payload(None)
    return principal_to_payload(authenticate_token(runtime.settings, token))


@router.get("/internal/v1/static/manifest", include_in_schema=False)
async def internal_static_manifest(request: Request, runtime=Depends(require_internal)) -> Response:
    publisher = runtime.publisher
    manifest = publisher.manifest if publisher is not None else None
    if manifest is None:
        raise HTTPException(status_code=404, detail="No static snapshot published yet.")
    etag = manifest_etag(manifest)
    if request.headers.get("if-none-match") == etag:
        return Response(status_code=304, headers={"ETag": etag})
    return JSONResponse(manifest, headers={"ETag": etag, "Cache-Control": "no-store"})


@router.get(
    "/internal/v1/static/generations/{generation}/{file_path:path}",
    include_in_schema=False,
)
def internal_static_file(generation: str, file_path: str, runtime=Depends(require_internal)):
    publisher = runtime.publisher
    path = publisher.generation_file(generation, file_path) if publisher is not None else None
    if path is None:
        raise HTTPException(status_code=404, detail="Not Found")
    return FileResponse(path, media_type="application/vnd.sqlite3")


@router.post("/internal/v1/analytics/ingest", include_in_schema=False)
def internal_analytics_ingest(payload: dict, runtime=Depends(require_internal)) -> dict:
    from app.cluster.analytics import IngestError, ingest_batch

    try:
        last_id = ingest_batch(runtime.settings.app_db_path, payload)
    except IngestError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"last_id": last_id}
