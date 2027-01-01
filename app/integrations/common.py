from __future__ import annotations

import json
import secrets
import time
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse


class IntegrationError(Exception):
    """An API error with a stable machine-readable ``code``.

    Rendered as ``{"detail": message, "code": code}``: the same shape the
    cluster layer uses for ``primary_unavailable``, so a client handles every
    account-feature failure with one parser.
    """

    def __init__(self, status_code: int, code: str, message: str, **extra: Any) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.extra = extra


async def _integration_error_handler(request: Request, exc: IntegrationError) -> JSONResponse:
    body: dict[str, Any] = {"detail": exc.message, "code": exc.code}
    body.update(exc.extra)
    return JSONResponse(body, status_code=exc.status_code, headers={"Cache-Control": "no-store"})


def install_error_handler(app: FastAPI) -> None:
    app.add_exception_handler(IntegrationError, _integration_error_handler)


def now_seconds() -> int:
    return int(time.time())


def check_source_quota(connection, table: str, *, account_id: int, source_client: str,
                       quota: tuple[int, int] | None, now: int) -> None:
    """Durable per-account budget for actions that push to a phone.

    Counted in app.db inside the caller's write transaction, so it holds across
    worker processes and restarts (the in-memory request limits do not).
    ``table`` is a fixed internal name, never caller input.
    """
    if quota is None:
        return
    limit, window = quota
    count = connection.execute(
        f"SELECT COUNT(*) AS c FROM {table} WHERE account_id = ? AND source_client = ? AND created_at > ?",
        (account_id, source_client, now - window),
    ).fetchone()["c"]
    if count >= limit:
        raise IntegrationError(
            429, "rate_limited", "Too many requests to your devices; try again later.", retry_after=window
        )


def new_public_id(prefix: str) -> str:
    """Unguessable identifier for rows a client refers to (trip requests, reminders)."""
    return f"{prefix}_{secrets.token_urlsafe(12)}"


def dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def loads_object(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}
