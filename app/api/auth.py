from __future__ import annotations

import hmac
import json
from pathlib import Path

from fastapi import APIRouter, BackgroundTasks, Depends, Form, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse, RedirectResponse
from pydantic import BaseModel, Field

from app import apple_auth
from app.auth_service import (
    AuthError,
    AuthFlowResult,
    AuthLoginResult,
    PendingAccountMergePreview,
    account_devices_payload,
    account_payload,
    build_authorization_url,
    build_error_redirect_url,
    build_link_redirect_url,
    build_login_redirect_url,
    complete_apple_native_login,
    complete_google_native_login,
    complete_oauth_flow,
    confirm_account_merge,
    create_oauth_state,
    consume_oauth_state,
    default_redirect_uri,
    delete_account,
    get_device_key,
    get_pending_account_merge,
    handle_apple_notification,
    link_apple_identity,
    normalize_redirect_uri,
    process_apple_token_revocations,
    revoke_all_tokens,
    revoke_token,
    validate_device_key,
    validate_platform,
    validate_provider,
)
from app.rate_limit import enforce_rate_limit, get_request_principal


router = APIRouter(tags=["auth"], dependencies=[Depends(enforce_rate_limit)])
WEB_ROOT = Path(__file__).resolve().parents[1] / "web"
APPLE_BROWSER_COOKIE = "__Host-yabus_apple_state"


def bind_apple_browser(response: Response, state: str, ttl: int) -> None:
    # Apple posts from another site; Lax cookies do not accompany form_post.
    response.set_cookie(
        APPLE_BROWSER_COOKIE, state, max_age=ttl, secure=True, httponly=True, samesite="none",
    )
    response.headers["Cache-Control"] = "no-store"
    response.headers["Referrer-Policy"] = "no-referrer"


class GoogleNativeLoginRequest(BaseModel):
    id_token: str = Field(min_length=1)
    device_key: str = Field(min_length=1)
    device_name: str = Field(default="")


class AppleCredentialRequest(BaseModel):
    identity_token: str = Field(min_length=1, max_length=8192)
    # The raw nonce; the identity token carries its SHA-256.
    nonce: str = Field(min_length=1, max_length=256)
    authorization_code: str = Field(default="", max_length=2048)
    # Apple shares the user's name only on the first authorization.
    display_name: str = Field(default="", max_length=200)


class AppleNativeLoginRequest(AppleCredentialRequest):
    device_key: str = Field(min_length=1)
    device_name: str = Field(default="")


class AppleNotificationRequest(BaseModel):
    # Apple's server-to-server notification: a JWT signed with Apple's keys.
    payload: str = Field(min_length=1, max_length=16384)


class OAuthLinkStartRequest(BaseModel):
    platform: str = Field(default="web", min_length=1)
    redirect: str = Field(default="")


class AccountMergeConfirmRequest(BaseModel):
    merge_token: str = Field(min_length=1)


@router.get("/auth", include_in_schema=False)
def auth_page() -> FileResponse:
    return _page_response("auth.html")


@router.get("/auth/complete", include_in_schema=False)
def auth_complete_page() -> FileResponse:
    return _page_response("auth_complete.html")


@router.get("/account", include_in_schema=False, response_model=None)
def account_page(request: Request) -> FileResponse | RedirectResponse:
    if get_request_principal(request) is None:
        return RedirectResponse("/auth", status_code=302)
    return _page_response("account.html")


@router.get("/api/v1/auth/discord-start")
def start_discord_login(
    request: Request,
    platform: str = Query(default="web"),
    redirect: str = Query(default=""),
    device_key: str = Query(...),
) -> RedirectResponse:
    return _start_oauth_login(
        request,
        provider="discord",
        platform=platform,
        redirect=redirect,
        device_key=device_key,
    )


@router.get("/api/v1/auth/apple-web-config")
def apple_web_config(request: Request) -> dict[str, bool]:
    return {"enabled": apple_auth.web_configured(request.app.state.settings)}


@router.get("/api/v1/auth/apple-start")
def start_apple_login(
    request: Request,
    device_key: str = Query(...),
    platform: str = Query(default="web"),
    redirect: str = Query(default=""),
) -> RedirectResponse:
    return _start_oauth_login(
        request, provider="apple", platform=platform, redirect=redirect, device_key=device_key
    )


@router.get("/api/v1/auth/google-start")
def start_google_login(
    request: Request,
    platform: str = Query(default="web"),
    redirect: str = Query(default=""),
    device_key: str = Query(...),
) -> RedirectResponse:
    return _start_oauth_login(
        request,
        provider="google",
        platform=platform,
        redirect=redirect,
        device_key=device_key,
    )


@router.get("/api/v1/auth/discord-callback")
def discord_callback(
    request: Request,
    code: str = Query(default=""),
    state: str = Query(default=""),
    error: str = Query(default=""),
) -> RedirectResponse:
    return _oauth_callback(
        request, provider="discord", code=code, state=state, error=error,
        user_agent=request.headers.get("user-agent"),
    )


@router.get("/api/v1/auth/google-callback")
def google_callback(
    request: Request,
    code: str = Query(default=""),
    state: str = Query(default=""),
    error: str = Query(default=""),
) -> RedirectResponse:
    return _oauth_callback(
        request, provider="google", code=code, state=state, error=error,
        user_agent=request.headers.get("user-agent"),
    )


@router.post("/api/v1/auth/google-native")
def google_native_login(request: Request, payload: GoogleNativeLoginRequest) -> dict[str, str]:
    try:
        result = complete_google_native_login(
            request.app.state.settings,
            id_token=payload.id_token,
            device_key=payload.device_key,
            device_name=payload.device_name.strip() or None,
        )
    except AuthError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.message) from exc
    return _login_result_payload(result)


@router.post("/api/v1/auth/apple-native")
def apple_native_login(request: Request, payload: AppleNativeLoginRequest) -> dict[str, str]:
    try:
        result = complete_apple_native_login(
            request.app.state.settings,
            identity_token=payload.identity_token,
            raw_nonce=payload.nonce,
            authorization_code=payload.authorization_code,
            device_key=payload.device_key,
            device_name=payload.device_name.strip() or None,
            display_name=payload.display_name.strip() or None,
        )
    except AuthError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.message) from exc
    return _login_result_payload(result)


def _apple_display_name(user: str) -> str | None:
    # This optional, first-authorization-only field is not proof of identity.
    try:
        profile = json.loads(user) if user else None
    except (ValueError, RecursionError):
        return None
    name = profile.get("name") if isinstance(profile, dict) else None
    if not isinstance(name, dict):
        return None
    given, family = name.get("firstName"), name.get("lastName")
    given = given.strip() if isinstance(given, str) else ""
    family = family.strip() if isinstance(family, str) else ""
    family_first = any("\u4e00" <= c <= "\u9fff" for c in family + given)
    full = family + given if family_first else f"{given} {family}"
    return full.encode("utf-8", errors="ignore").decode().strip()[:200] or None


@router.post("/api/v1/auth/apple-callback")
def apple_callback(
    request: Request,
    code: str = Form(default="", max_length=2048),
    state: str = Form(default="", max_length=128),
    error: str = Form(default="", max_length=256),
    user: str = Form(default="", max_length=8192),
) -> RedirectResponse:
    binding = request.cookies.get(APPLE_BROWSER_COOKIE, "")
    if not state or not hmac.compare_digest(binding.encode(), state.encode()):
        return RedirectResponse(
            "/auth#error=apple_browser_mismatch", status_code=303, headers={"Cache-Control": "no-store"}
        )
    failure = ""
    if error or not code.strip():
        failure = (
            "user_cancelled_authorize" if error == "user_cancelled_authorize" else "apple_sign_in_failed"
        )
    response = _oauth_callback(
        request, provider="apple", code=code, state=state, error=failure,
        user_agent=request.headers.get("user-agent"), apple_display_name=_apple_display_name(user),
    )
    # Never resubmit Apple's POST to the account page or web app.
    response.status_code = 303
    response.headers["Cache-Control"] = "no-store"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.delete_cookie(APPLE_BROWSER_COOKIE, secure=True, httponly=True, samesite="none")
    return response


@router.post("/api/v1/auth/link/apple-start")
def start_apple_link(
    request: Request, payload: OAuthLinkStartRequest, response: Response
) -> dict[str, str]:
    # Credentialed Flutter Web requests must link the bearer account, never
    # an unrelated session that happens to be open on the API hostname.
    scheme, _, bearer = request.headers.get("authorization", "").partition(" ")
    if scheme.lower() != "bearer" or not bearer.strip():
        raise HTTPException(status_code=401, detail="Authentication required.")
    return _start_oauth_link(
        request, provider="apple", platform=payload.platform, redirect=payload.redirect, response=response
    )


@router.post("/api/v1/auth/link/apple")
def link_apple(request: Request, payload: AppleCredentialRequest) -> dict[str, object]:
    principal = get_request_principal(request)
    if principal is None:
        raise HTTPException(status_code=401, detail="Authentication required.")
    try:
        result = link_apple_identity(
            request.app.state.settings,
            target_account_id=principal.account_id,
            identity_token=payload.identity_token,
            raw_nonce=payload.nonce,
            authorization_code=payload.authorization_code,
            display_name=payload.display_name.strip() or None,
        )
    except AuthError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.message) from exc
    return {
        "ok": True,
        "status": result.status,
        "provider": result.provider,
        "merge_token": result.merge_token or "",
    }


@router.post("/api/v1/auth/apple-notifications")
def apple_notifications(request: Request, body: AppleNotificationRequest) -> dict[str, object]:
    """Server-to-Server Notification Endpoint set on the App ID in the Apple
    Developer portal: Apple calls it when someone stops using their Apple ID
    with the app or deletes the Apple ID."""
    try:
        handle_apple_notification(request.app.state.settings, payload=body.payload)
    except AuthError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.message) from exc
    return {"ok": True}


@router.delete("/api/v1/auth/account")
def auth_delete_account(request: Request, background_tasks: BackgroundTasks) -> dict[str, object]:
    principal = get_request_principal(request)
    if principal is None:
        raise HTTPException(status_code=401, detail="Authentication required.")
    try:
        delete_account(request.app.state.settings, principal)
    except AuthError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.message) from exc
    # Revoke after the response; Apple being slow must not hold up deletion.
    background_tasks.add_task(process_apple_token_revocations, request.app.state.settings)
    return {"ok": True}


@router.get("/api/v1/auth/me")
def auth_me(request: Request) -> dict[str, object]:
    principal = get_request_principal(request)
    if principal is None:
        raise HTTPException(status_code=401, detail="Authentication required.")
    return account_payload(request.app.state.settings, principal)


@router.get("/api/v1/auth/devices")
def auth_devices(request: Request) -> dict[str, object]:
    principal = get_request_principal(request)
    if principal is None:
        raise HTTPException(status_code=401, detail="Authentication required.")
    return account_devices_payload(request.app.state.settings, principal)


@router.post("/api/v1/auth/link/discord-start")
def start_discord_link(request: Request, payload: OAuthLinkStartRequest) -> dict[str, str]:
    return _start_oauth_link(
        request,
        provider="discord",
        platform=payload.platform,
        redirect=payload.redirect,
    )


@router.post("/api/v1/auth/link/google-start")
def start_google_link(request: Request, payload: OAuthLinkStartRequest) -> dict[str, str]:
    return _start_oauth_link(
        request,
        provider="google",
        platform=payload.platform,
        redirect=payload.redirect,
    )


@router.get("/api/v1/auth/link/pending")
def auth_link_pending(
    request: Request,
    merge_token: str = Query(..., min_length=1),
) -> dict[str, object]:
    principal = get_request_principal(request)
    if principal is None:
        raise HTTPException(status_code=401, detail="Authentication required.")
    try:
        preview = get_pending_account_merge(
            request.app.state.settings,
            target_account_id=principal.account_id,
            merge_token=merge_token,
        )
    except AuthError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.message) from exc
    return _merge_preview_payload(preview)


@router.post("/api/v1/auth/link/confirm")
def auth_link_confirm(
    request: Request,
    payload: AccountMergeConfirmRequest,
    background_tasks: BackgroundTasks,
) -> dict[str, object]:
    principal = get_request_principal(request)
    if principal is None:
        raise HTTPException(status_code=401, detail="Authentication required.")
    try:
        result = confirm_account_merge(
            request.app.state.settings,
            target_account_id=principal.account_id,
            merge_token=payload.merge_token,
        )
    except AuthError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.message) from exc
    # The merged-away account may have had an Apple sign-in to revoke.
    background_tasks.add_task(process_apple_token_revocations, request.app.state.settings)
    return {
        "ok": True,
        "status": result.status,
        "provider": result.provider,
    }


@router.post("/api/v1/auth/logout")
def auth_logout(request: Request) -> dict[str, object]:
    principal = get_request_principal(request)
    if principal is None:
        raise HTTPException(status_code=401, detail="Authentication required.")
    revoke_token(request.app.state.settings, principal)
    return {"ok": True}


@router.post("/api/v1/auth/logout-all")
def auth_logout_all(request: Request) -> dict[str, object]:
    principal = get_request_principal(request)
    if principal is None:
        raise HTTPException(status_code=401, detail="Authentication required.")
    revoke_all_tokens(request.app.state.settings, principal)
    return {"ok": True}


def _start_oauth_login(
    request: Request,
    *,
    provider: str,
    platform: str,
    redirect: str,
    device_key: str,
) -> RedirectResponse:
    try:
        auth_provider = validate_provider(provider)
        auth_platform, redirect_uri = _resolve_redirect_uri(
            request,
            platform=platform,
            redirect=redirect,
            default_web_path="/auth/complete",
        )
        normalized_device_key = validate_device_key(device_key)
        settings = request.app.state.settings
        state = create_oauth_state(
            settings,
            provider=auth_provider,
            platform=auth_platform,
            redirect_uri=redirect_uri,
            device_key=normalized_device_key,
        )
        authorization_url = build_authorization_url(
            settings,
            provider=auth_provider,
            state=state,
        )
    except AuthError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.message) from exc

    response = RedirectResponse(authorization_url, status_code=302)
    if auth_provider == "apple":
        bind_apple_browser(response, state, settings.auth_state_ttl_seconds)
    return response


def _start_oauth_link(
    request: Request,
    *,
    provider: str,
    platform: str,
    redirect: str,
    response: Response | None = None,
) -> dict[str, str]:
    principal = get_request_principal(request)
    if principal is None:
        raise HTTPException(status_code=401, detail="Authentication required.")

    try:
        auth_provider = validate_provider(provider)
        auth_platform, redirect_uri = _resolve_redirect_uri(
            request,
            platform=platform,
            redirect=redirect,
            default_web_path="/account",
        )
        settings = request.app.state.settings
        state = create_oauth_state(
            settings,
            provider=auth_provider,
            platform=auth_platform,
            redirect_uri=redirect_uri,
            device_key=get_device_key(settings, principal.device_id),
            target_account_id=principal.account_id,
        )
        authorization_url = build_authorization_url(
            settings,
            provider=auth_provider,
            state=state,
        )
    except AuthError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.message) from exc

    if auth_provider == "apple":
        assert response is not None
        bind_apple_browser(response, state, settings.auth_state_ttl_seconds)
    return {"authorization_url": authorization_url}


def _oauth_callback(
    request: Request,
    *,
    provider: str,
    code: str,
    state: str,
    error: str,
    user_agent: str | None = None,
    apple_display_name: str | None = None,
) -> RedirectResponse:
    auth_provider = validate_provider(provider)
    settings = request.app.state.settings
    fallback_redirect = (
        f"{settings.auth_public_base_url}/auth" if provider == "apple" else default_redirect_uri("web")
    )
    if error:
        redirect_uri = fallback_redirect
        if state:
            try:
                redirect_uri = consume_oauth_state(
                    settings,
                    provider=auth_provider,
                    state=state,
                ).redirect_uri
            except AuthError:
                redirect_uri = fallback_redirect
        return RedirectResponse(
            build_error_redirect_url(redirect_uri, error),
            status_code=302,
        )
    if not code or not state:
        return RedirectResponse(
            build_error_redirect_url(fallback_redirect, "missing_code_or_state"),
            status_code=302,
        )

    try:
        result = complete_oauth_flow(
            settings,
            provider=auth_provider,
            code=code,
            state=state,
            user_agent=user_agent,
            apple_display_name=apple_display_name,
        )
    except AuthError as exc:
        return RedirectResponse(
            build_error_redirect_url(exc.redirect_uri or fallback_redirect, exc.message),
            status_code=302,
        )

    mcp_provider = getattr(request.app.state, "mcp_provider", None)
    if mcp_provider is not None:
        from app.mcp_auth import finish_login

        mcp_response = finish_login(mcp_provider, request, result)
        if mcp_response is not None:
            return mcp_response
    return _oauth_success_redirect(result)


def _login_result_payload(result: AuthLoginResult) -> dict[str, str]:
    return {
        "token": result.token,
        "account_id": str(result.account_id),
        "device_id": str(result.device_id),
        "role": result.role,
        "provider": result.provider,
        "display_name": result.display_name or "",
    }


def _page_response(name: str) -> FileResponse:
    return FileResponse(WEB_ROOT / name, media_type="text/html")


def _resolve_redirect_uri(
    request: Request,
    *,
    platform: str,
    redirect: str,
    default_web_path: str,
) -> tuple[str, str]:
    auth_platform = validate_platform(platform)
    if auth_platform == "web" and not redirect.strip():
        settings = request.app.state.settings
        return auth_platform, f"{settings.auth_public_base_url}{default_web_path}"
    return auth_platform, normalize_redirect_uri(redirect, auth_platform)


def _oauth_success_redirect(result: AuthFlowResult) -> RedirectResponse:
    if result.login_result is not None:
        redirect_url = build_login_redirect_url(result.redirect_uri, result.login_result)
    elif result.link_result is not None:
        redirect_url = build_link_redirect_url(result.redirect_uri, result.link_result)
    else:
        redirect_url = build_error_redirect_url(result.redirect_uri, "invalid_oauth_result")
    return RedirectResponse(redirect_url, status_code=302)


def _merge_preview_payload(preview: PendingAccountMergePreview) -> dict[str, object]:
    return {
    "provider": preview.provider,
    "target_account_id": str(preview.target_account_id),
    "source_account_id": str(preview.source_account_id),
    "expires_at": preview.expires_at,
    "active_device_count": preview.active_device_count,
    "source_identities": [
        {
        "provider": identity.provider,
        "email": identity.email,
        "display_name": identity.display_name,
        }
        for identity in preview.source_identities
    ],
    }
