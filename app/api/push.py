from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    field_validator,
    model_validator,
)

from app.fcm import announcement_push_public_config, has_credentials
from app.push_registry import (
    EnrollmentPaused,
    RegistrationConflict,
    register_announcement_push_token,
    register_apns_token,
    unregister_installation,
)
from app.rate_limit import enforce_rate_limit, get_request_principal

router = APIRouter(tags=["push"], dependencies=[Depends(enforce_rate_limit)])


class FcmTarget(BaseModel):
    """Exactly one HTTP v1 target. A registration token is not a Firebase Installation ID."""

    model_config = ConfigDict(extra="forbid")

    token: str | None = Field(default=None, min_length=1, max_length=4096, repr=False)
    fid: str | None = Field(
        default=None, min_length=1, max_length=128, pattern=r"^[a-zA-Z0-9_-]+$", repr=False
    )
    installation_key: str | None = Field(default=None, pattern=r"^[a-f0-9]{64}$", repr=False)

    @model_validator(mode="after")
    def _validate_target(self):
        if (self.token is None) == (self.fid is None) or (self.token is not None and not self.token.strip()):
            raise ValueError("Supply exactly one FCM target.")
        if self.fid and not self.installation_key:
            raise ValueError("New installations require an installation key.")
        return self

    @property
    def target(self) -> str:
        return self.fid or (self.token or "").strip()

    @property
    def target_kind(self) -> str:
        return "fid" if self.fid else "token"


class PushTokenRegisterRequest(FcmTarget):
    platform: str = Field(min_length=1, max_length=16)
    apns_digest: str | None = Field(default=None, pattern=r"^[a-f0-9]{64}$", repr=False)
    environment: Literal["sandbox", "production"] | None = None
    enabled: StrictBool = True

    @field_validator("platform")
    @classmethod
    def _strip_required_text(cls, value: str) -> str:
        normalized = value.strip()
        if not normalized:
            raise ValueError("Field must not be empty.")
        return normalized


class ApnsTokenRegisterRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # APNs tokens are variable-length binary data, encoded as hex by the app.
    token: str = Field(max_length=1024, pattern=r"^(?:[0-9a-fA-F]{2})+$", repr=False)
    environment: Literal["sandbox", "production"]


@router.post("/api/v1/push/apns-token")
def register_apple_push_token(
    request: Request,
    payload: ApnsTokenRegisterRequest,
) -> dict[str, bool]:
    if not request.app.state.settings.legacy_apns_enabled:
        raise HTTPException(status_code=410, detail="Please update YABus.")
    register_apns_token(
        request.app.state.settings.app_db_path,
        token=payload.token.lower(),
        environment=payload.environment,
    )
    return {"ok": True}


@router.get("/api/v1/push/public-config")
def public_push_config(request: Request) -> dict:
    return announcement_push_public_config(request.app.state.settings)


@router.post("/api/v1/push/fcm-token")
def register_push_token(
    request: Request,
    payload: PushTokenRegisterRequest,
) -> dict[str, bool]:
    settings = request.app.state.settings
    principal = get_request_principal(request) if request.headers.get("authorization") else None
    try:
        register_announcement_push_token(
            settings.app_db_path,
            token=payload.target,
            target_kind=payload.target_kind,
            platform=payload.platform,
            user_agent=request.headers.get("user-agent"),
            installation_key=payload.installation_key,
            apns_digest=payload.apns_digest,
            environment=payload.environment,
            enabled=payload.enabled,
            login_id=principal.token_id if principal else None,
            admit_ios=settings.fcm_ios_enrollment_enabled and has_credentials(settings),
        )
    except EnrollmentPaused as exc:
        raise HTTPException(status_code=503, detail="iOS FCM enrollment unavailable.") from exc
    except RegistrationConflict as exc:
        raise HTTPException(status_code=409, detail="Registration unavailable.") from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return {"ok": True}


class ForgetInstallation(BaseModel):
    model_config = ConfigDict(extra="forbid")
    installation_key: str = Field(pattern=r"^[a-f0-9]{64}$", repr=False)
    account_only: StrictBool = False
    fid: str | None = Field(default=None, min_length=1, max_length=128, repr=False)


@router.delete("/api/v1/push/fcm-token")
def remove_push_token(request: Request, payload: ForgetInstallation) -> dict[str, bool]:
    unregister_installation(
        request.app.state.settings.app_db_path,
        payload.installation_key,
        account_only=payload.account_only,
        expected_fid=payload.fid,
    )
    return {"ok": True}
