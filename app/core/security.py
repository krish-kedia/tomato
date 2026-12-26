"""JWT authentication, password hashing, RBAC dependencies, and HMAC webhook verification."""

import hashlib
import hmac
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import jwt
from fastapi import Depends, Header, Query, Request, status
from pwdlib import PasswordHash

from app.core.config import get_settings
from app.core.errors import AppError

password_hasher = PasswordHash.recommended()

VALID_ROLES = frozenset({"customer", "restaurant", "rider", "admin"})


@dataclass(frozen=True)
class Actor:
    """Authenticated caller identity extracted from JWT."""

    id: str
    role: str
    entity_id: str | None = None


def hash_password(password: str) -> str:
    """Hash a plain-text password using Argon2."""
    return password_hasher.hash(password)


def verify_password(password: str, password_hash: str) -> bool:
    """Verify a plain-text password against an Argon2 hash."""
    return password_hasher.verify(password, password_hash)


def create_access_token(
    actor_id: str,
    role: str,
    entity_id: str | None = None,
    expires_minutes: int | None = None,
) -> str:
    """Issue a signed JWT for an actor."""
    settings = get_settings()
    now = datetime.now(UTC)
    exp = now + timedelta(minutes=expires_minutes or settings.jwt_exp_minutes)
    payload: dict[str, Any] = {
        "sub": actor_id,
        "role": role,
        "iat": int(now.timestamp()),
        "exp": int(exp.timestamp()),
    }
    if entity_id is not None:
        payload["entity_id"] = entity_id
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def decode_access_token(token: str) -> Actor:
    """Decode and validate a JWT bearer token."""
    settings = get_settings()
    try:
        payload = jwt.decode(
            token,
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm],
        )
    except jwt.ExpiredSignatureError as exc:
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="TOKEN_EXPIRED",
            message="Authentication token has expired",
        ) from exc
    except jwt.InvalidTokenError as exc:
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="INVALID_TOKEN",
            message="Invalid authentication token",
        ) from exc

    sub = payload.get("sub")
    role = payload.get("role")
    if not sub or role not in VALID_ROLES:
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="INVALID_TOKEN_CLAIMS",
            message="Token missing valid subject or role",
        )
    return Actor(id=str(sub), role=str(role), entity_id=payload.get("entity_id"))


async def get_current_actor(
    authorization: str | None = Header(default=None, alias="Authorization"),
    token: str | None = Query(default=None),
) -> Actor:
    """Extract JWT from Authorization Bearer header (or ?token= for SSE EventSource)."""
    raw_token: str | None = None
    if authorization:
        parts = authorization.split(" ", 1)
        if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
            raise AppError(
                status_code=status.HTTP_401_UNAUTHORIZED,
                code="INVALID_AUTH_HEADER",
                message="Authorization header must use Bearer <token>",
            )
        raw_token = parts[1].strip()
    elif token:
        raw_token = token.strip()

    if not raw_token:
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="AUTHENTICATION_REQUIRED",
            message="Authentication token is required",
        )
    return decode_access_token(raw_token)


def require_roles(*roles: str):
    """Dependency factory enforcing that the caller holds one of the allowed roles."""
    allowed = frozenset(roles)

    async def _dependency(actor: Actor = Depends(get_current_actor)) -> Actor:
        if actor.role not in allowed:
            raise AppError(
                status_code=status.HTTP_403_FORBIDDEN,
                code="INSUFFICIENT_ROLE",
                message=f"Role '{actor.role}' is not permitted for this action",
                details={"allowed_roles": sorted(allowed)},
            )
        return actor

    return _dependency


def verify_webhook_signature(
    raw_body: bytes,
    signature_header: str | None,
    secret: str,
) -> int:
    """Verify X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, '<t>.<raw>')>.

    Returns parsed timestamp integer on success; raises AppError on failure.
    Per project rules, old timestamps are accepted so long as format and HMAC match.
    """
    if not signature_header:
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="MISSING_WEBHOOK_SIGNATURE",
            message="Missing X-Signature header",
        )

    parsed: dict[str, str] = {}
    for segment in signature_header.split(","):
        if "=" not in segment:
            continue
        k, v = segment.strip().split("=", 1)
        parsed[k.strip()] = v.strip()

    ts_str = parsed.get("t")
    v1_sig = parsed.get("v1")
    if not ts_str or not v1_sig:
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="MALFORMED_WEBHOOK_SIGNATURE",
            message="X-Signature must contain t=<unix seconds>,v1=<hex signature>",
        )

    try:
        ts_val = int(ts_str)
    except ValueError as exc:
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="MALFORMED_WEBHOOK_TIMESTAMP",
            message="Webhook signature timestamp t must be an integer",
        ) from exc

    signed_payload = f"{ts_val}.".encode() + raw_body
    expected_hex = hmac.new(
        secret.encode(),
        signed_payload,
        hashlib.sha256,
    ).hexdigest()

    if not hmac.compare_digest(v1_sig.lower(), expected_hex.lower()):
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="INVALID_WEBHOOK_SIGNATURE",
            message="Webhook signature verification failed",
        )
    return ts_val


async def get_client_ip(request: Request) -> str:
    """Extract client IP respecting X-Forwarded-For."""
    xff = request.headers.get("X-Forwarded-For")
    if xff:
        return xff.split(",")[0].strip()
    return request.client.host if request.client else "unknown"
