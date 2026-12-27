import time
from dataclasses import dataclass
from datetime import UTC, datetime

import jwt

from provisioning.registry import Partner, Registry


@dataclass(frozen=True)
class Credential:
    partner_id: str
    factory_site_id: str
    line_id: str


class AuthError(Exception):
    def __init__(self, status: int, code: str, message: str, claims: dict | None = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.claims = claims or {}


def issue_token(
    partner: Partner,
    factory_site_id: str,
    line_id: str,
    ttl_seconds: int = 3600,
    issued_at: float | None = None,
) -> str:
    iat = int(issued_at if issued_at is not None else time.time())
    claims = {
        "sub": partner.partner_id,
        "site": factory_site_id,
        "line": line_id,
        "iat": iat,
        "exp": iat + ttl_seconds,
    }
    return jwt.encode(claims, partner.secret, algorithm="HS256")


def verify_token(token: str, registry: Registry) -> Credential:
    try:
        unverified = jwt.decode(token, options={"verify_signature": False})
    except jwt.InvalidTokenError as exc:
        raise AuthError(401, "invalid_token", "bearer token is not a valid JWT") from exc

    partner = registry.partner(str(unverified.get("sub", "")))
    if partner is None:
        raise AuthError(401, "unknown_partner", "token subject is not a registered partner")

    context = {
        "partner_id": partner.partner_id,
        "factory_site_id": unverified.get("site"),
        "line_id": unverified.get("line"),
    }
    try:
        claims = jwt.decode(
            token,
            partner.secret,
            algorithms=["HS256"],
            options={"require": ["exp", "sub", "site", "line"]},
        )
    except jwt.ExpiredSignatureError as exc:
        expired = datetime.fromtimestamp(unverified["exp"], UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        raise AuthError(401, "token_expired", f"credential expired at {expired}", context) from exc
    except jwt.InvalidTokenError as exc:
        raise AuthError(401, "invalid_token", "token signature or claims are invalid") from exc

    return Credential(claims["sub"], claims["site"], claims["line"])
