import time

import jwt
import pytest

from provisioning.auth import AuthError, issue_token, verify_token


def test_valid_token_yields_scoped_credential(registry):
    partner = registry.partner("emea-halden")
    credential = verify_token(issue_token(partner, "ORK1", "L03"), registry)
    assert (credential.partner_id, credential.factory_site_id, credential.line_id) == (
        "emea-halden",
        "ORK1",
        "L03",
    )


def test_expired_token_is_401_and_keeps_scope_for_logging(registry):
    partner = registry.partner("emea-halden")
    token = issue_token(partner, "ORK1", "L03", ttl_seconds=60, issued_at=time.time() - 3600)
    with pytest.raises(AuthError) as excinfo:
        verify_token(token, registry)
    error = excinfo.value
    assert (error.status, error.code) == (401, "token_expired")
    assert error.claims == {
        "partner_id": "emea-halden",
        "factory_site_id": "ORK1",
        "line_id": "L03",
    }
    assert "expired at" in error.message


def test_token_signed_with_another_partners_secret_is_rejected(registry):
    forged = jwt.encode(
        {"sub": "emea-halden", "site": "ORK1", "line": "L01", "exp": int(time.time()) + 600},
        registry.partner("us-lonestar").secret,
        algorithm="HS256",
    )
    with pytest.raises(AuthError) as excinfo:
        verify_token(forged, registry)
    assert (excinfo.value.status, excinfo.value.code) == (401, "invalid_token")


def test_unknown_partner(registry):
    token = jwt.encode({"sub": "emea-nobody", "exp": int(time.time()) + 600}, "x" * 32, "HS256")
    with pytest.raises(AuthError) as excinfo:
        verify_token(token, registry)
    assert excinfo.value.code == "unknown_partner"


def test_garbage_token(registry):
    with pytest.raises(AuthError) as excinfo:
        verify_token("not.a.jwt", registry)
    assert excinfo.value.code == "invalid_token"


def test_token_without_scope_claims_is_rejected(registry):
    partner = registry.partner("emea-halden")
    token = jwt.encode(
        {"sub": partner.partner_id, "exp": int(time.time()) + 600}, partner.secret, "HS256"
    )
    with pytest.raises(AuthError) as excinfo:
        verify_token(token, registry)
    assert excinfo.value.code == "invalid_token"
