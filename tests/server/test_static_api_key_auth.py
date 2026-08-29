import logging

import pytest
from fastapi import HTTPException
from lumilake import envs

from lumilake_server.hooks import IDENTITY_PROVIDERS
from lumilake_server.hooks.security import authenticate_token


@pytest.fixture(autouse=True)
def _without_identity_providers():
    snapshot = list(IDENTITY_PROVIDERS)
    IDENTITY_PROVIDERS.clear()
    yield
    IDENTITY_PROVIDERS.clear()
    IDENTITY_PROVIDERS.extend(snapshot)


@pytest.mark.asyncio
async def test_static_api_key_accepts_exact_bearer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(envs, "LUMILAKE_REQUIRE_IDENTITY_PROVIDER", False)
    monkeypatch.setattr(envs, "LUMILAKE_REQUIRE_API_KEY", True)
    monkeypatch.setattr(envs, "LUMILAKE_SERVER_API_KEY", "deployment-secret")

    principal = await authenticate_token(
        "deployment-secret", logging.getLogger("test.auth")
    )

    assert principal.principal_id == "admin"


@pytest.mark.asyncio
@pytest.mark.parametrize("token", ["", "wrong", "deployment-secret-extra"])
async def test_static_api_key_rejects_missing_or_wrong_bearer(
    token: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(envs, "LUMILAKE_REQUIRE_IDENTITY_PROVIDER", False)
    monkeypatch.setattr(envs, "LUMILAKE_REQUIRE_API_KEY", True)
    monkeypatch.setattr(envs, "LUMILAKE_SERVER_API_KEY", "deployment-secret")

    with pytest.raises(HTTPException) as exc_info:
        await authenticate_token(token, logging.getLogger("test.auth"))

    assert exc_info.value.status_code == 401


@pytest.mark.asyncio
async def test_static_api_key_default_remains_backward_compatible(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(envs, "LUMILAKE_REQUIRE_IDENTITY_PROVIDER", False)
    monkeypatch.setattr(envs, "LUMILAKE_REQUIRE_API_KEY", False)

    principal = await authenticate_token("", logging.getLogger("test.auth"))

    assert principal.principal_id == "admin"
