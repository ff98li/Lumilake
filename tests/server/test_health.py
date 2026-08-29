import logging
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from lumilake_server import health
from lumilake_server.utils.http_client import AsyncHTTPResponse


def _client() -> TestClient:
    app = FastAPI()
    app.state.logger = logging.getLogger("test.health")
    app.include_router(health.router)
    return TestClient(app)


def test_livez_does_not_run_dependency_probes(monkeypatch: pytest.MonkeyPatch) -> None:
    probe = AsyncMock()
    monkeypatch.setattr(health, "check_readiness", probe)

    response = _client().get("/livez")

    assert response.status_code == 200
    assert response.json() == {"ok": True, "service": "lumilake-server"}
    probe.assert_not_awaited()


@pytest.mark.parametrize("path", ["/readyz", "/healthz"])
def test_readiness_routes_return_503_with_check_summary(
    path: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    result = {
        "ok": False,
        "service": "lumilake-server",
        "checks": {
            "flowmesh": {"ok": True, "workers_observed": 1},
            "lumid_data": {"ok": False, "reason": "unavailable"},
        },
    }
    monkeypatch.setattr(health, "check_readiness", AsyncMock(return_value=result))

    response = _client().get(path)

    assert response.status_code == 503
    assert response.json() == result


@pytest.mark.asyncio
async def test_flowmesh_probe_requires_ready_json(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    probe = AsyncMock(return_value=True)
    monkeypatch.setattr(health, "flowmesh_is_ready", probe)

    result = await health._probe_flowmesh(logging.getLogger("test.health"))

    assert result == {"ok": True}
    probe.assert_awaited_once_with(5.0)


@pytest.mark.asyncio
async def test_lumid_probe_requires_ready_json(monkeypatch: pytest.MonkeyPatch) -> None:
    response = AsyncHTTPResponse(
        status=200,
        headers={},
        content=b'{"ok": false}',
        url="http://data.invalid/readyz",
    )
    monkeypatch.setattr(health.envs, "LUMID_DATA_URL", "http://data.invalid")
    monkeypatch.setattr(health, "arequest", AsyncMock(return_value=response))

    result = await health._probe_lumid_data(logging.getLogger("test.health"))

    assert result == {"ok": False, "reason": "not_ready"}


@pytest.mark.asyncio
async def test_lumid_probe_accepts_gateway_readiness_contract(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    response = AsyncHTTPResponse(
        status=200,
        headers={},
        content=b'{"ok":true,"status":"ok","checks":{}}',
        url="http://data.invalid/readyz",
    )
    monkeypatch.setattr(health.envs, "LUMID_DATA_URL", "http://data.invalid")
    request = AsyncMock(return_value=response)
    monkeypatch.setattr(health, "arequest", request)

    result = await health._probe_lumid_data(logging.getLogger("test.health"))

    assert result == {"ok": True}
    request.assert_awaited_once()


@pytest.mark.asyncio
async def test_probe_errors_do_not_reach_response(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "super-secret-token"
    monkeypatch.setattr(
        health,
        "flowmesh_is_ready",
        AsyncMock(side_effect=RuntimeError(f"upstream?token={secret}")),
    )

    result = await health._probe_flowmesh(logging.getLogger("test.health"))

    assert result == {"ok": False, "reason": "unavailable"}
    assert secret not in str(result)
