"""Liveness and dependency-aware readiness endpoints.

``/livez`` answers only whether this process can serve HTTP. ``/readyz``
probes the two services required to accept real Lumilake work: FlowMesh and
lumid-data-app. ``/healthz`` is kept as a compatibility alias for readiness so
legacy load balancers no longer receive a false positive from a static body.
"""

import asyncio
import logging
from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from lumilake import envs

from lumilake_server.runtime.flowmesh_client import flowmesh_is_ready
from lumilake_server.utils.http_client import arequest

router = APIRouter(tags=["Health"])


async def _probe_flowmesh(logger: logging.Logger) -> dict[str, Any]:
    """Verify FlowMesh's dependency-aware readiness with a bounded call."""
    try:
        if not await flowmesh_is_ready(envs.LUMILAKE_READINESS_TIMEOUT_SECONDS):
            logger.warning("Readiness probe failed dependency=flowmesh")
            return {"ok": False, "reason": "not_ready"}
    except Exception as exc:
        # Do not include exception text: HTTP client errors can contain URLs and
        # credentials. The exception class is enough for server-side diagnosis.
        logger.warning(
            "Readiness probe failed dependency=flowmesh error_type=%s",
            type(exc).__name__,
        )
        return {"ok": False, "reason": "unavailable"}
    return {"ok": True}


async def _probe_lumid_data(logger: logging.Logger) -> dict[str, Any]:
    """Verify the data gateway's own dependency-aware readiness endpoint."""
    if not envs.LUMID_DATA_URL:
        return {"ok": False, "reason": "not_configured"}

    headers: dict[str, str] = {}
    if envs.LUMID_DATA_TOKEN:
        headers["Authorization"] = f"Bearer {envs.LUMID_DATA_TOKEN}"
    try:
        response = await arequest(
            "GET",
            f"{envs.LUMID_DATA_URL.rstrip('/')}/readyz",
            headers=headers,
            timeout=envs.LUMILAKE_READINESS_TIMEOUT_SECONDS,
        )
        payload = await response.json()
        if (
            response.status != 200
            or not isinstance(payload, dict)
            or payload.get("ok") is not True
        ):
            logger.warning(
                "Readiness probe failed dependency=lumid-data status=%s",
                response.status,
            )
            return {"ok": False, "reason": "not_ready"}
    except Exception as exc:
        logger.warning(
            "Readiness probe failed dependency=lumid-data error_type=%s",
            type(exc).__name__,
        )
        return {"ok": False, "reason": "unavailable"}
    return {"ok": True}


async def check_readiness(logger: logging.Logger) -> dict[str, Any]:
    """Return a stable, secret-free summary of mandatory dependencies."""
    flowmesh, lumid_data = await asyncio.gather(
        _probe_flowmesh(logger),
        _probe_lumid_data(logger),
    )
    checks = {"flowmesh": flowmesh, "lumid_data": lumid_data}
    return {
        "ok": all(check["ok"] for check in checks.values()),
        "service": "lumilake-server",
        "checks": checks,
    }


@router.get("/livez")
async def livez() -> dict[str, str | bool]:
    """Process liveness only; safe for a supervisor restart decision."""
    return {"ok": True, "service": "lumilake-server"}


@router.get("/readyz")
@router.get("/healthz", include_in_schema=False)
async def readyz(request: Request) -> JSONResponse:
    """Return 503 unless FlowMesh and lumid-data-app are both usable."""
    result = await check_readiness(request.app.state.logger)
    return JSONResponse(result, status_code=200 if result["ok"] else 503)
