"""Protected import endpoint for licensed historical creator metric points."""

from __future__ import annotations

import hmac
import json
import logging
import os
from datetime import datetime, timezone

from starlette.responses import JSONResponse

import db as _db
from services.creator_metric_history import prepare_historical_metric_import

logger = logging.getLogger(__name__)
_MAX_BODY_BYTES = 1_000_000


async def import_creator_metric_history_route(req) -> JSONResponse:
    """Import dated observations from a source the operator is authorized to use."""
    expected_token = os.getenv("CREATOR_HISTORY_IMPORT_TOKEN", "")
    if not expected_token:
        return JSONResponse(
            {"error": "history import is not configured"},
            status_code=503,
            headers={"Cache-Control": "no-store"},
        )

    scheme, separator, supplied_token = req.headers.get("authorization", "").partition(" ")
    if (
        not separator
        or scheme.lower() != "bearer"
        or not hmac.compare_digest(supplied_token.encode("utf-8"), expected_token.encode("utf-8"))
    ):
        return JSONResponse(
            {"error": "unauthorized"},
            status_code=401,
            headers={"Cache-Control": "no-store"},
        )

    content_length = req.headers.get("content-length")
    if content_length and content_length.isdigit() and int(content_length) > _MAX_BODY_BYTES:
        return JSONResponse(
            {"error": "request body exceeds 1 MB"},
            status_code=413,
            headers={"Cache-Control": "no-store"},
        )

    raw_body = bytearray()
    async for chunk in req.stream():
        if len(raw_body) + len(chunk) > _MAX_BODY_BYTES:
            return JSONResponse(
                {"error": "request body exceeds 1 MB"},
                status_code=413,
                headers={"Cache-Control": "no-store"},
            )
        raw_body.extend(chunk)

    try:
        payload = json.loads(bytes(raw_body))
    except (TypeError, ValueError, json.JSONDecodeError):
        return JSONResponse(
            {"error": "request body must be valid JSON"},
            status_code=400,
            headers={"Cache-Control": "no-store"},
        )

    if not isinstance(payload, dict):
        return JSONResponse(
            {"error": "JSON body must be an object"},
            status_code=400,
            headers={"Cache-Control": "no-store"},
        )

    try:
        channel_id, points = prepare_historical_metric_import(
            payload,
            imported_at=datetime.now(timezone.utc),
            retention_approval_reference=payload.get("retention_approval_reference"),
        )
    except (ValueError, OverflowError) as error:
        return JSONResponse(
            {"error": str(error)},
            status_code=400,
            headers={"Cache-Control": "no-store"},
        )

    client = _db.supabase_client
    if not client:
        return JSONResponse(
            {"error": "database unavailable"},
            status_code=503,
            headers={"Cache-Control": "no-store"},
        )

    try:
        import_response = _db._db_execute(
            lambda: client.rpc(
                "import_creator_metric_snapshots",
                {"p_channel_id": channel_id, "p_rows": points},
            ).execute()
        )
    except Exception:
        logger.exception("Creator history import write failed for %s", channel_id)
        return JSONResponse(
            {"error": "history import could not be stored"},
            status_code=503,
            headers={"Cache-Control": "no-store"},
        )

    import_result = import_response.data
    if not isinstance(import_result, dict):
        logger.error("Creator history import returned an invalid result for %s", channel_id)
        return JSONResponse(
            {"error": "history import could not be stored"},
            status_code=503,
            headers={"Cache-Control": "no-store"},
        )
    if import_result.get("status") == "not_found":
        return JSONResponse(
            {"error": "eligible creator channel not found"},
            status_code=404,
            headers={"Cache-Control": "no-store"},
        )
    if import_result.get("status") == "ambiguous":
        return JSONResponse(
            {"error": "multiple eligible creators share this channel ID"},
            status_code=409,
            headers={"Cache-Control": "no-store"},
        )
    if import_result.get("status") != "imported":
        logger.error("Creator history import returned an unknown status for %s", channel_id)
        return JSONResponse(
            {"error": "history import could not be stored"},
            status_code=503,
            headers={"Cache-Control": "no-store"},
        )

    return JSONResponse(
        {
            "status": "imported",
            "channel_id": channel_id,
            "points_submitted": len(points),
            "points_inserted": import_result.get("points_inserted", 0),
            "source_key": points[0]["source_key"],
            "retention_basis": points[0]["retention_basis"],
            "retention_expires_at": points[0]["retention_expires_at"],
            "retention_approval_reference": points[0]["retention_approval_reference"],
        },
        headers={"Cache-Control": "no-store"},
    )
