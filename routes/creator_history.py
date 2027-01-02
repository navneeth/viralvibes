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
        or not hmac.compare_digest(supplied_token, expected_token)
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

    try:
        channel_id, points = prepare_historical_metric_import(
            payload,
            imported_at=datetime.now(timezone.utc),
            retention_approval_reference=payload.get("retention_approval_reference"),
        )
    except ValueError as error:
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
        creator_response = _db._db_execute_readonly(
            lambda: client.table("creators")
            .select("id,archived_at")
            .eq("channel_id", channel_id)
            .limit(1)
            .execute()
        )
    except Exception:
        logger.exception("Creator history import channel lookup failed")
        return JSONResponse(
            {"error": "database unavailable"},
            status_code=503,
            headers={"Cache-Control": "no-store"},
        )

    creator = (creator_response.data or [None])[0]
    if not creator or creator.get("archived_at") is not None:
        return JSONResponse(
            {"error": "active creator channel not found"},
            status_code=404,
            headers={"Cache-Control": "no-store"},
        )

    rows = [{"creator_id": creator["id"], **point} for point in points]
    try:
        _db._db_execute(
            lambda: client.table("creator_metric_snapshots")
            .upsert(
                rows,
                on_conflict="creator_id,sampled_at,source_key",
                ignore_duplicates=True,
            )
            .execute()
        )
    except Exception:
        logger.exception("Creator history import write failed for %s", channel_id)
        return JSONResponse(
            {"error": "history import could not be stored"},
            status_code=503,
            headers={"Cache-Control": "no-store"},
        )

    return JSONResponse(
        {
            "status": "imported",
            "channel_id": channel_id,
            "points_submitted": len(rows),
            "source_key": points[0]["source_key"],
            "retention_basis": points[0]["retention_basis"],
            "retention_expires_at": points[0]["retention_expires_at"],
            "retention_approval_reference": points[0]["retention_approval_reference"],
        },
        headers={"Cache-Control": "no-store"},
    )
