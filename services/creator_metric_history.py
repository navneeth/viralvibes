"""Persistence helpers for time-bounded creator metric history."""

from __future__ import annotations

import hashlib
import logging
import re
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit, urlunsplit

logger = logging.getLogger(__name__)

_CHANNEL_ID_RE = re.compile(r"^UC[A-Za-z0-9_-]{22}$")
_PRECISIONS = {"exact", "rounded", "estimated"}
_MAX_IMPORT_POINTS = 500
_MAX_BIGINT = 9_223_372_036_854_775_807
_MAX_INTEGER = 2_147_483_647
_PUBLIC_DATA_RETENTION_DAYS = 29


def creator_metric_history_in_rollout(creator_id: str, rollout_percent: int | str = 1) -> bool:
    """Use a stable channel bucket for collection and profile exposure ramping."""
    try:
        percent = min(100, max(0, int(rollout_percent)))
    except (TypeError, ValueError):
        percent = 0
    if percent == 0 or not creator_id:
        return False
    if percent == 100:
        return True
    bucket = int.from_bytes(hashlib.sha256(creator_id.encode("utf-8")).digest()[:8], "big") % 100
    return bucket < percent


def prepare_historical_metric_import(
    payload: dict,
    *,
    imported_at: datetime | None = None,
    retention_approval_reference: str | None = None,
) -> tuple[str, list[dict]]:
    """Validate and normalize a licensed history import into database rows."""
    if not isinstance(payload, dict):
        raise ValueError("JSON body must be an object")

    channel_id = payload.get("channel_id")
    if not isinstance(channel_id, str) or not _CHANNEL_ID_RE.fullmatch(channel_id):
        raise ValueError("channel_id must be a YouTube channel ID")

    source_label = payload.get("source_label")
    if not isinstance(source_label, str) or not source_label.strip() or len(source_label) > 120:
        raise ValueError("source_label must contain 1 to 120 characters")
    source_label = source_label.strip()
    source_key_slug = re.sub(r"[^a-z0-9]+", "_", source_label.lower()).strip("_")[:100]
    if not source_key_slug:
        raise ValueError("source_label must contain letters or numbers")

    source_url = payload.get("source_url")
    if not isinstance(source_url, str) or len(source_url) > 500:
        raise ValueError("source_url must be an HTTPS URL no longer than 500 characters")
    try:
        parsed_url = urlsplit(source_url.strip())
        port = parsed_url.port
        hostname = parsed_url.hostname
        username = parsed_url.username
        password = parsed_url.password
    except ValueError as error:
        raise ValueError("source_url must be a valid HTTPS URL") from error
    if (
        parsed_url.scheme != "https"
        or not hostname
        or (port is not None and not 1 <= port <= 65535)
        or username is not None
        or password is not None
    ):
        raise ValueError("source_url must use HTTPS and must not contain credentials")
    source_url = urlunsplit(("https", parsed_url.netloc, parsed_url.path, "", ""))
    source_identity = f"{source_label.casefold()}|{source_url}"
    source_identity_hash = hashlib.sha256(source_identity.encode("utf-8")).hexdigest()[:16]

    if payload.get("rights_attested") is not True:
        raise ValueError("rights_attested must be true before importing or displaying history")
    rights_basis = payload.get("rights_basis")
    if not isinstance(rights_basis, str) or not rights_basis.strip() or len(rights_basis) > 500:
        raise ValueError("rights_basis must contain 1 to 500 characters")

    if retention_approval_reference is not None:
        if (
            not isinstance(retention_approval_reference, str)
            or not retention_approval_reference.strip()
            or len(retention_approval_reference) > 300
        ):
            raise ValueError("retention_approval_reference must contain 1 to 300 characters")
        retention_approval_reference = retention_approval_reference.strip()

    precision = payload.get("metric_precision", "rounded")
    if not isinstance(precision, str) or precision not in _PRECISIONS:
        raise ValueError("metric_precision must be exact, rounded, or estimated")

    points = payload.get("points")
    if not isinstance(points, list) or not 1 <= len(points) <= _MAX_IMPORT_POINTS:
        raise ValueError(f"points must contain 1 to {_MAX_IMPORT_POINTS} observations")

    now = imported_at or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    retention_approved = retention_approval_reference is not None
    retention_basis = "youtube_approved" if retention_approved else "public_api_30d"
    expires_at = (
        None
        if retention_approved
        else (now + timedelta(days=_PUBLIC_DATA_RETENTION_DAYS)).isoformat()
    )
    source_key = f"import:{source_key_slug[:90]}:{source_identity_hash}"
    seen_timestamps: set[str] = set()
    rows = []

    for point in points:
        if not isinstance(point, dict):
            raise ValueError("each point must be an object")
        observed_at = point.get("sampled_at")
        if not isinstance(observed_at, str):
            raise ValueError("each point requires an ISO-8601 sampled_at")
        try:
            sampled_at = datetime.fromisoformat(observed_at.replace("Z", "+00:00"))
            if sampled_at.tzinfo is None:
                sampled_at = sampled_at.replace(tzinfo=timezone.utc)
            sampled_at = sampled_at.astimezone(timezone.utc)
        except (ValueError, OverflowError) as error:
            raise ValueError("sampled_at must be valid ISO-8601") from error
        if sampled_at > now + timedelta(minutes=5):
            raise ValueError("sampled_at cannot be in the future")
        sampled_at_iso = sampled_at.isoformat()
        if sampled_at_iso in seen_timestamps:
            raise ValueError("points must not contain duplicate sampled_at values")
        seen_timestamps.add(sampled_at_iso)

        values = {
            "subscriber_count": point.get("subscriber_count"),
            "view_count": point.get("view_count"),
            "video_count": point.get("video_count"),
        }
        if all(value is None for value in values.values()):
            raise ValueError("each point must include at least one metric")
        for field, value in values.items():
            maximum = _MAX_INTEGER if field == "video_count" else _MAX_BIGINT
            if value is not None and (
                isinstance(value, bool)
                or not isinstance(value, int)
                or value < 0
                or value > maximum
            ):
                raise ValueError(f"{field} must be a non-negative integer")

        rows.append(
            {
                "sampled_at": sampled_at_iso,
                **values,
                "source_kind": "historical_import",
                "source_key": source_key,
                "source_label": source_label,
                "source_url": source_url,
                "metric_precision": precision,
                "retention_basis": retention_basis,
                "retention_expires_at": expires_at,
                "retention_approval_reference": retention_approval_reference,
                "rights_basis": rights_basis.strip(),
                "redistribution_allowed": True,
            }
        )

    return channel_id, rows


def persist_creator_metric_snapshot(
    client,
    *,
    creator_id: str,
    sampled_at: datetime,
    subscriber_count: int | None,
    view_count: int | None,
    video_count: int | None,
) -> bool:
    """Idempotently append a successful observation; never fail the parent sync."""
    if not client or all(value is None for value in (subscriber_count, view_count, video_count)):
        return False

    if sampled_at.tzinfo is None:
        sampled_at = sampled_at.replace(tzinfo=timezone.utc)
    row = {
        "creator_id": creator_id,
        "sampled_at": sampled_at.isoformat(),
        "subscriber_count": subscriber_count,
        "view_count": view_count,
        "video_count": video_count,
        "source_kind": "worker",
        "source_key": "youtube_data_api",
        "source_label": "YouTube Data API",
        "metric_precision": "reported",
        "retention_basis": "public_api_30d",
        "retention_expires_at": (
            sampled_at + timedelta(days=_PUBLIC_DATA_RETENTION_DAYS)
        ).isoformat(),
        "retention_approval_reference": None,
        "redistribution_allowed": True,
    }
    try:
        client.table("creator_metric_snapshots").upsert(
            row,
            on_conflict="creator_id,sampled_at,source_key",
            ignore_duplicates=True,
        ).execute()
        return True
    except Exception as error:
        logger.warning("Creator metric history write failed for %s: %s", creator_id, error)
        return False
