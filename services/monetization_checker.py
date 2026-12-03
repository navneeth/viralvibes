"""Build a monetization readiness estimate from creator-worker database signals."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlparse

from utils.revenue_model import RevenueProfile, estimate_monthly_ad_revenue

_CHANNEL_ID_PATTERN = r"UC[A-Za-z0-9_-]{22}"


@dataclass(frozen=True)
class MonetizationResult:
    channel_id: str
    title: str
    thumbnail_url: str
    subscribers: int | None
    video_count: int
    lifetime_view_count: int
    country: str | None
    published_at: str | None
    recent_upload_count: int
    estimated_watch_hours: float | None
    estimated_shorts_views: int | None
    status: str
    status_label: str
    lower_tier_ready: bool
    full_tier_ready: bool
    earnings_low: float | None
    earnings_mid: float | None
    earnings_high: float | None
    model_version: str
    fetched_at: str


class MonetizationLookupError(Exception):
    pass


@dataclass(frozen=True)
class _ChannelInput:
    kind: str
    value: str


def parse_channel_input(raw: str) -> _ChannelInput:
    value = (raw or "").strip()
    if not value:
        raise MonetizationLookupError("Enter a YouTube channel URL or handle.")
    if len(value) > 300:
        raise MonetizationLookupError("Channel input is too long.")

    if re.fullmatch(_CHANNEL_ID_PATTERN, value):
        return _ChannelInput("id", value)

    parsed = urlparse(value if "://" in value else f"https://{value}")
    host = (parsed.hostname or "").lower().removeprefix("www.")
    if host in {"youtube.com", "m.youtube.com", "music.youtube.com", "youtu.be"}:
        path = parsed.path.rstrip("/")
        parts = [part for part in path.split("/") if part]
        if host == "youtu.be":
            raise MonetizationLookupError("Use a YouTube channel URL or handle, not a video URL.")
        if len(parts) >= 2 and parts[0].lower() == "channel":
            uc_match = re.fullmatch(_CHANNEL_ID_PATTERN, parts[1])
            if uc_match:
                return _ChannelInput("id", uc_match.group(0))
            raise MonetizationLookupError("The channel ID in this URL is not valid.")
        if parts:
            first = parts[0]
            if first.startswith("@"):
                return _ChannelInput("handle", first)
            if first.lower() in {"c", "user"} and len(parts) >= 2:
                return _ChannelInput("username" if first.lower() == "user" else "custom", parts[1])
        if parsed.path:
            raise MonetizationLookupError("Could not recognize this YouTube channel URL.")

    handle_match = re.fullmatch(r"@[A-Za-z0-9._-]{3,100}", value)
    if handle_match:
        return _ChannelInput("handle", value)

    if re.fullmatch(r"[A-Za-z0-9._-]{3,100}", value):
        return _ChannelInput("handle", value)

    raise MonetizationLookupError("Enter a valid YouTube channel URL, @handle, or UC channel ID.")


def evaluate_monetization(
    subscribers: int | None, recent_uploads: int, estimated_watch_hours: float | None
) -> tuple[str, str, bool, bool]:
    if subscribers is None:
        return "incomplete", "Subscriber Count Unavailable", False, False
    full_ready = (
        subscribers >= 1000 and estimated_watch_hours is not None and estimated_watch_hours >= 4000
    )
    lower_ready = (
        subscribers >= 500
        and recent_uploads >= 3
        and estimated_watch_hours is not None
        and estimated_watch_hours >= 3000
    )
    if subscribers < 500:
        return "sub_threshold", "Below 500-Subscriber Threshold", lower_ready, full_ready
    if full_ready:
        return "likely_full", "Public Signals Reach Full-Tier Targets", lower_ready, full_ready
    if lower_ready:
        return (
            "lower_tier_ready",
            "Public Signals Reach Lower-Tier Targets",
            lower_ready,
            full_ready,
        )
    return "approaching", "Below One or More Public Targets", lower_ready, full_ready


def _parse_aware_datetime(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed


def check_monetization_from_creator(
    raw_input: str, creator: dict[str, Any]
) -> MonetizationResult | None:
    """Use a fresh synced DB row and recent-video snapshot without YouTube API calls."""
    channel_input = parse_channel_input(raw_input)
    if creator.get("sync_status") not in {"synced", "synced_partial"} or creator.get("archived_at"):
        return None

    channel_id = creator.get("channel_id")
    if not isinstance(channel_id, str) or not re.fullmatch(_CHANNEL_ID_PATTERN, channel_id):
        return None

    now = datetime.now(timezone.utc)
    signal_fetched_at = _parse_aware_datetime(creator.get("recent_uploads_90d_checked_at"))
    if (
        signal_fetched_at is None
        or signal_fetched_at > now
        or signal_fetched_at < now - timedelta(days=7)
    ):
        return None
    try:
        recent_upload_count = int(creator.get("recent_uploads_90d_count"))
    except (TypeError, ValueError):
        return None
    if recent_upload_count not in {0, 1, 2, 3}:
        return None

    creator_fetched_at = _parse_aware_datetime(
        creator.get("last_synced_at") or creator.get("last_updated_at")
    )
    if creator_fetched_at is None:
        return None
    if creator_fetched_at > now or creator_fetched_at < now - timedelta(days=30):
        return None

    try:
        raw_subscribers = creator.get("current_subscribers")
        subscribers = (
            None
            if creator.get("hidden_subscriber_count") or raw_subscribers is None
            else int(raw_subscribers)
        )
        video_count = int(creator.get("current_video_count") or 0)
        lifetime_view_count = int(creator.get("current_view_count") or 0)
        age_days = float(creator.get("channel_age_days") or 0)
    except (TypeError, ValueError):
        return None
    if age_days <= 0:
        return None

    age_years = max(age_days / 365.25, 0.25)
    estimated_watch_hours = (
        lifetime_view_count / age_years * (5 / 60) if lifetime_view_count > 0 else None
    )
    status, status_label, lower_ready, full_ready = evaluate_monetization(
        subscribers, recent_upload_count, estimated_watch_hours
    )
    earnings = estimate_monthly_ad_revenue(
        RevenueProfile(
            subscribers=float(subscribers) if subscribers is not None and subscribers > 0 else None,
            total_views=float(lifetime_view_count),
            video_count=float(video_count),
            channel_age_years=age_years,
            country=creator.get("country_code") or None,
        )
    )

    result = MonetizationResult(
        channel_id=channel_id,
        title=creator.get("channel_name") or "YouTube Channel",
        thumbnail_url=creator.get("channel_thumbnail_url") or "",
        subscribers=subscribers,
        video_count=video_count,
        lifetime_view_count=lifetime_view_count,
        country=creator.get("country_code") or None,
        published_at=creator.get("published_at"),
        recent_upload_count=recent_upload_count,
        estimated_watch_hours=estimated_watch_hours,
        estimated_shorts_views=None,
        status=status,
        status_label=status_label,
        lower_tier_ready=lower_ready,
        full_tier_ready=full_ready,
        earnings_low=earnings.low_usd,
        earnings_mid=earnings.monthly_usd,
        earnings_high=earnings.high_usd,
        model_version=earnings.model_version,
        fetched_at=creator_fetched_at.isoformat(),
    )
    return result
