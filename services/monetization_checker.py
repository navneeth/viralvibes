"""Compare public creator signals and user-reported Studio metrics with YPP targets."""

from __future__ import annotations

import re
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlparse

_CHANNEL_ID_PATTERN = r"UC[A-Za-z0-9_-]{22}"
MONETIZATION_CACHE_VERSION = 1
MONETIZATION_CACHE_MAX_AGE = timedelta(days=31)


@dataclass(frozen=True)
class CreatorSignals:
    channel_id: str
    title: str
    thumbnail_url: str
    subscribers: int | None
    video_count: int
    lifetime_view_count: int
    country: str | None
    published_at: str | None
    recent_upload_count: int
    fetched_at: str
    is_cached: bool = False
    cache_stale: bool = False
    cached_public_thresholds: dict[str, bool | None] | None = None


@dataclass(frozen=True)
class StudioMetrics:
    qualified_watch_hours_365d: int | None = None
    qualified_shorts_views_90d: int | None = None


@dataclass(frozen=True)
class YPPTargetComparison:
    expanded_ypp: bool | None
    full_ypp_current: bool | None
    full_ypp_2027: bool | None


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

    if (
        len(value) <= 100
        and not value.startswith("@")
        and "://" not in value
        and "\n" not in value
        and "\r" not in value
    ):
        return _ChannelInput("name", value)

    raise MonetizationLookupError("Enter a valid YouTube channel URL, @handle, or UC channel ID.")


def _either_studio_path_met(
    metrics: StudioMetrics, watch_hours_target: int, shorts_views_target: int
) -> bool | None:
    watch_hours = metrics.qualified_watch_hours_365d
    shorts_views = metrics.qualified_shorts_views_90d
    if (watch_hours is not None and watch_hours >= watch_hours_target) or (
        shorts_views is not None and shorts_views >= shorts_views_target
    ):
        return True
    if watch_hours is not None and shorts_views is not None:
        return False
    return None


def compare_ypp_targets(signals: CreatorSignals, metrics: StudioMetrics) -> YPPTargetComparison:
    subscribers = signals.subscribers
    expanded_base_met = (
        subscribers is not None and subscribers >= 500 and signals.recent_upload_count >= 3
    )
    full_base_met = subscribers is not None and subscribers >= 1000

    def compare(base_met: bool, path_met: bool | None) -> bool | None:
        if subscribers is None:
            return None
        if not base_met:
            return False
        return path_met

    return YPPTargetComparison(
        expanded_ypp=compare(expanded_base_met, _either_studio_path_met(metrics, 3000, 3_000_000)),
        full_ypp_current=compare(full_base_met, _either_studio_path_met(metrics, 4000, 10_000_000)),
        full_ypp_2027=compare(full_base_met, _either_studio_path_met(metrics, 8000, 20_000_000)),
    )


def _parse_aware_datetime(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed


def _creator_is_eligible_for_checker(creator: dict[str, Any]) -> bool:
    return creator.get("sync_status") in {"synced", "synced_partial"} and not creator.get(
        "archived_at"
    )


def build_creator_signals_from_creator(
    raw_input: str, creator: dict[str, Any], *, allow_stale: bool = False
) -> CreatorSignals | None:
    """Build public channel signals from a fresh worker-synced creator row."""
    parse_channel_input(raw_input)
    if not _creator_is_eligible_for_checker(creator):
        return None

    channel_id = creator.get("channel_id")
    if not isinstance(channel_id, str) or not re.fullmatch(_CHANNEL_ID_PATTERN, channel_id):
        return None

    now = datetime.now(timezone.utc)
    signal_fetched_at = _parse_aware_datetime(creator.get("recent_uploads_90d_checked_at"))
    if signal_fetched_at is None or signal_fetched_at > now:
        return None
    upload_signal_stale = signal_fetched_at < now - timedelta(days=7)
    if upload_signal_stale and not allow_stale:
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
    if creator_fetched_at is None or creator_fetched_at > now:
        return None
    creator_signal_stale = creator_fetched_at < now - timedelta(days=30)
    if creator_signal_stale and not allow_stale:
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
    except (TypeError, ValueError):
        return None

    return CreatorSignals(
        channel_id=channel_id,
        title=creator.get("channel_name") or "YouTube Channel",
        thumbnail_url=creator.get("channel_thumbnail_url") or "",
        subscribers=subscribers,
        video_count=video_count,
        lifetime_view_count=lifetime_view_count,
        country=creator.get("country_code") or None,
        published_at=creator.get("published_at"),
        recent_upload_count=recent_upload_count,
        fetched_at=creator_fetched_at.isoformat(),
        cache_stale=upload_signal_stale or creator_signal_stale,
    )


def build_monetization_checker_cache(creator: dict[str, Any]) -> dict[str, Any] | None:
    """Build the versioned public checker cache from a fresh worker snapshot."""
    channel_id = creator.get("channel_id")
    if not isinstance(channel_id, str):
        return None
    signals = build_creator_signals_from_creator(channel_id, creator)
    if signals is None:
        return None

    comparison = compare_ypp_targets(signals, StudioMetrics())
    return {
        "version": MONETIZATION_CACHE_VERSION,
        "as_of": signals.fetched_at,
        "signals": asdict(signals),
        "public_thresholds": asdict(comparison),
    }


def build_creator_signals_from_cache(creator: dict[str, Any]) -> CreatorSignals | None:
    """Load a cached public result only when its channel identity is consistent."""
    if not _creator_is_eligible_for_checker(creator):
        return None
    cache = creator.get("monetization_checker_cache")
    if not isinstance(cache, dict) or cache.get("version") != MONETIZATION_CACHE_VERSION:
        return None
    cached_signals = cache.get("signals")
    if not isinstance(cached_signals, dict):
        return None

    channel_id = creator.get("channel_id")
    if cached_signals.get("channel_id") != channel_id:
        return None
    fetched_at = _parse_aware_datetime(cached_signals.get("fetched_at"))
    if fetched_at is None or fetched_at > datetime.now(timezone.utc):
        return None

    public_thresholds = cache.get("public_thresholds")
    if not isinstance(public_thresholds, dict):
        public_thresholds = None
    try:
        hidden_subscribers = bool(creator.get("hidden_subscriber_count"))
        signals = CreatorSignals(
            **{
                **cached_signals,
                "subscribers": None if hidden_subscribers else cached_signals.get("subscribers"),
                "is_cached": True,
                "cache_stale": monetization_checker_cache_is_stale(cache),
                "cached_public_thresholds": public_thresholds,
            }
        )
        if hidden_subscribers:
            signals = replace(
                signals,
                cached_public_thresholds=asdict(compare_ypp_targets(signals, StudioMetrics())),
            )
        return signals
    except (TypeError, ValueError):
        return None


def monetization_checker_cache_is_stale(
    cache: dict[str, Any] | None,
    *,
    now: datetime | None = None,
) -> bool:
    """Return whether the cached public result is missing or older than 31 days."""
    if not isinstance(cache, dict) or cache.get("version") != MONETIZATION_CACHE_VERSION:
        return True
    cached_signals = cache.get("signals")
    fetched_at = (
        _parse_aware_datetime(cached_signals.get("fetched_at"))
        if isinstance(cached_signals, dict)
        else None
    )
    current_time = now or datetime.now(timezone.utc)
    if fetched_at is None or fetched_at > current_time:
        return True
    return current_time - fetched_at > MONETIZATION_CACHE_MAX_AGE
