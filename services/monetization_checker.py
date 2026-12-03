"""YouTube monetization readiness lookup using public YouTube Data API data."""

from __future__ import annotations

import json
import os
import re
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse
from urllib.request import Request, urlopen

from utils.revenue_model import RevenueProfile, estimate_monthly_ad_revenue

CACHE_TTL_SECONDS = 24 * 60 * 60
_API_ROOT = "https://www.googleapis.com/youtube/v3"
_CHANNEL_ID_PATTERN = r"UC[A-Za-z0-9_-]{22}"
_CACHE: dict[str, tuple[float, "MonetizationResult"]] = {}
_CACHE_LOCK = threading.Lock()


@dataclass(frozen=True)
class MonetizationResult:
    channel_id: str
    title: str
    thumbnail_url: str
    subscribers: int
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


def _api_key() -> str:
    key = os.getenv("YOUTUBE_API_KEY_CREATORS") or os.getenv("YOUTUBE_API_KEY")
    if not key:
        raise MonetizationLookupError("YouTube API access is not configured.")
    return key


def _get_json(params: dict[str, str]) -> dict[str, Any]:
    api_path = params.pop("_path")
    query = urlencode({**params, "key": _api_key()})
    url = f"{_API_ROOT}/{api_path}?{query}"
    request = Request(
        url,
        headers={"Accept": "application/json", "User-Agent": "ViralVibes-Monetization-Checker/1.0"},
    )
    try:
        with urlopen(request, timeout=10) as response:
            payload = response.read()
        return json.loads(payload.decode("utf-8"))
    except Exception as exc:
        raise MonetizationLookupError("YouTube could not be reached. Please try again.") from exc


def _channel_request(channel_input: _ChannelInput) -> dict[str, Any]:
    params: dict[str, str] = {
        "_path": "channels",
        "part": "id,snippet,statistics,contentDetails,topicDetails",
        "maxResults": "1",
    }
    if channel_input.kind == "id":
        params["id"] = channel_input.value
    elif channel_input.kind == "handle":
        params["forHandle"] = channel_input.value
    elif channel_input.kind == "username":
        params["forUsername"] = channel_input.value
    else:
        payload = _get_json(
            {
                "_path": "search",
                "part": "snippet",
                "type": "channel",
                "q": channel_input.value,
                "maxResults": "5",
            }
        )
        items = payload.get("items") or []
        if not items:
            return {"items": []}
        params["id"] = items[0]["snippet"]["channelId"]
    return _get_json(params)


def _count_recent_uploads(uploads_playlist_id: str | None, now: datetime) -> int:
    if not uploads_playlist_id:
        return 0
    payload = _get_json(
        {
            "_path": "playlistItems",
            "part": "snippet,contentDetails",
            "playlistId": uploads_playlist_id,
            "maxResults": "50",
        }
    )
    cutoff = now.timestamp() - 90 * 24 * 60 * 60
    count = 0
    for item in payload.get("items") or []:
        snippet = item.get("snippet") or {}
        published = snippet.get("publishedAt") or (item.get("contentDetails") or {}).get(
            "videoPublishedAt"
        )
        if not published:
            continue
        try:
            published_dt = datetime.fromisoformat(published.replace("Z", "+00:00"))
        except ValueError:
            continue
        if published_dt.timestamp() >= cutoff:
            count += 1
    return count


def evaluate_monetization(
    subscribers: int, recent_uploads: int, estimated_watch_hours: float | None
) -> tuple[str, str, bool, bool]:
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
        return "sub_threshold", "Sub-Threshold", lower_ready, full_ready
    if full_ready:
        return "likely_full", "Likely Full Monetization Ready", lower_ready, full_ready
    if lower_ready:
        return "lower_tier_ready", "Lower-Tier Features Ready", lower_ready, full_ready
    return "approaching", "Approaching YPP Threshold", lower_ready, full_ready


def _estimate_watch_hours(view_count: int, published_at: str | None, now: datetime) -> float | None:
    if view_count <= 0 or not published_at:
        return None
    try:
        published = datetime.fromisoformat(published_at.replace("Z", "+00:00"))
    except ValueError:
        return None
    age_years = max((now - published).total_seconds() / (365.25 * 24 * 60 * 60), 0.25)
    lifetime_average_annual_views = view_count / age_years
    # Explicit public-data proxy: 5-minute average watch time, 100% public long-form.
    # It deliberately excludes Shorts and cannot verify qualified watch hours.
    return lifetime_average_annual_views * (5 / 60)


def check_monetization(raw_input: str) -> MonetizationResult:
    channel_input = parse_channel_input(raw_input)
    if channel_input.kind == "id":
        cache_key = channel_input.value
    else:
        cache_key = f"{channel_input.kind}:{channel_input.value.strip().lower()}"

    now = datetime.now(timezone.utc)
    with _CACHE_LOCK:
        cached = _CACHE.get(cache_key)
        if cached and now.timestamp() - cached[0] < CACHE_TTL_SECONDS:
            return cached[1]

    payload = _channel_request(channel_input)
    items = payload.get("items") or []
    if not items:
        raise MonetizationLookupError("Channel not found. Check the URL or handle and try again.")

    item = items[0]
    channel_id = item.get("id")
    if not isinstance(channel_id, str) or not re.fullmatch(r"UC[A-Za-z0-9_-]{22}", channel_id):
        raise MonetizationLookupError("YouTube returned an invalid channel identifier.")

    with _CACHE_LOCK:
        cached = _CACHE.get(channel_id)
        if cached and now.timestamp() - cached[0] < CACHE_TTL_SECONDS:
            return cached[1]

    snippet = item.get("snippet") or {}
    statistics = item.get("statistics") or {}
    content_details = item.get("contentDetails") or {}
    subscribers = int(statistics.get("subscriberCount") or 0)
    video_count = int(statistics.get("videoCount") or 0)
    lifetime_view_count = int(statistics.get("viewCount") or 0)
    published_at = snippet.get("publishedAt")
    thumbnails = snippet.get("thumbnails") or {}
    thumbnail_url = (
        thumbnails.get("high", {}).get("url")
        or thumbnails.get("medium", {}).get("url")
        or thumbnails.get("default", {}).get("url")
        or ""
    )
    uploads_playlist_id = (content_details.get("relatedPlaylists") or {}).get("uploads")
    recent_upload_count = _count_recent_uploads(uploads_playlist_id, now)
    estimated_watch_hours = _estimate_watch_hours(lifetime_view_count, published_at, now)
    status, status_label, lower_ready, full_ready = evaluate_monetization(
        subscribers, recent_upload_count, estimated_watch_hours
    )

    channel_age_years = None
    if published_at:
        try:
            published_datetime = datetime.fromisoformat(published_at.replace("Z", "+00:00"))
            channel_age_years = max((now - published_datetime).days / 365.25, 0.25)
        except ValueError:
            channel_age_years = None

    earnings = estimate_monthly_ad_revenue(
        RevenueProfile(
            subscribers=float(subscribers) if subscribers > 0 else None,
            total_views=float(lifetime_view_count),
            video_count=float(video_count),
            channel_age_years=channel_age_years,
            country=(snippet.get("country") or None),
        )
    )

    result = MonetizationResult(
        channel_id=channel_id,
        title=snippet.get("title") or "YouTube Channel",
        thumbnail_url=thumbnail_url,
        subscribers=subscribers,
        video_count=video_count,
        lifetime_view_count=lifetime_view_count,
        country=snippet.get("country") or None,
        published_at=published_at,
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
        fetched_at=now.isoformat(),
    )

    with _CACHE_LOCK:
        _CACHE[channel_id] = (now.timestamp(), result)
        _CACHE[cache_key] = (now.timestamp(), result)
    return result


def clear_monetization_cache() -> None:
    with _CACHE_LOCK:
        _CACHE.clear()
