"""
YouTube API utilities and channel management service.
Integrates:
- Regex-based channel ID extraction/validation
- Handle → channel ID resolution
- Channel data normalization (YouTube API → internal schema)
- Verified status detection

This module is the single source of truth for YouTube API interactions
and channel ID validation across the codebase.

This version extracts all available data from YouTube API that's useful
for creator analytics:

From YouTube API channels.list response:
├─ snippet: title, description, customUrl, publishedAt, defaultLanguage, thumbnails
├─ statistics: subscribers, views, videos, commentCount, hiddenSubscriberCount
└─ brandingSettings: keywords, featuredChannels, country, image banner URLs

Stored branding data:
├─ bannerExternalUrl, with bannerImageUrl as fallback → creators.banner_image_url
├─ Confirmed absence in a returned brandingSettings.image clears the stored URL
└─ Missing image data or invalid URLs preserve the stored URL

Available data NOT currently stored (for future features):
├─ keywords (creator-defined topics)
├─ featuredChannelsUrls (related channels)
├─ defaultLanguage (content language)
├─ commentCount (on channel)
└─ hiddenSubscriberCount (for approximate math)
"""

import asyncio
import ipaddress
import logging
import re
from datetime import datetime, timezone
from typing import Optional
from urllib.parse import urlsplit

import httplib2
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError

from services.youtube_errors import is_quota_exhausted_error
from validators import ChannelIDValidator

logger = logging.getLogger(__name__)
YOUTUBE_HTTP_TIMEOUT_SECONDS = 30
MAX_RECENT_UPLOAD_PAGES = 5


def is_valid_https_url(value: object) -> bool:
    """Return whether value is an absolute HTTPS URL with a valid host."""
    if not isinstance(value, str):
        return False

    try:
        parsed = urlsplit(value.strip())
        hostname = parsed.hostname
        parsed.port  # Accessing port validates its syntax and range.
    except ValueError:
        return False

    if parsed.scheme.lower() != "https" or not hostname:
        return False
    if parsed.username is not None or parsed.password is not None:
        return False

    try:
        ipaddress.ip_address(hostname)
        return True
    except ValueError:
        pass

    try:
        ascii_hostname = hostname.encode("idna").decode("ascii").rstrip(".")
    except UnicodeError:
        return False
    if not ascii_hostname or len(ascii_hostname) > 253:
        return False

    return all(
        label
        and len(label) <= 63
        and re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?", label)
        for label in ascii_hostname.split(".")
    )


# ---------------------------------------------------------------------------
# YouTube Data API v3 — video category ID → human-readable name
# This is a static registry; YouTube has not changed these IDs since 2012.
# Source: https://developers.google.com/youtube/v3/docs/videoCategories
# ---------------------------------------------------------------------------
YOUTUBE_VIDEO_CATEGORIES: dict[str, str] = {
    "1": "Film & Animation",
    "2": "Autos & Vehicles",
    "10": "Music",
    "15": "Pets & Animals",
    "17": "Sports",
    "18": "Short Movies",
    "19": "Travel & Events",
    "20": "Gaming",
    "21": "Videoblogging",
    "22": "People & Blogs",
    "23": "Comedy",
    "24": "Entertainment",
    "25": "News & Politics",
    "26": "Howto & Style",
    "27": "Education",
    "28": "Science & Technology",
    "29": "Nonprofits & Activism",
    "30": "Movies",
    "31": "Anime/Animation",
    "32": "Action/Adventure",
    "33": "Classics",
    "34": "Comedy",
    "35": "Documentary",
    "36": "Drama",
    "37": "Family",
    "38": "Foreign",
    "39": "Horror",
    "40": "Sci-Fi/Fantasy",
    "41": "Thriller",
    "42": "Shorts",
    "43": "Shows",
    "44": "Trailers",
}


def get_video_category_name(category_id: str) -> str:
    """Resolve a YouTube video categoryId to its human-readable name."""
    return YOUTUBE_VIDEO_CATEGORIES.get(str(category_id), f"Unknown ({category_id})")


class YouTubeResolver:
    """
    YouTube API client for comprehensive channel data resolution.

    Provides unified interface for:
    - Resolving handles (@username, /user/, /c/) to channel IDs
    - Fetching comprehensive channel data from YouTube API
    - Normalizing API responses to internal schema
    - Extracting country, language, keywords, and other metadata

    Handles both sync and async operations gracefully.
    """

    def __init__(self, api_key: Optional[str] = None):
        """
        Initialize resolver with optional API key.

        Args:
            api_key: YouTube API key. If None, methods requiring API will raise.
        """
        self.api_key = api_key
        self._youtube_client = None
        self._youtube_lock = asyncio.Lock()  # Protects non-thread-safe httplib2 client
        self._validator = ChannelIDValidator()

    def _get_youtube_client(self):
        """
        Lazy load YouTube API client.

        The underlying client uses httplib2, which is NOT thread-safe. All API
        calls are automatically serialized via self._youtube_lock in _execute_async,
        so external callers do not need to manage concurrency themselves.
        """
        if not self._youtube_client:
            if not self.api_key:
                raise ValueError("YOUTUBE_API_KEY not configured")

            self._youtube_client = build(
                "youtube",
                "v3",
                http=httplib2.Http(timeout=YOUTUBE_HTTP_TIMEOUT_SECONDS),
                developerKey=self.api_key,
                cache_discovery=False,  # Avoid discovery cache issues in concurrent environments
            )
        return self._youtube_client

    def _reset_client(self) -> None:
        """
        Discard the cached httplib2 client so the next call to _get_youtube_client()
        builds a fresh one with a clean SSL connection.

        httplib2 reuses its underlying HTTP connection across API calls.  After a
        channels.list call the SSL session can be left in a corrupted state, causing
        subsequent playlistItems.list / videos.list requests to fail with
        CIPHER_OPERATION_FAILED or DECRYPTION_FAILED_OR_BAD_RECORD_MAC.  Rebuild
        the client between calls to force a fresh TCP + SSL handshake.
        """
        self._youtube_client = None

    async def _execute_async(self, request):
        """
        Execute YouTube API request asynchronously with internal locking.

        Serializes all API calls via self._youtube_lock to prevent thread-safety
        issues with the underlying httplib2 client, which can cause SSL errors
        and memory corruption when accessed concurrently.
        """
        async with self._youtube_lock:
            loop = asyncio.get_running_loop()
            return await loop.run_in_executor(None, request.execute)

    def validate_channel_id(self, channel_id: str) -> bool:
        """
        Fast format validation using regex (no API call).

        Args:
            channel_id: Channel ID to validate

        Returns:
            True if properly formatted, False otherwise
        """
        return self._validator.is_valid(channel_id)

    async def resolve_handle_to_channel_id(self, handle: str) -> Optional[str]:
        """
        Resolve a YouTube handle or legacy username to its exact channel ID.

        Uses exact channels.list filters only:
        1. forHandle for current YouTube handles (1 quota unit)
        2. forUsername for legacy usernames (1 quota unit)

        Args:
            handle: YouTube handle (@username or username)

        Returns:
            Channel ID (UCxxxxxx) if found, None otherwise
        """
        if not handle:
            return None

        # Normalize handle format
        handle = handle.lstrip("/@").split("?")[0].split("#")[0].strip()
        if not handle:
            return None

        youtube = self._get_youtube_client()

        logger.debug(f"[YouTubeResolver] Resolving handle: {handle}")

        # Current handles use an exact filter; never substitute a broad search result.
        try:
            request = youtube.channels().list(
                part="id,snippet",
                forHandle=handle,
            )
            response = await self._execute_async(request)

            if response.get("items"):
                channel_id = response["items"][0]["id"]
                channel_name = response["items"][0]["snippet"]["title"]
                logger.info(
                    f"[YouTubeResolver] ✅ Resolved {handle} → {channel_id} ({channel_name})"
                )
                return channel_id
        except HttpError as e:
            if is_quota_exhausted_error(e):
                raise
            status = getattr(getattr(e, "resp", None), "status", "unknown")
            if status != 400:
                raise
            logger.debug("[YouTubeResolver] forHandle rejected the filter (HTTP %s)", status)

        # Legacy custom usernames are still supported by forUsername.
        try:
            request = youtube.channels().list(
                part="id,snippet",
                forUsername=handle,
            )
            response = await self._execute_async(request)

            if response.get("items"):
                channel_id = response["items"][0]["id"]
                channel_name = response["items"][0]["snippet"]["title"]
                logger.info(f"[YouTubeResolver] Resolved {handle} to {channel_id} ({channel_name})")
                return channel_id
        except HttpError as e:
            if is_quota_exhausted_error(e):
                raise
            status = getattr(getattr(e, "resp", None), "status", "unknown")
            if status != 400:
                raise
            logger.debug("[YouTubeResolver] forUsername rejected the filter (HTTP %s)", status)

        logger.warning(f"[YouTubeResolver] ❌ Could not resolve: {handle}")
        return None

    async def discover_channel_by_name(self, channel_name: str) -> str | None:
        """Resolve exact identifiers first, then discover a channel by name."""
        channel_name = channel_name.strip()
        if not channel_name:
            return None

        channel_id = await self.resolve_handle_to_channel_id(channel_name)
        if channel_id:
            return channel_id

        response = await self._execute_async(
            self._get_youtube_client()
            .search()
            .list(part="snippet", q=channel_name, type="channel", maxResults=1)
        )
        items = response.get("items") or []
        if not items:
            return None

        channel_id = (items[0].get("id") or {}).get("channelId")
        if channel_id:
            logger.info("[YouTubeResolver] Discovered %r -> %s", channel_name, channel_id)
        return channel_id

    async def check_channel_availability(self, channel_ids: list[str]) -> set[str]:
        """Return the IDs YouTube returned for a complete batch of up to 50 IDs."""
        if not channel_ids or len(channel_ids) > 50 or len(set(channel_ids)) != len(channel_ids):
            raise ValueError("Expected between 1 and 50 distinct channel IDs")
        if any(not self._validator.is_valid(channel_id) for channel_id in channel_ids):
            raise ValueError("Invalid channel ID in availability batch")

        request = (
            self._get_youtube_client()
            .channels()
            .list(part="id", id=",".join(channel_ids), maxResults=50)
        )
        response = await self._execute_async(request)
        if not isinstance(response, dict) or not isinstance(response.get("items"), list):
            raise ValueError("Invalid YouTube channel availability response")
        if response.get("nextPageToken"):
            raise ValueError("Incomplete YouTube channel availability response")
        returned = set()
        for item in response["items"]:
            if not isinstance(item, dict) or item.get("id") not in channel_ids:
                raise ValueError("Unexpected channel in availability response")
            if item["id"] in returned:
                raise ValueError("Duplicate channel in availability response")
            returned.add(item["id"])
        return returned

    async def get_channel_data(self, channel_id: str) -> Optional[dict]:
        """
        Fetch and normalize comprehensive channel data from YouTube API.

        Args:
            channel_id: YouTube channel ID (UCxxxxxx)

        Returns:
            Normalized channel data dict, or None if not found
        """
        if not self._validator.is_valid(channel_id):
            logger.warning(f"[YouTubeResolver] Invalid channel ID format: {channel_id}")
            return None

        youtube = self._get_youtube_client()

        try:
            request = youtube.channels().list(
                part="id,snippet,statistics,brandingSettings,topicDetails,status,contentDetails",
                id=channel_id,
            )
            response = await self._execute_async(request)

            if not response.get("items"):
                logger.error(f"[YouTubeResolver] Channel not found: {channel_id}")
                return None

            channel_item = response["items"][0]
            return self.normalize_channel(channel_item)

        except HttpError as e:
            # quotaExceeded must be re-raised — returning None here causes the
            # caller to treat the channel as missing and permanently delete it.
            if is_quota_exhausted_error(e):
                logger.error(
                    f"[YouTubeResolver] YouTube quota exceeded fetching {channel_id} — re-raising"
                )
                raise
            status = getattr(getattr(e, "resp", None), "status", "unknown")
            logger.error("[YouTubeResolver] Failed to fetch %s (HTTP %s)", channel_id, status)
            raise

    async def get_recent_upload_evidence(
        self,
        channel_id: str,
        uploads_playlist_id: Optional[str] = None,
        max_results: int = 30,
    ) -> list[dict]:
        """Fetch bounded, metadata-only evidence from a channel's recent uploads."""
        if not self._validator.is_valid(channel_id):
            raise ValueError(f"Invalid channel ID: {channel_id}")
        if not 1 <= max_results <= 50:
            raise ValueError("max_results must be between 1 and 50")

        playlist_id = uploads_playlist_id or f"UU{channel_id[2:]}"
        self._reset_client()
        youtube = self._get_youtube_client()
        evidence = []
        page_token = None
        for _ in range(MAX_RECENT_UPLOAD_PAGES):
            params = {
                "part": "snippet,contentDetails",
                "playlistId": playlist_id,
                "maxResults": 50,
            }
            if page_token:
                params["pageToken"] = page_token
            response = await self._execute_async(youtube.playlistItems().list(**params))
            if not isinstance(response, dict) or not isinstance(response.get("items"), list):
                raise ValueError("Invalid YouTube playlist response")

            for item in response["items"]:
                snippet = item.get("snippet", {}) or {}
                title = (snippet.get("title") or "").strip()
                video_id = item.get("contentDetails", {}).get("videoId") or snippet.get(
                    "resourceId", {}
                ).get("videoId")
                if not video_id or not title or title in {"Private video", "Deleted video"}:
                    continue
                evidence.append(
                    {
                        "evidence_id": f"video:{video_id}",
                        "video_id": video_id,
                        "title": title,
                        "description": (snippet.get("description") or "")[:500],
                        "published_at": snippet.get("publishedAt"),
                        "url": f"https://www.youtube.com/watch?v={video_id}",
                    }
                )
                if len(evidence) >= max_results:
                    return evidence[:max_results]

            page_token = response.get("nextPageToken")
            if not page_token:
                break
        return evidence[:max_results]

    async def get_channel_category_distribution(
        self,
        channel_id: str,
        sample_size: int = 50,
    ) -> dict:
        """
        Infer a channel's content category by sampling its most recent uploads.

        YouTube's channels.list API does not expose a categoryId the way
        videos.list does.  The only channel-level category signal it provides
        is topicDetails.topicCategories — a list of Wikipedia URLs — which is
        coarse and unreliable.

        This method uses the same categoryId field that drives the playlist
        video table (snippet.categoryId from videos.list) and aggregates it
        over the channel's recent uploads to produce:
          - a primary_category   (dominant name, e.g. "Gaming")
          - a primary_category_id (raw id, e.g. "20")
          - a category_distribution dict suitable for a histogram
            e.g. {"Gaming": 38, "Entertainment": 8, "Education": 4}

        API cost: 2 quota units per call
          - 1 unit  : playlistItems.list  (fetch recent video IDs)
          - 1 unit  : videos.list         (fetch snippet for those IDs)

        Args:
            channel_id:  YouTube channel ID (UCxxxxxx)
            sample_size: Number of recent videos to sample (max 50, API limit)

        Returns:
            {
                "primary_category":    str | None,
                "primary_category_id": str | None,
                "category_distribution": { "<name>": <count>, ... },  # histogram data
            }
            All keys are always present; None / empty dict on failure.
        """
        empty_result: dict = {
            "primary_category": None,
            "primary_category_id": None,
            "category_distribution": {},
        }

        if not self._validator.is_valid(channel_id):
            return empty_result

        # Force a fresh httplib2 connection.  The previous channels.list call may
        # have left the SSL session in a corrupted state, causing
        # CIPHER_OPERATION_FAILED / DECRYPTION_FAILED_OR_BAD_RECORD_MAC on reuse.
        self._reset_client()
        youtube = self._get_youtube_client()
        # Channels' uploads playlist: replace leading "UC" with "UU"
        uploads_playlist_id = "UU" + channel_id[2:]
        # Cap at 50 — the hard limit for a single playlistItems.list page
        capped_sample = min(sample_size, 50)

        try:
            # ── Step 1: Fetch recent video IDs from uploads playlist ──────────
            playlist_resp = await self._execute_async(
                youtube.playlistItems().list(
                    part="contentDetails",
                    playlistId=uploads_playlist_id,
                    maxResults=capped_sample,
                )
            )

            video_ids = [
                item["contentDetails"]["videoId"]
                for item in playlist_resp.get("items", [])
                if item.get("contentDetails", {}).get("videoId")
            ]

            if not video_ids:
                logger.debug(
                    f"[YouTubeResolver] No upload IDs found for {channel_id} "
                    f"(playlist={uploads_playlist_id})"
                )
                return empty_result

            # ── Step 2: Fetch snippet (contains categoryId) for those videos ─
            videos_resp = await self._execute_async(
                youtube.videos().list(
                    part="snippet",
                    id=",".join(video_ids),
                )
            )

            # ── Step 3: Tally category IDs across the sample ─────────────────
            id_counts: dict[str, int] = {}
            for item in videos_resp.get("items", []):
                cat_id = item.get("snippet", {}).get("categoryId")
                if cat_id:
                    id_counts[cat_id] = id_counts.get(cat_id, 0) + 1

            if not id_counts:
                logger.debug(
                    f"[YouTubeResolver] No categoryIds found in {len(video_ids)} "
                    f"sampled videos for {channel_id}"
                )
                return empty_result

            # ── Step 4: Resolve IDs → human-readable names ───────────────────
            # Build name-keyed distribution for the histogram
            name_distribution: dict[str, int] = {
                get_video_category_name(cat_id): count for cat_id, count in id_counts.items()
            }

            # Dominant category = highest video count
            dominant_id = max(id_counts, key=id_counts.__getitem__)
            dominant_name = get_video_category_name(dominant_id)

            total_sampled = sum(id_counts.values())
            logger.info(
                f"[YouTubeResolver] {channel_id} category distribution "
                f"({total_sampled} videos sampled): {name_distribution} "
                f"→ primary='{dominant_name}' (id={dominant_id})"
            )

            return {
                "primary_category": dominant_name,
                "primary_category_id": dominant_id,
                "category_distribution": name_distribution,
            }

        except HttpError as e:
            # Private/deleted uploads playlists return 404 — not a hard error
            logger.warning(
                f"[YouTubeResolver] Could not fetch category distribution for "
                f"{channel_id}: HTTP {e.resp.status} — {e}"
            )
            return empty_result
        except Exception as e:
            logger.error(
                f"[YouTubeResolver] Unexpected error fetching category distribution "
                f"for {channel_id}: {e}"
            )
            return empty_result

    @staticmethod
    def normalize_channel(item: dict) -> dict:
        """
        Normalize YouTube API channel response to internal schema.

        Maps YouTube API fields to our database columns and extracts
        comprehensive metadata (country, language, keywords, joined date, etc).

        Args:
            item: Channel item from YouTube API response

        Returns:
            Normalized dict with internal schema keys
        """
        snippet = item.get("snippet", {})
        statistics = item.get("statistics", {})
        status = item.get("status", {})
        content_details = item.get("contentDetails", {})
        related_playlists = content_details.get("relatedPlaylists", {}) or {}
        branding = item.get("brandingSettings", {})
        image_branding = branding.get("image")
        channel_branding = branding.get("channel", {})
        topic_details = item.get("topicDetails", {})

        # Extract and normalize keywords from branding
        # YouTube API may return keywords as list or string
        raw_keywords = channel_branding.get("keywords") or []
        if isinstance(raw_keywords, list):
            keywords = ", ".join(raw_keywords)
        else:
            keywords = raw_keywords or ""

        # Fall back to extraction from description if no keywords
        if not keywords:
            description = snippet.get("description", "")
            keywords = extract_keywords_from_description(description)

        # Extract featured channels
        featured_urls = channel_branding.get("featuredChannelsUrls", [])
        featured_count = len(featured_urls) if featured_urls else 0

        normalized = {
            # ═══════════════════════════════════════════════════════════
            # IDENTITY (Stored in creators table)
            # ═══════════════════════════════════════════════════════════
            "channel_id": item.get("id"),
            "channel_name": snippet.get("title"),
            "channel_description": snippet.get("description"),
            "channel_url": f"https://www.youtube.com/channel/{item.get('id')}",
            "uploads_playlist_id": related_playlists.get("uploads"),
            # ═══════════════════════════════════════════════════════════
            # CUSTOM PRESENCE (Stored in creators table)
            # ═══════════════════════════════════════════════════════════
            "custom_url": snippet.get("customUrl"),  # NEW: @username or custom URL
            "custom_url_available": snippet.get("customUrl") is not None,  # Has verified custom URL
            # ═══════════════════════════════════════════════════════════
            # TIMESTAMPS (Stored in creators table)
            # ═══════════════════════════════════════════════════════════
            "published_at": snippet.get("publishedAt"),  # NEW: Channel creation date (ISO 8601)
            "joined_at": snippet.get("publishedAt"),  # Alias for convenience
            # ═══════════════════════════════════════════════════════════
            # BRANDING / VISUAL (Stored in creators table)
            # ═══════════════════════════════════════════════════════════
            "channel_thumbnail_url": snippet.get("thumbnails", {}).get("high", {}).get("url"),
            "channel_thumbnail_default": snippet.get("thumbnails", {})
            .get("default", {})
            .get("url"),
            # ═══════════════════════════════════════════════════════════
            # STATISTICS (Stored in creators table)
            # ═══════════════════════════════════════════════════════════
            "current_subscribers": int(statistics.get("subscriberCount", 0) or 0),
            "current_view_count": int(statistics.get("viewCount", 0) or 0),
            "current_video_count": int(statistics.get("videoCount", 0) or 0),
            "hidden_subscriber_count": statistics.get("hiddenSubscriberCount", False),  # NEW
            # ═══════════════════════════════════════════════════════════
            # METADATA (Stored in creators table)
            # ═══════════════════════════════════════════════════════════
            "country_code": channel_branding.get("country"),  # Already existed, enhanced
            "country": channel_branding.get("country"),  # Alias
            "default_language": snippet.get(
                "defaultLanguage"
            ),  # NEW: Content language (e.g., "en", "ja")
            "keywords": keywords,  # NEW: Creator-defined topics
            "keywords_raw": channel_branding.get("keywords", ""),  # NEW: Raw from branding
            # ═══════════════════════════════════════════════════════════
            # RELATIONSHIPS (Stored in creators table)
            # ═══════════════════════════════════════════════════════════
            "featured_channels_count": featured_count,  # NEW: Number of featured channels
            "featured_channels_urls": featured_urls,  # NEW: List of featured channel URLs
            "topic_categories": topic_details.get("topicCategories", []),  # NEW: Topic IDs
            # ═══════════════════════════════════════════════════════════
            # VERIFICATION (Stored in creators table)
            # ═══════════════════════════════════════════════════════════
            "verified": snippet.get("customUrl") is not None,
            "official": snippet.get("customUrl") is not None,  # Alias
            # ═══════════════════════════════════════════════════════════
            # COMPUTED / DERIVED
            # ═══════════════════════════════════════════════════════════
            "channel_age_days": calculate_channel_age(
                snippet.get("publishedAt")
            ),  # NEW: Days since creation
            "monthly_uploads": estimate_monthly_uploads(
                int(statistics.get("videoCount", 0) or 0),
                snippet.get("publishedAt"),
            ),  # NEW: Estimated videos/month
            # ═══════════════════════════════════════════════════════════
            # BRAND SAFETY (from channels.list status part)
            # ═══════════════════════════════════════════════════════════
            "is_made_for_kids": status.get("madeForKids", False),
            "has_long_upload_status": status.get("longUploadsStatus") == "longUploadsEnabled",
        }

        # Prefer the documented brandingSettings.image.bannerExternalUrl, while
        # retaining bannerImageUrl as a fallback for older responses. Ignore
        # malformed values and try the fallback.
        # A returned image object with neither field confirms removal; missing
        # image data is indeterminate, so leave the DB value untouched.
        if isinstance(image_branding, dict):
            banner_fields = ("bannerExternalUrl", "bannerImageUrl")
            supplied_fields = [key for key in banner_fields if key in image_branding]
            if not supplied_fields:
                normalized["banner_image_url"] = None
            else:
                banner_url = next(
                    (
                        image_branding.get(key)
                        for key in banner_fields
                        if is_valid_https_url(image_branding.get(key))
                    ),
                    None,
                )
                if banner_url is not None:
                    normalized["banner_image_url"] = banner_url.strip()

        return normalized


def extract_keywords_from_description(description: str) -> str:
    """
    Extract keywords from channel description.

    Looks for hashtags (#keyword) and extracts first line as fallback.

    Args:
        description: Channel description text

    Returns:
        Keywords string (comma-separated)
    """
    if not description:
        return ""

    # Extract hashtags

    hashtags = re.findall(r"#(\w+)", description)
    if hashtags:
        return ", ".join(hashtags[:5])  # First 5 hashtags

    # Fallback: first line
    first_line = description.split("\n")[0].strip()
    if first_line and len(first_line) < 200:
        return first_line

    return ""


def calculate_channel_age(published_at: Optional[str]) -> Optional[int]:
    """
    Calculate days since channel creation.

    Args:
        published_at: ISO 8601 datetime string

    Returns:
        Number of days since creation, or None if can't calculate
    """
    if not published_at:
        return None

    try:
        # Parse ISO 8601 datetime
        published = datetime.fromisoformat(published_at)
        now = datetime.now(timezone.utc)
        delta = now - published
        return delta.days
    except Exception as e:
        logger.warning(f"Could not calculate channel age: {e}")
        return None


def estimate_monthly_uploads(video_count: int, published_at: Optional[str]) -> Optional[float]:
    """
    Estimate monthly video uploads.

    Args:
        video_count: Total number of videos
        published_at: Channel creation date (ISO 8601)

    Returns:
        Estimated videos per month, or None if can't calculate
    """
    if not video_count or not published_at:
        return None

    channel_age_days = calculate_channel_age(published_at)
    if not channel_age_days or channel_age_days < 1:
        return None

    try:
        months = max(1, channel_age_days / 30.44)  # Average days per month
        return round(video_count / months, 2)
    except Exception as e:
        logger.warning(f"Could not estimate monthly uploads: {e}")
        return None


async def ingest_creator(
    channel_id: Optional[str] = None,
    handle: Optional[str] = None,
    resolver: Optional[YouTubeResolver] = None,
    api_key: Optional[str] = None,
) -> Optional[dict]:
    """
    Unified creator ingestion from channel_id or handle.

    Resolves handle if needed, fetches comprehensive data from YouTube,
    and returns normalized creator data ready for database insertion.

    Args:
        channel_id: YouTube channel ID (UCxxxxxx) - optional
        handle: YouTube handle (@username) - optional
        resolver: YouTubeResolver instance (created if not provided)
        api_key: YouTube API key (used if resolver not provided)

    Returns:
        Normalized creator data dict, or None if unsuccessful

    Example:
        # From channel ID
        creator = await ingest_creator(channel_id="UCxxx")

        # From handle
        creator = await ingest_creator(handle="@username")
    """
    if not resolver:
        resolver = YouTubeResolver(api_key=api_key)

    # Resolve handle to channel_id if needed
    if not channel_id and handle:
        logger.info(f"[ingest_creator] Resolving handle: {handle}")
        channel_id = await resolver.resolve_handle_to_channel_id(handle)

    if not channel_id:
        logger.warning(f"[ingest_creator] Could not resolve: handle={handle}")
        return None

    # Fetch comprehensive data from YouTube
    logger.info(f"[ingest_creator] Fetching data for: {channel_id}")
    try:
        creator_data = await resolver.get_channel_data(channel_id)
    except HttpError as error:
        if is_quota_exhausted_error(error):
            raise
        logger.warning("[ingest_creator] YouTube fetch failed for %s: %s", channel_id, error)
        return None

    if not creator_data:
        logger.warning(f"[ingest_creator] Failed to fetch: {channel_id}")
        return None

    logger.info(
        f"[ingest_creator] ✅ Ingested: {creator_data['channel_id']} "
        f"({creator_data.get('country_code', 'Unknown')}, "
        f"{creator_data.get('default_language', 'Unknown')})"
    )
    return creator_data
