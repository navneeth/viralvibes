"""
Creator Intelligence Dashboard - Analytics-first design for YouTube creators
Focused on what matters: Growth, Revenue, Engagement, Quality

Data collected by worker:
- current_subscribers, current_view_count, current_video_count (from YouTube API)
- engagement_score (calculated from recent video comments/likes)
- quality_grade (A+/A/B+/B/C based on engagement + subscriber size)
- country_code, channel_name, channel_thumbnail_url
- last_updated_at, last_synced_at (for freshness indicator)
- 30-day deltas (subscribers_change_30d, views_change_30d)

Creator perspective (Jimmy Donaldson style):
1. Growth trajectory (trending up/down?) - MOST IMPORTANT
2. Revenue potential (monthly earnings)
3. Engagement quality (audience size vs views ratio)
4. Video consistency (how many videos, posting frequency)
5. Ranking/position (competitive benchmark)
6. Quality assessment (why are they ranked this way?)
"""

from __future__ import annotations

import json
import logging
import re as _re  # private alias — wildcard `from fasthtml.common import *` cannot shadow it
from collections.abc import Callable
from urllib.parse import quote, quote_plus, unquote, urlencode, urlparse

from fasthtml.common import *
from monsterui.all import *

from components.add_creator import AddCreatorForm
from components.buttons import (
    _EST_MOMENTUM_DETAIL,
    EstimatedBadge,
    SignUpNudge,
    YoutubeChannelButton,
    YtSourceBadge,
)
from components.category_stats import render_category_box_plots
from components.creator_search import (
    COMPARE_CREATOR_SEARCH_TARGET,
    DEFAULT_CREATOR_SEARCH_TARGET,
    MONETIZATION_CREATOR_SEARCH_TARGET,
    CreatorSearchField,
)
from components.seo import (
    BreadcrumbList,
    Canonical,
    ItemListJsonLd,
    JsonLd,
    MetaDescription,
    OgTags,
    canonical_url,
)
from components.video_deep_dive import render_video_deep_dive
from constants import CREATOR_FRESHNESS_POLICY, OUTLIER_METHOD_VERSION
from db import calculate_creator_stats, get_creator_hero_stats
from db_lists import CategorySlugLookupUnavailable, resolve_category_slug
from services.contact_extractor import extract_social_links
from services.creator_topics import parse_creator_topics
from utils import format_float, format_number, format_percentage, safe_get_value, slugify
from utils.creator_metrics import (
    calculate_avg_views_per_video,
    calculate_growth_rate,
    calculate_momentum_score,
    calculate_views_per_subscriber,
    format_channel_age,
    get_activity_badge,
    get_activity_title,
    get_age_emoji,
    get_age_title,
    get_country_flag,
    get_growth_signal,
    get_language_emoji,
    get_language_name,
    get_momentum_label,
    get_sync_status_badge,
)
from utils.dates import format_date_relative, is_data_stale
from utils.revenue_model import RevenueEstimate, estimate_creator_ad_revenue
from views.mentions import render_mentions_placeholder

logger = logging.getLogger(__name__)


# ============================================================================
# DESIGN TOKENS — repeated Tailwind sequences extracted as module constants.
# Changing one line here updates every usage site automatically.
# ============================================================================

# Typography
_CLS_LABEL = "text-xs font-semibold text-muted-foreground uppercase tracking-wide"
_CLS_MUTED_XS = "text-xs text-muted-foreground"
_CLS_MUTED_SM = "text-sm text-muted-foreground"
_CLS_HEADING = "text-base font-bold text-foreground"
_CLS_VALUE_SM = "text-sm font-medium text-foreground"

# Layout
_CLS_ROW_DIVIDED = "flex justify-between items-center py-2 border-b border-border last:border-0"
_CLS_ROW_PY = "flex justify-between items-center py-1.5"
_CLS_ICON_SM = "size-4 mr-1.5"

# Separators / decoration
_CLS_SEPARATOR = "text-border mx-1"  # mid-dot "·" between inline items


def _login_href(return_url: str = "/creators") -> str:
    return f"/login?{urlencode({'return_url': return_url})}"


# Matches a bare YouTube handle token — same alphabet as the @handle format
# but without the leading @.  Used to detect searches like "mrbeast" or
# "ai.engineer" that are clearly handle-intent even without the @ prefix.
# Character class must stay in sync with db._HANDLE_RE = r"^@[a-zA-Z0-9._-]{1,100}$".
_HANDLE_LIKE_RE = _re.compile(r"^[a-zA-Z0-9._-]{1,100}$")


def creator_profile_url(creator: dict) -> str:
    """Return the canonical profile URL for a creator.

    Prefers /creators/@{handle} when custom_url is set; falls back to
    /creator/{id} for creators without a YouTube handle.
    """
    handle = (creator.get("custom_url") or "").lstrip("@")
    if handle:
        return f"/creators/@{handle}"
    creator_id = creator.get("id") or ""
    return f"/creator/{creator_id}" if creator_id else "/creators"


def _youtube_banner_rendition(url: str) -> str:
    """Request a wide YouTube banner rendition while preserving its crop."""
    parsed = urlparse(url)
    if parsed.scheme != "https" or parsed.hostname not in {
        "yt3.googleusercontent.com",
        "yt3.ggpht.com",
    }:
        return url

    image_path, separator, rendition = parsed.path.partition("=")
    if separator and "fcrop64=" in rendition:
        rendition = _re.sub(r"^w\d+", "w2560", rendition)
        if not rendition.startswith("w2560"):
            rendition = f"w2560-{rendition}"
    else:
        rendition = "w2560-fcrop64=1,00000000ffffffff-nd-v1"

    return parsed._replace(path=f"{image_path}={rendition}").geturl()


def _category_list_href(category: str | None) -> str:
    if not category or not category.strip():
        return "/creators"

    slug = slugify(category)
    try:
        if resolve_category_slug(slug, allow_fallback=False):
            return f"/lists/category/{slug}"
    except CategorySlugLookupUnavailable:
        pass
    return "/creators"


# Brand-accurate colours keyed by Lucide icon name
_SOCIAL_COLOURS = {
    "instagram": "text-pink-500 hover:text-pink-600",
    "twitter": "text-sky-500 hover:text-sky-600",
    "facebook": "text-blue-600 hover:text-blue-700",
    "linkedin": "text-blue-700 hover:text-blue-800",
    "github": "text-foreground hover:text-primary",
    "youtube": "text-red-600 hover:text-red-700",
    "mail": "text-violet-600 hover:text-violet-700",
    "music": "text-foreground hover:text-primary",  # TikTok
    "monitor-play": "text-purple-600 hover:text-purple-700",  # Twitch
    "message-circle": "text-indigo-500 hover:text-indigo-600",  # Discord
    "heart": "text-rose-500 hover:text-rose-600",  # Patreon
    "link": "text-emerald-600 hover:text-emerald-700",  # Linktree
    "globe": "text-emerald-600 hover:text-emerald-700",
}


def _extract_socials(bio: str, keywords: str) -> list[tuple[str, str, str]]:
    """Backwards-compatible wrapper for the shared contact parser."""
    return extract_social_links(bio, keywords)


# Matches youtube.com (with or without www) and the youtu.be short-link domain.
_YT_URL_RE = _re.compile(r"https?://(?:(?:www\.)?youtube\.com|youtu\.be)/\S+", _re.I)


def _parse_featured_channels(raw: str) -> list[str]:
    """Parse featured_channels_urls (newline/comma/space separated) → YouTube URLs.

    Accepts both ``youtube.com`` and ``youtu.be`` variants.
    """
    if not raw:
        return []
    seen: set[str] = set()
    result = []
    for u in _re.split(r"[\n,\s]+", raw.strip()):
        u = u.strip()
        if u and _YT_URL_RE.match(u) and u not in seen:
            seen.add(u)
            result.append(u)
    return result[:6]


# Topic Category to Emoji Mapping (for topicCategories from YouTube API)
# These are Wikipedia-based categories distinct from video categoryId
TOPIC_CATEGORY_EMOJI_MAP = {
    "music": "🎵",
    "gaming": "🎮",
    "video game": "🎮",
    "game": "🎮",
    "sport": "⚽",
    "basketball": "🏀",
    "baseball": "⚾",
    "football": "🏈",
    "soccer": "⚽",
    "entertainment": "🎬",
    "film": "🎬",
    "movie": "🎬",
    "television": "📺",
    "education": "🎓",
    "knowledge": "📚",
    "science": "🔬",
    "technology": "💻",
    "food": "🍳",
    "lifestyle": "🏠",
    "cooking": "🍳",
    "health": "💪",
    "fitness": "💪",
    "art": "🎨",
    "performing arts": "🎭",
    "society": "🎪",
    "culture": "🎪",
    "news": "📰",
    "politics": "🏛️",
    "comedy": "😂",
    "humor": "😂",
    "travel": "✈️",
    "nature": "🌿",
    "animals": "🐾",
    "pets": "🐾",
    "fashion": "👗",
    "beauty": "💄",
    "diy": "🔨",
    "craft": "✂️",
    "business": "💼",
    "finance": "💰",
    "automotive": "🚗",
    "vehicle": "🚗",
}


def get_topic_category_emoji(category_name: str) -> str:
    """
    Get emoji for a topic category name.

    Args:
        category_name: Topic category name (e.g., "Music", "Video game culture")

    Returns:
        Emoji string (e.g., "🎵", "🎮")

    Examples:
        get_topic_category_emoji("Music") → "🎵"
        get_topic_category_emoji("Video game culture") → "🎮"
        get_topic_category_emoji("Entertainment") → "🎬"
    """
    if not category_name:
        return "🏷️"

    name_lower = category_name.lower()

    # Try to find a matching emoji
    for key, emoji in TOPIC_CATEGORY_EMOJI_MAP.items():
        if key in name_lower:
            return emoji

    # Default fallback
    return "🏷️"


def _filter_valid_creators(creators: list[dict]) -> list[dict]:
    """
    Filter out creators with incomplete data.

    Only shows creators that have:
    - A channel_name (successfully resolved)
    - At least 1 subscriber (data has been synced)

    This prevents showing empty "Sync Pending" cards.
    """

    def get_val(obj, key, default=None):
        if isinstance(obj, dict):
            v = obj.get(key, default)
        else:
            v = getattr(obj, key, default)
        return v if v is not None else default

    valid = []
    for creator in creators:
        channel_name = get_val(creator, "channel_name")
        subs = get_val(creator, "current_subscribers", 0)

        if channel_name and subs > 0:
            valid.append(creator)

    return valid


# ============================================================================
# URL CONSTRUCTION HELPERS
# ============================================================================


def _build_filter_url(
    *,
    sort: str,
    search: str,
    grade: str = "all",
    language: str = "all",
    activity: str = "all",
    age: str = "all",
    country: str = "all",
    category: str = "all",
    page: int = None,
    per_page: int = None,
) -> str:
    """
    Central helper for building /creators filter URLs.

    Ensures all filter links stay in sync when query parameters change.
    By consolidating URL construction here, we prevent parameter divergence
    and reduce maintenance overhead.

    Args:
        sort: Sort criteria (subscribers, views, engagement, etc.)
        search: Search query string
        grade: Quality grade filter (all, A+, A, B+, B, C)
        language: Language filter (all, en, ja, es, etc.)
        activity: Activity level filter (all, active, dormant)
        age: Channel age filter (all, new, established, veteran)
        country: Country filter (all, or country code)
        page: Optional page number for pagination
        per_page: Optional items per page for pagination

    Returns:
        URL string for /creators with all parameters encoded

    Examples:
        _build_filter_url(sort='subscribers', search='', grade='A+')
        → '/creators?sort=subscribers&search=&grade=A%2B&language=all&...'

        _build_filter_url(sort='subscribers', search='', page=2, per_page=20)
        → '/creators?sort=subscribers&search=&page=2&per_page=20&...'
    """
    params = {
        "sort": sort,
        "search": search,
        "grade": grade,
        "language": language,
        "activity": activity,
        "age": age,
        "country": country,
        "category": category,
    }

    if page is not None:
        params["page"] = str(page)
    if per_page is not None:
        params["per_page"] = str(per_page)

    return f"/creators?{urlencode(params)}"


# ============================================================================
# ADD CREATOR SECTION
# ============================================================================


def render_add_creator_result(
    success: bool,
    message: str,
    creator_id: str = "",
    input_query: str = "",
) -> Div:
    """
    HTMX partial returned by POST /creators/request.
    Renders a success or error notice inline below the submit form.

    When ``success=True`` and ``input_query`` is provided, an HTMX poll is
    attached so the card auto-updates to a profile link once the worker
    completes (without requiring a full page reload).
    """
    if success:
        poll_attrs = {}
        if input_query:
            status_url = f"/creators/add-status?{urlencode({'q': input_query})}"
            poll_attrs = dict(
                hx_get=status_url,
                hx_trigger="load, every 15s",
                hx_target="this",
                hx_swap="outerHTML",
            )
        return Div(
            UkIcon("check-circle", cls="size-4 text-green-600 shrink-0"),
            Div(
                P(
                    "Request queued!",
                    cls="text-sm font-semibold text-green-700 dark:text-green-400",
                ),
                P(message, cls="text-xs text-muted-foreground mt-0.5"),
                cls="flex-1",
            ),
            cls="flex items-start gap-2 p-3 rounded-lg bg-green-50 dark:bg-green-950/30 "
            "border border-green-200 dark:border-green-800",
            **poll_attrs,
        )

    # creator_id is non-empty when the creator already exists in the DB
    if creator_id:
        return Div(
            UkIcon("info", cls="size-4 text-blue-600 shrink-0"),
            Div(
                P(
                    "Already in the database",
                    cls="text-sm font-semibold text-blue-700 dark:text-blue-400",
                ),
                A(
                    "View their profile →",
                    href=f"/creator/{creator_id}",
                    cls="text-xs text-primary hover:underline",
                ),
                cls="flex-1",
            ),
            cls="flex items-start gap-2 p-3 rounded-lg bg-blue-50 dark:bg-blue-950/30 "
            "border border-blue-200 dark:border-blue-800",
        )

    return Div(
        UkIcon("alert-circle", cls="size-4 text-red-600 shrink-0"),
        P(message, cls="text-sm text-red-700 dark:text-red-400 flex-1"),
        cls="flex items-start gap-2 p-3 rounded-lg bg-red-50 dark:bg-red-950/30 "
        "border border-red-200 dark:border-red-800",
    )


def render_add_creator_status_result(
    status: str,
    creator_id: str = "",
    input_query: str = "",
    poll_on_load: bool = False,
    poll: bool = True,
) -> Div:
    """
    HTMX partial returned by GET /creators/add-status.

    ``status`` values:
        - ``"processing"`` — still in progress; card re-polls every 15 s.
        - ``"completed"``  — creator is ready; renders a "View profile →" link.
        - ``"failed"``     — worker could not resolve the creator.

    ``poll_on_load`` is True when this card is rendered on a full page (search
    empty state) so the first status check happens immediately. Set ``poll``
    False for static feedback when the viewer cannot access the poll endpoint.
    """
    if status == "completed" and creator_id:
        return Div(
            UkIcon("check-circle", cls="size-4 text-green-600 shrink-0"),
            Div(
                P(
                    "Creator added!",
                    cls="text-sm font-semibold text-green-700 dark:text-green-400",
                ),
                A(
                    "View their profile →",
                    href=f"/creator/{creator_id}",
                    cls="text-xs text-primary hover:underline",
                ),
                cls="flex-1",
            ),
            cls="flex items-start gap-2 p-3 rounded-lg bg-green-50 dark:bg-green-950/30 "
            "border border-green-200 dark:border-green-800",
        )

    if status == "failed":
        return Div(
            UkIcon("alert-circle", cls="size-4 text-red-600 shrink-0"),
            P(
                "We couldn't find that creator. Please check the @handle or channel ID and try again.",
                cls="text-sm text-red-700 dark:text-red-400 flex-1",
            ),
            cls="flex items-start gap-2 p-3 rounded-lg bg-red-50 dark:bg-red-950/30 "
            "border border-red-200 dark:border-red-800",
        )

    # Processing without a query to poll is unrecoverable — render as failed.
    if not input_query:
        return Div(
            UkIcon("alert-circle", cls="size-4 text-red-600 shrink-0"),
            P(
                "We couldn't find that creator. Please check the @handle or channel ID and try again.",
                cls="text-sm text-red-700 dark:text-red-400 flex-1",
            ),
            cls="flex items-start gap-2 p-3 rounded-lg bg-red-50 dark:bg-red-950/30 "
            "border border-red-200 dark:border-red-800",
        )

    # Still processing. Full-page empty state uses poll_on_load so a refresh
    # that lands after the worker finished swaps to "Creator added!" immediately.
    # The poll endpoint itself must not include 'load' or it re-fires in a loop.
    status_url = f"/creators/add-status?{urlencode({'q': input_query})}"
    poll_attrs = {}
    if poll:
        trigger = "load, every 15s" if poll_on_load else "every 15s"
        poll_attrs = dict(
            hx_get=status_url,
            hx_trigger=trigger,
            hx_target="this",
            hx_swap="outerHTML",
        )
    return Div(
        Div(
            cls="size-4 rounded-full border-2 border-primary border-t-transparent animate-spin shrink-0"
        ),
        P(
            "Processing… this usually takes under a minute.",
            cls="text-sm text-muted-foreground flex-1",
        ),
        cls="flex items-center gap-2 p-3 rounded-lg bg-muted/40 border border-border",
        **poll_attrs,
    )


# ============================================================================
# FAVOURITE BUTTON COMPONENT
# ============================================================================


def render_favourite_button(
    creator_id: str, is_favourited: bool = False, *, error: str | None = None
) -> Div:
    """
    Heart-shaped toggle button for marking a creator as a favourite.

    The button posts to ``POST /creator/{creator_id}/favourite`` via HTMX and
    swaps itself in-place when the server responds with the updated fragment.

    Args:
        creator_id:     UUID of the creator (used in the HTMX target URL).
        is_favourited:  Current state — True renders a filled/red heart,
                        False renders an outlined/grey heart.
        error:          Optional persistence failure shown below the unchanged button.

    The wrapping ``div`` carries the ``id="fav-btn-{creator_id}"`` HTMX swap
    target and is ``inline-flex`` so it does not disrupt flex-row siblings.
    """
    if is_favourited:
        icon_cls = "w-4 h-4 fill-red-500 text-red-500"
        btn_cls = (
            "inline-flex items-center gap-1.5 px-3 py-1.5 sm:px-4 sm:py-2 "
            "bg-red-50 hover:bg-red-100 border border-red-200 text-red-600 "
            "text-xs sm:text-sm font-semibold rounded-lg transition-colors"
        )
        label = "Saved"
        aria_label = "Remove from favourites"
    else:
        icon_cls = "w-4 h-4 text-gray-400 hover:text-red-500"
        btn_cls = (
            "inline-flex items-center gap-1.5 px-3 py-1.5 sm:px-4 sm:py-2 "
            "bg-accent hover:bg-red-50 border border-gray-200 hover:border-red-200 "
            "text-foreground text-xs sm:text-sm font-semibold rounded-lg transition-colors"
        )
        label = "Save"
        aria_label = "Add to favourites"

    return Div(
        Button(
            UkIcon("heart", cls=icon_cls),
            Span(label),  # always visible — consistent with sibling YouTube and Back buttons
            hx_post=f"/creator/{creator_id}/favourite",
            hx_target=f"#fav-btn-{creator_id}",
            hx_swap="outerHTML",
            aria_label=aria_label,
            cls=btn_cls,
        ),
        P(error, role="alert", cls="text-xs text-red-600 mt-1") if error else None,
        id=f"fav-btn-{creator_id}",
        cls="inline-flex flex-col items-start" if error else "inline-flex",
    )


# ============================================================================
# FILTER SUGGESTION PARTIAL (HTMX typeahead response)
# ============================================================================


def render_creator_search_suggestions(
    suggestions: list[dict],
    target_id: str = DEFAULT_CREATOR_SEARCH_TARGET,
    compare_id: str = "",
) -> Div:
    """Render the bounded creator-search response as a lightweight HTML fragment."""
    if not suggestions:
        return Div(
            id=target_id,
            role="listbox",
            aria_label="Creator search suggestions",
            hidden=True,
        )

    items = []
    for creator in suggestions:
        channel_name = (creator.get("channel_name") or "Creator").strip()
        handle = (creator.get("custom_url") or "").strip().lstrip("@")
        if target_id == COMPARE_CREATOR_SEARCH_TARGET:
            creator_id = str(creator.get("id") or "").strip()
            if not compare_id or not creator_id or creator_id == compare_id:
                continue
            href = f"/compare?{urlencode({'a': compare_id, 'b': creator_id})}"
        elif target_id == MONETIZATION_CREATOR_SEARCH_TARGET:
            channel = str(creator.get("channel_id") or "").strip()
            if not channel:
                channel = str(creator.get("custom_url") or "").strip()
            if not channel:
                continue
            href = f"/tools/youtube-monetization-checker?{urlencode({'channel': channel})}"
        else:
            href = creator_profile_url(creator)
        subscribers = format_number(creator.get("current_subscribers") or 0)
        thumbnail_url = creator.get("channel_thumbnail_url")
        items.append(
            A(
                (
                    Img(
                        src=thumbnail_url,
                        alt="",
                        cls="size-9 rounded-full object-cover shrink-0",
                    )
                    if thumbnail_url
                    else None
                ),
                Div(
                    Span(channel_name, cls="block truncate font-medium text-foreground"),
                    Span(
                        f"@{handle}" if handle else "YouTube creator",
                        cls="block truncate text-xs text-muted-foreground",
                    ),
                    cls="min-w-0 flex-1",
                ),
                Span(
                    f"{subscribers} subscribers",
                    cls="shrink-0 text-xs tabular-nums text-muted-foreground",
                ),
                href=href,
                aria_label=(
                    f"{channel_name}, @{handle}, {subscribers} subscribers"
                    if handle
                    else f"{channel_name}, {subscribers} subscribers"
                ),
                id=f"{target_id}-option-{len(items)}",
                role="option",
                aria_selected="false",
                tabindex="-1",
                cls="creator-search-option flex items-center gap-3 px-3 py-2 no-underline hover:bg-accent "
                "focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-primary",
            )
        )

    if not items:
        return Div(
            id=target_id,
            role="listbox",
            aria_label="Creator search suggestions",
            hidden=True,
        )

    return Div(
        *items,
        id=target_id,
        role="listbox",
        aria_label="Creator search suggestions",
        hidden=False,
        cls="absolute left-0 right-0 top-full z-[70] mt-2 overflow-hidden rounded-xl "
        "border border-border bg-background shadow-xl",
    )


def render_filter_suggestions(
    dim: str,
    suggestions: list[tuple[str, str, int]],  # (value, display_label, count)
    current: dict,
) -> Div:
    """
    HTMX partial returned by GET /creators/suggest.

    Renders a clickable list that applies the selected filter value while
    preserving all other active filters.  Returns an empty Div (which clears
    the results container) when *suggestions* is empty.

    Args:
        dim:         "country" | "language" | "category"
        suggestions: List of (value, display_label, creator_count) tuples.
        current:     Dict of current filter state (sort, search, grade, …).
    """
    if not suggestions:
        return Div()

    def _url(val: str) -> str:
        kwargs = {
            "sort": current["sort"],
            "search": current["search"],
            "grade": current["grade"],
            "language": current["language"],
            "activity": current["activity"],
            "age": current["age"],
            "country": current["country"],
            "category": current["category"],
            dim: val,  # Override just this dimension
        }
        return _build_filter_url(**kwargs)

    return Div(
        *[
            A(
                Span(label, cls="flex-1 truncate"),
                Span(f"{count:,}", cls="text-muted-foreground text-xs shrink-0 tabular-nums"),
                href=_url(val),
                cls="flex items-center gap-2 px-3 py-2 text-sm no-underline "
                "hover:bg-accent rounded-md transition-colors",
            )
            for val, label, count in suggestions
        ],
        cls="flex flex-col border border-border rounded-lg overflow-hidden bg-background shadow-sm",
    )


def _render_typeahead_section(
    dim: str,
    placeholder: str,
    filters: dict,
) -> Div:
    """
    Debounced search input for the filter modal.

    Fires GET /creators/suggest?dim=…&q=… on every keystroke (debounced
    300ms via HTMX) and swaps the result list in-place.  All current filter
    state is bundled via hx-include="closest form" so suggestion links build
    correct URLs that preserve existing active filters.

    Args:
        dim:      "country" | "language" | "category"
        placeholder: Input placeholder text.
        filters:  Current filter state dict with keys: sort, search, grade,
                  language, activity, age, country, category.
    """
    result_id = f"suggest-{dim}-results"
    return Form(
        Div(
            UkIcon(
                "search",
                cls="size-3.5 text-muted-foreground absolute left-2.5 top-1/2 "
                "-translate-y-1/2 pointer-events-none",
            ),
            Input(
                type="search",
                name="q",
                placeholder=placeholder,
                autocomplete="off",
                hx_get="/creators/suggest",
                hx_target=f"#{result_id}",
                hx_trigger="input changed delay:300ms",
                hx_include="closest form",
                cls="w-full pl-8 pr-3 py-1.5 text-sm rounded-md border border-border "
                "bg-background focus:outline-none focus:ring-1 focus:ring-primary/40 "
                "placeholder:text-muted-foreground/60",
            ),
            cls="relative",
        ),
        # Hidden inputs — picked up by hx-include="closest form" on the Input above
        Input(type="hidden", name="dim", value=dim),
        Input(type="hidden", name="sort", value=filters["sort"]),
        Input(type="hidden", name="search", value=filters["search"]),
        Input(type="hidden", name="grade", value=filters["grade"]),
        Input(type="hidden", name="language", value=filters["language"]),
        Input(type="hidden", name="activity", value=filters["activity"]),
        Input(type="hidden", name="age", value=filters["age"]),
        Input(type="hidden", name="country", value=filters["country"]),
        Input(type="hidden", name="category", value=filters["category"]),
        # Results injected here by HTMX
        Div(id=result_id),
        onsubmit="return false;",
        cls="mt-3",
    )


def _active_filter_pill(label: str, clear_url: str) -> A:
    """
    Pill shown when the active filter value is outside the top-N quick-pick
    pill row.  Clicking it clears that filter dimension.
    """
    return A(
        label,
        Span(" ×", cls="opacity-70"),
        href=clear_url,
        title="Clear this filter",
        cls=_PILL_BASE + "bg-primary text-primary-foreground mb-2 inline-flex items-center",
    )


# ============================================================================
# Sign-in CTA (unauthenticated visitors only)
# ============================================================================


def _render_creators_signin_cta() -> Div:
    """Soft sign-in invitation shown below the creators grid for logged-out visitors."""
    from components.auth_components import GoogleGLogo  # lazy — avoids circular import

    login_href = f"/login?{urlencode({'return_url': '/creators'})}"
    return Div(
        Div(
            UkIcon("heart", cls="w-5 h-5 text-primary shrink-0 mt-0.5"),
            Div(
                H4(
                    "Save creators to your watchlist — it's free",
                    cls="text-base font-semibold text-foreground",
                ),
                P(
                    "Sign in to favourite channels, track their growth, and build your own shortlists.",
                    cls="text-sm text-muted-foreground mt-0.5",
                ),
                cls="flex-1 min-w-0",
            ),
            A(
                GoogleGLogo(18),
                Span("Continue with Google", cls="ml-2 text-sm font-semibold"),
                href=login_href,
                cls=(
                    "inline-flex items-center shrink-0 px-4 py-2.5 "
                    "bg-white border border-gray-200 hover:border-gray-300 "
                    "hover:shadow-sm text-gray-800 rounded-lg transition-all no-underline"
                ),
            ),
            cls="flex items-start gap-4 flex-wrap sm:flex-nowrap",
        ),
        cls="mt-8 p-5 rounded-xl border border-primary/20 bg-primary/5",
    )


def _render_profile_signin_cta(return_url: str) -> Div:
    """Soft sign-in invitation shown below the creator profile for logged-out visitors."""
    from components.auth_components import GoogleGLogo  # lazy — avoids circular import

    login_href = f"/login?{urlencode({'return_url': return_url})}"
    return Div(
        Div(
            UkIcon("star", cls="w-5 h-5 text-primary shrink-0 mt-0.5"),
            Div(
                H4(
                    "Add to your watchlist — it's free",
                    cls="text-base font-semibold text-foreground",
                ),
                P(
                    "Sign in to save this creator, track their growth, and compare against similar channels.",
                    cls="text-sm text-muted-foreground mt-0.5",
                ),
                cls="flex-1 min-w-0",
            ),
            A(
                GoogleGLogo(18),
                Span("Continue with Google", cls="ml-2 text-sm font-semibold"),
                href=login_href,
                cls=(
                    "inline-flex items-center shrink-0 px-4 py-2.5 "
                    "bg-white border border-gray-200 hover:border-gray-300 "
                    "hover:shadow-sm text-gray-800 rounded-lg transition-all no-underline"
                ),
            ),
            cls="flex items-start gap-4 flex-wrap sm:flex-nowrap",
        ),
        cls="mt-10 p-5 rounded-xl border border-primary/20 bg-primary/5",
    )


# ============================================================================
# MAIN PAGE FUNCTION
# ============================================================================


def render_creators_page(
    creators: list[dict],
    sort: str = "subscribers",
    search: str = "",
    grade_filter: str = "all",
    language_filter: str = "all",
    activity_filter: str = "all",
    age_filter: str = "all",
    country_filter: str = "all",
    category_filter: str = "all",
    stats: dict = None,
    page: int = 1,
    per_page: int = 50,
    total_count: int = 0,
    total_pages: int = 1,
    is_authenticated: bool = False,
    favourite_ids: set[str] | None = None,
    handle_not_found: bool = False,
    exact_handle_not_found: bool = False,
    identifier_not_found: bool = False,
    exact_identifier_not_found: bool = False,
    handle_add_state: str = "",
    compare_a_id: str = "",
    degraded: bool = False,
    anon_filters_stripped: bool = False,
    anon_filter_return_url: str | None = None,
) -> Div:
    """
    Analytics-first creator discovery dashboard.
    Optimized for what creators care about: growth, revenue, engagement.
    Args:
        creators: List of creator dicts with stats and ranking
        sort: Sort criteria (subscribers, views, videos, engagement, quality)
        search: Search query for filtering by name
        grade_filter: Quality grade filter (all, A+, A, B+, B, C)
        stats: Aggregate statistics dict from backend
    """
    handle_not_found = identifier_not_found or handle_not_found
    exact_handle_not_found = exact_identifier_not_found or exact_handle_not_found

    # Grade counts for the filter modal badge ("X creators available").
    # Computed from the current page — a full-DB per-grade count would require
    # an extra query.  Acceptable approximation for the badge display.
    grade_counts = _count_by_grade(creators)

    # NOTE: _filter_valid_creators is intentionally NOT called here.
    # db.get_creators() already applies the same conditions:
    #   channel_name IS NOT NULL, current_subscribers > 0,
    #   sync_status IN BROWSEABLE_SYNC_STATUSES  (constants.py)
    # Applying a second filter on the paginated list would silently reduce the page
    # size while total_count (used for pagination math) stays based on the DB count,
    # making some pages appear to have fewer results than expected.

    # Use provided stats or build them from the current page + RPC global counts.
    # Must use the merge pattern so distribution keys (top_countries, top_languages,
    # grade_counts, etc.) are always present — get_creator_hero_stats() alone only
    # returns the 5 numeric hero keys and would leave _render_filter_bar with nothing.
    if stats is None:
        page_stats = calculate_creator_stats(creators)
        hero_stats = get_creator_hero_stats()
        stats = {**page_stats, **hero_stats}
    database_size_estimate = stats.get("total_db_creators") or stats.get("total_creators") or 0

    # Check if any filters are active
    has_active_filters = (
        search
        or grade_filter != "all"
        or language_filter != "all"
        or activity_filter != "all"
        or age_filter != "all"
        or country_filter != "all"
        or category_filter != "all"
    )

    return Container(
        # Hero section with real stats from DB
        _render_hero(
            stats=stats,
            # total_count is the exact DB count for the current query (with or without
            # filters). Using it instead of len(creators) ensures the hero shows the
            # real filtered total ("450 of 500"), not just the current page size ("50").
            filtered_count=total_count,
            has_filters=has_active_filters,
        ),
        P(CREATOR_FRESHNESS_POLICY, cls="text-sm text-muted-foreground mb-6"),
        # The shortlist is a browse entry point, not part of a user's search
        # journey. Skip it on result pages; its cold-cache count refresh can
        # issue six additional creator queries before the response is rendered.
        # Keep the rail on the unfiltered landing page where it helps discovery.
        _render_editors_shortlist_rail() if not search.strip() else None,
        # Anonymous facet-gate banner — only renders when the server stripped
        # a filter request from an anonymous visitor.  Preserves attempted
        # filter state in the sign-in return_url so the user lands on the
        # view they wanted after signing up.
        (
            SignUpNudge(
                feature="filtered creator discovery",
                benefit="Narrow by country, language, grade, category and more — "
                "free with any ViralVibes account.",
                return_url=anon_filter_return_url or "/creators",
            )
            if anon_filters_stripped
            else None
        ),
        # Filter controls (sticky bar)
        _render_filter_bar(
            search=search,
            sort=sort,
            grade_filter=grade_filter,
            language_filter=language_filter,
            activity_filter=activity_filter,
            age_filter=age_filter,
            country_filter=country_filter,
            category_filter=category_filter,
            grade_counts=grade_counts,
            top_countries=stats.get("top_countries", []) if stats else [],
            top_categories=stats.get("top_categories", []) if stats else [],
            top_languages=stats.get("top_languages", []) if stats else [],
            total_count=total_count,
            per_page=per_page,
            database_size_estimate=database_size_estimate,
        ),
        # Compare-mode context banner — shown when the user arrived from the
        # "Search all creators" fallback on the compare pick page (?a=<uuid>).
        # Each creator card's link will carry ?a=<uuid> so the profile page can
        # offer a direct "Compare with [Creator A]" button.
        (
            Div(
                UkIcon("git-compare", cls="size-4 text-purple-500 shrink-0 mt-0.5"),
                P(
                    "Comparison mode — click any creator to compare them with your selected creator.",
                    cls="text-sm text-foreground",
                ),
                A(
                    "Cancel",
                    href="/creators",
                    cls="text-sm text-muted-foreground hover:text-foreground underline shrink-0",
                ),
                cls="flex items-start gap-2 px-4 py-3 mb-4 rounded-xl border border-purple-200 "
                "bg-purple-50 dark:bg-purple-950/30 dark:border-purple-800",
            )
            if compare_a_id
            else None
        ),
        # "@handle not in DB" banner — only shown alongside a real results grid.
        # When creators is empty, _render_empty_state Flow 1 handles the CTA,
        # avoiding duplicate id="creator-add-result" in the same page.
        (
            _render_handle_not_found_banner(search, is_authenticated)
            if handle_not_found and creators
            else None
        ),
        (
            _render_exact_handle_miss_banner(search)
            if exact_handle_not_found and not search.strip().startswith("@") and creators
            else None
        ),
        # Creators grid or empty state
        (
            Div(
                _render_creators_grid(
                    creators, favourite_ids=favourite_ids, compare_a_id=compare_a_id
                ),
                # Pagination controls
                _render_pagination(
                    page=page,
                    total_pages=total_pages,
                    search=search,
                    sort=sort,
                    grade_filter=grade_filter,
                    language_filter=language_filter,
                    activity_filter=activity_filter,
                    age_filter=age_filter,
                    country_filter=country_filter,
                    category_filter=category_filter,
                    per_page=per_page,
                    total_count=total_count,
                ),
            )
            if creators
            else _render_empty_state(
                search,
                grade_filter,
                has_active_filters,
                is_authenticated,
                degraded=degraded,
                handle_add_state=handle_add_state,
                exact_handle_not_found=exact_handle_not_found,
                exact_identifier_not_found=exact_identifier_not_found,
                database_size_estimate=database_size_estimate,
            )
        ),
        # Sign-in CTA for logged-out visitors
        (_render_creators_signin_cta() if not is_authenticated else None),
        # HTMX OOB injection point for the soft auth modal — creator cards on
        # this page also POST to /creator/{id}/favourite, so the mount must
        # exist here too (same OOB target as the profile page).
        Div(id="auth-modal-mount"),
        cls=ContainerT.xl,
    )


def _render_editors_shortlist_rail() -> Div:
    """Mount point for the EditorsShortlistRail on /creators.

    Wrapped in a helper so the rail's import (and its associated 6-probe
    DB call for live counts) stays out of the module-level scope. Failure
    here must never break the page — falls back to a no-op div.
    """
    try:
        from components.editors_shortlist import EditorsShortlistRail
        from routes.creators import get_aplus_category_counts

        return EditorsShortlistRail(counts=get_aplus_category_counts())
    except Exception:  # pragma: no cover — never block /creators
        logger.exception("Editors' Shortlist rail failed to render")
        return Div()


def _render_hero(stats: dict, filtered_count: int = 0, has_filters: bool = False) -> Div:
    """
    Hero section with marketing-relevant statistics from database.

    Smart display:
    - No filters: Shows total creators from DB (e.g., "500 creators")
    - With filters: Shows filtered count + total (e.g., "45 of 500 creators")

    All numbers come from DB state (via stats dict), NOT from filtered results.
    Designed for agencies looking to identify collaboration opportunities.
    """
    # Extract only the metrics actually used in hero rendering
    total_creators = stats.get("total_creators", 0)  # synced-only (filter denominator)
    _total_db_val = stats.get("total_db_creators")
    total_db_creators = total_creators if _total_db_val is None else _total_db_val  # all rows in DB
    total_countries = stats.get("total_countries", 0)
    total_languages = stats.get("total_languages", 0)
    total_categories = stats.get("total_categories", 0)
    top_countries = stats.get("top_countries") or []
    top_languages = stats.get("top_languages") or []
    top_categories = stats.get("top_categories") or []

    return Div(
        Div(
            P(
                "Creator Intelligence",
                cls="text-xs font-semibold text-muted-foreground uppercase tracking-widest",
            ),
            P(
                "Discover high-performing creators for brand collaborations.",
                cls="text-sm text-muted-foreground mt-1",
            ),
            cls="mb-5",
        ),
        # Metric Strip - marketing-focused metrics from DB
        Div(
            # Total/Filtered creators — no-filter shows full DB size for marketing impact;
            # filtered view shows matching synced creators vs. the browseable synced pool.
            Div(
                P(
                    "Filtered Results" if has_filters else "Total Creators",
                    cls="text-xs font-semibold text-muted-foreground uppercase tracking-wider",
                ),
                H2(
                    (
                        f"{format_number(filtered_count)} of {format_number(total_creators)}"
                        if has_filters
                        else format_number(total_db_creators)
                    ),
                    cls="text-2xl font-bold text-foreground mt-1",
                ),
                P(
                    "matching filters" if has_filters else "In database",
                    cls="text-xs text-muted-foreground mt-1",
                ),
                cls="text-center",
            ),
            # Global Reach - Countries with flag showcase
            Div(
                # Card header links to the full country rankings list
                A(
                    P(
                        "Global Reach",
                        cls="text-xs font-semibold text-blue-600 uppercase tracking-wider mb-2",
                    ),
                    H2(
                        f"{format_number(total_countries)} Nations",
                        cls="text-xl font-bold text-blue-600",
                    ),
                    href="/lists?tab=by-country",
                    cls="block no-underline hover:opacity-80 transition-opacity",
                ),
                # Top country flags — each links to that country’s ranked creator list
                Div(
                    *(
                        [
                            A(
                                get_country_flag(country_code) or "🌍",
                                href=f"/lists/country/{country_code.lower()}",
                                title=f"{country_code.upper()}: {count} creators",
                                cls="text-2xl hover:scale-110 transition-transform inline-block",
                            )
                            for country_code, count in top_countries[:4]
                        ]
                        if top_countries
                        else [Span("🌍", cls="text-2xl")]
                    ),
                    cls="flex gap-1 justify-center mt-2",
                ),
                P(
                    "worldwide creators",
                    cls="text-xs text-blue-500 mt-1",
                ),
                cls="text-center bg-blue-50 dark:bg-blue-950/30 rounded-xl p-4 border border-blue-200 dark:border-blue-900 hover:border-blue-400 hover:shadow-sm transition-all",
            ),
            # Linguistic Diversity - Languages with emoji showcase
            Div(
                # Card header links to the creators page (language filter)
                A(
                    P(
                        "Languages",
                        cls="text-xs font-semibold text-purple-600 uppercase tracking-wider mb-2",
                    ),
                    H2(
                        format_number(total_languages),
                        cls="text-xl font-bold text-purple-600",
                    ),
                    href="/lists?tab=by-language",
                    cls="block no-underline hover:opacity-80 transition-opacity",
                ),
                # Top language emojis — each links to that language’s ranked creator list
                Div(
                    *(
                        [
                            A(
                                get_language_emoji(lang_code) or "🗣️",
                                href=f"/lists/language/{lang_code}",
                                title=f"{get_language_name(lang_code)}: {count} creators",
                                cls="text-2xl hover:scale-110 transition-transform inline-block",
                            )
                            for lang_code, count in top_languages
                        ]
                        if top_languages
                        else [Span("🗣️", cls="text-2xl")]
                    ),
                    cls="flex gap-1 justify-center mt-2 flex-wrap",
                ),
                P(
                    "content languages",
                    cls="text-xs text-purple-500 mt-1",
                ),
                cls="text-center bg-purple-50 dark:bg-purple-950/30 rounded-xl p-4 border border-purple-200 dark:border-purple-900 hover:border-purple-400 hover:shadow-sm transition-all",
            ),
            # Categories — content topic diversity (same source as /lists page)
            Div(
                # Card header links to the full category rankings list
                A(
                    P(
                        "Categories",
                        cls="text-xs font-semibold text-pink-600 uppercase tracking-wider mb-2",
                    ),
                    H2(
                        format_number(total_categories),
                        cls="text-xl font-bold text-pink-600",
                    ),
                    href="/lists?tab=by-category",
                    cls="block no-underline hover:opacity-80 transition-opacity",
                ),
                # Top category emojis — each links to that category's ranked creator list
                Div(
                    *(
                        [
                            A(
                                get_topic_category_emoji(cat_name) or "🏷️",
                                href=f"/lists/category/{slugify(cat_name)}",
                                title=f"{cat_name}: {count} creators",
                                cls="text-2xl hover:scale-110 transition-transform inline-block",
                            )
                            for cat_name, count in top_categories
                        ]
                        if top_categories
                        else [Span("🏷️", cls="text-2xl")]
                    ),
                    cls="flex gap-1 justify-center mt-2 flex-wrap",
                ),
                P(
                    "content topics",
                    cls="text-xs text-pink-500 mt-1",
                ),
                cls="text-center bg-pink-50 dark:bg-pink-950/30 rounded-xl p-4 border border-pink-200 dark:border-pink-900 hover:border-pink-400 hover:shadow-sm transition-all",
            ),
            cls="grid grid-cols-2 md:grid-cols-4 gap-6 md:gap-8 py-8 border-t border-b border-border",
        ),
        cls="bg-background rounded-lg border border-border p-6 md:p-8 mb-8",
    )


# ─────────────────────────────────────────────────────────────────────────────
# Filter pill helper — DRYs the 6 near-identical pill sections in _render_filter_bar
# ─────────────────────────────────────────────────────────────────────────────
_PILL_BASE = "px-2.5 py-1 rounded-md transition-all inline-block no-underline text-xs font-medium "
_PILL_INACTIVE = "bg-background border border-border hover:bg-accent text-foreground"


def _filter_pills(
    options: list[tuple[str, str, str]],
    current_val: str,
    active_cls: str,
    build_url: Callable[[str], str],
) -> Div:
    """Render a row of filter pills.

    Args:
        options:    [(value, label, emoji), ...]
        current_val: currently active value
        active_cls: Tailwind classes for the active state
        build_url:  ``(value: str) -> str`` — returns the href for a given filter value
    """
    return Div(
        *[
            A(
                f"{emoji} {label}" if emoji else label,
                href=build_url(val),
                cls=_PILL_BASE + (active_cls if current_val == val else _PILL_INACTIVE),
            )
            for val, label, emoji in options
        ],
        cls="flex gap-1.5 flex-wrap",
    )


def _render_filter_bar(
    search: str,
    sort: str,
    grade_filter: str,
    grade_counts: dict,
    language_filter: str = "all",
    activity_filter: str = "all",
    age_filter: str = "all",
    country_filter: str = "all",
    category_filter: str = "all",
    top_countries: list = None,
    top_categories: list = None,
    top_languages: list = None,
    total_count: int = 0,
    per_page: int = 50,
    database_size_estimate: int = 0,
) -> Div:
    """
    Clean horizontal card-based filter bar.

    Shows search + sort on top line, then 4 filter cards below.
    All filters visible at once, no accordion clicks needed.

    Space: ~150px, all filters visible
    Clicks: 0 (vs 1-4 with accordion)
    Design: Modern, card-based, professional
    """

    # ═══════════════════════════════════════════════════════════════
    # 1. SEARCH BAR — full-width pill, icon inside, inline clear button
    # ═══════════════════════════════════════════════════════════════
    _clear_url = _build_filter_url(
        sort=sort,
        search="",
        grade=grade_filter,
        language=language_filter,
        activity=activity_filter,
        age=age_filter,
        country=country_filter,
        category=category_filter,
    )
    search_status_message = (
        "Searching creators… About "
        f"{format_number(database_size_estimate)} creator records; broad searches can take a few seconds."
        if database_size_estimate
        else "Searching creators… Broad searches can take a few seconds."
    )
    search_bar = Form(
        Div(
            CreatorSearchField(
                input_id="creator-search-input",
                suggestion_id=DEFAULT_CREATOR_SEARCH_TARGET,
                placeholder="Search creators, niches, countries, categories…",
                aria_label="Search creators",
                value=search,
                input_cls="w-full h-11 pl-10 pr-9 rounded-full border border-border bg-background "
                "text-foreground text-sm placeholder:text-muted-foreground/70 "
                "focus:outline-none focus:ring-2 focus:ring-primary/25 focus:border-primary "
                "transition-shadow",
                root_cls="relative flex-1 min-w-0",
                clear_href=_clear_url if search else None,
                autofocus=bool(search),
            ),
            Button(
                "Search",
                type="submit",
                id="creator-search-submit",
                cls="h-11 px-4 rounded-full bg-primary text-primary-foreground text-sm font-semibold "
                "hover:opacity-90 focus:outline-none focus:ring-2 focus:ring-primary/40 "
                "disabled:opacity-60 disabled:cursor-wait",
            ),
            cls="flex items-center gap-2",
        ),
        Div(
            Loading(cls=(LoadingT.ring, LoadingT.sm, "text-primary"), aria_hidden="true"),
            Span(
                search_status_message,
                id="creator-search-status-message",
                cls="text-xs text-muted-foreground",
            ),
            id="creator-search-status",
            role="status",
            aria_live="polite",
            hidden=True,
            cls="items-center gap-2 pt-1.5",
        ),
        Input(type="hidden", name="sort", value=sort),
        Input(type="hidden", name="grade", value=grade_filter),
        Input(type="hidden", name="language", value=language_filter),
        Input(type="hidden", name="activity", value=activity_filter),
        Input(type="hidden", name="age", value=age_filter),
        Input(type="hidden", name="country", value=country_filter),
        Input(type="hidden", name="category", value=category_filter),
        Script(
            """
            (() => {
                const form = document.getElementById("creator-search-form");
                const status = document.getElementById("creator-search-status");
                const statusMessage = document.getElementById("creator-search-status-message");
                const submit = document.getElementById("creator-search-submit");
                const initialMessage = statusMessage.textContent;
                let recoveryTimer;
                let progressTimers = [];
                const reset = () => {
                    window.clearTimeout(recoveryTimer);
                    progressTimers.forEach(window.clearTimeout);
                    progressTimers = [];
                    statusMessage.textContent = initialMessage;
                    delete form.dataset.pending;
                    status.hidden = true;
                    status.classList.remove("flex");
                    submit.disabled = false;
                };
                form.addEventListener("submit", (event) => {
                    if (form.dataset.pending) {
                        event.preventDefault();
                        return;
                    }
                    form.dataset.pending = "true";
                    status.hidden = false;
                    status.classList.add("flex");
                    submit.disabled = true;
                    progressTimers = [
                        window.setTimeout(() => {
                            statusMessage.textContent =
                                "Still searching creator profiles; text matches can take longer than handle lookups.";
                        }, 3000),
                        window.setTimeout(() => {
                            statusMessage.textContent =
                                "This is taking longer than usual. We’ll show results or explain if the search times out.";
                        }, 8000),
                    ];
                    recoveryTimer = window.setTimeout(reset, 15000);
                });
                window.addEventListener("keydown", (event) => {
                    if (event.key === "Escape") reset();
                });
                if (window.navigation) {
                    window.navigation.addEventListener("navigateerror", reset);
                }
                window.addEventListener("pageshow", reset);
            })();
            """
        ),
        method="GET",
        action="/creators",
        id="creator-search-form",
    )

    # ═══════════════════════════════════════════════════════════════
    # 2. SORT CHIPS — <a> links, horizontally scrollable, zero JS
    #    Replaces onchange form submit (unreliable) with plain href navigation,
    #    consistent with how all other filter pills work.
    # ═══════════════════════════════════════════════════════════════
    _sort_opts = [
        ("subscribers", "📊", "Subscribers"),
        ("views", "👁", "Views"),
        ("engagement", "🔥", "Engagement"),
        ("quality", "⭐", "Quality"),
        ("recent", "🕐", "Recent"),
        ("consistency", "📈", "Consistent"),
        ("newest_channel", "🎉", "Newest"),
        ("oldest_channel", "👑", "Oldest"),
    ]
    _SORT_CHIP_BASE = (
        "inline-flex items-center gap-1.5 px-3 py-1.5 rounded-full "
        "no-underline transition-all shrink-0 "
    )
    _SORT_CHIP_ACTIVE = "bg-foreground text-background font-semibold border border-foreground"
    _SORT_CHIP_INACTIVE = (
        "bg-background border border-border text-muted-foreground "
        "hover:text-foreground hover:border-foreground/40"
    )
    sort_chips = Div(
        *[
            A(
                Span(emoji, cls="text-sm leading-none"),
                Span(label, cls="text-xs font-medium leading-none"),
                href=_build_filter_url(
                    sort=val,
                    search=search,
                    grade=grade_filter,
                    language=language_filter,
                    activity=activity_filter,
                    age=age_filter,
                    country=country_filter,
                    category=category_filter,
                ),
                cls=_SORT_CHIP_BASE + (_SORT_CHIP_ACTIVE if sort == val else _SORT_CHIP_INACTIVE),
            )
            for val, emoji, label in _sort_opts
        ],
        cls="flex gap-2 overflow-x-auto py-0.5",
        style="-ms-overflow-style:none;scrollbar-width:none;",
    )

    # ═══════════════════════════════════════════════════════════════
    # 3. ENGAGEMENT PILLS
    # ═══════════════════════════════════════════════════════════════
    grade_options = [
        ("all", "All creators", ""),
        ("A+", "High engagement", ""),
        ("A", "Good engagement", ""),
        ("B+", "Some engagement", ""),
        ("B", "Growing audience", ""),
        ("C", "Early stage", ""),
    ]

    grade_pills = _filter_pills(
        grade_options,
        grade_filter,
        active_cls="bg-primary text-primary-foreground shadow-sm",
        build_url=lambda v: _build_filter_url(
            sort=sort,
            search=search,
            grade=v,
            language=language_filter,
            activity=activity_filter,
            age=age_filter,
            country=country_filter,
            category=category_filter,
        ),
    )

    # ═══════════════════════════════════════════════════════════════
    # 4. LANGUAGE FILTER PILLS
    # ═══════════════════════════════════════════════════════════════
    # Dynamic from RPC — reflects the actual language distribution in the DB.
    # Falls back to popular defaults if the RPC returns nothing.
    _fallback_languages = [
        ("en", "English", "🇺🇸"),
        ("es", "Español", "🇪🇸"),
        ("ja", "日本語", "🇯🇵"),
        ("ko", "Korean", "🇰🇷"),
        ("zh", "Chinese", "🇨🇳"),
    ]
    language_options = [("all", "All", "🌍")]
    _lang_source = top_languages or []
    if _lang_source:
        for _lang_code, _lang_count in _lang_source[:7]:
            if not _lang_code:
                continue
            language_options.append(
                (
                    _lang_code,
                    get_language_name(_lang_code),
                    get_language_emoji(_lang_code),
                )
            )
    else:
        language_options.extend(_fallback_languages)

    language_pills = _filter_pills(
        language_options,
        language_filter,
        active_cls="bg-blue-100 text-blue-700 border border-blue-300",
        build_url=lambda v: _build_filter_url(
            sort=sort,
            search=search,
            grade=grade_filter,
            language=v,
            activity=activity_filter,
            age=age_filter,
            country=country_filter,
            category=category_filter,
            per_page=per_page,
        ),
    )

    # ═══════════════════════════════════════════════════════════════
    # 5. ACTIVITY FILTER PILLS
    # ═══════════════════════════════════════════════════════════════
    activity_options = [
        ("all", "All", "📊"),
        ("active", "Active (>5/mo)", "🔥"),
        ("dormant", "Dormant (<1/mo)", "⚠️"),
    ]

    activity_pills = _filter_pills(
        activity_options,
        activity_filter,
        active_cls="bg-green-100 text-green-700 border border-green-300",
        build_url=lambda v: _build_filter_url(
            sort=sort,
            search=search,
            grade=grade_filter,
            language=language_filter,
            activity=v,
            age=age_filter,
            country=country_filter,
            category=category_filter,
        ),
    )

    # ═══════════════════════════════════════════════════════════════
    # 6. CHANNEL AGE FILTER PILLS
    # ═══════════════════════════════════════════════════════════════
    age_options = [
        ("all", "All", "📅"),
        ("new", "0–1 yr", "🆕"),
        ("established", "1–10 yrs", "🏆"),
        ("veteran", "10+ yrs", "👑"),
    ]

    age_pills = _filter_pills(
        age_options,
        age_filter,
        active_cls="bg-purple-100 text-purple-700 border border-purple-300",
        build_url=lambda v: _build_filter_url(
            sort=sort,
            search=search,
            grade=grade_filter,
            language=language_filter,
            activity=activity_filter,
            age=v,
            country=country_filter,
            category=category_filter,
        ),
    )

    # ═══════════════════════════════════════════════════════════════
    # 7. COUNTRY FILTER PILLS
    # ═══════════════════════════════════════════════════════════════
    # Use top countries from stats, default to popular ones if not provided
    if top_countries is None:
        top_countries = []

    country_options = [("all", "All", "🌍")]

    # Add top countries from database stats
    for country_code, count in top_countries[:8] if top_countries else []:
        flag = get_country_flag(country_code) or "🏴"
        country_options.append((country_code, f"{flag} {country_code.upper()}", flag))

    # Country pills use a custom label format (flag + code only), so built manually
    country_pills = Div(
        *[
            A(
                label if emoji == "🌍" else f"{emoji} {label.split()[-1]}",
                href=_build_filter_url(
                    sort=sort,
                    search=search,
                    grade=grade_filter,
                    language=language_filter,
                    activity=activity_filter,
                    age=age_filter,
                    country=val,
                    category=category_filter,
                ),
                cls=_PILL_BASE
                + (
                    "bg-orange-100 text-orange-700 border border-orange-300"
                    if country_filter == val
                    else _PILL_INACTIVE
                ),
            )
            for val, label, emoji in country_options
        ],
        cls="flex gap-1.5 flex-wrap",
    )

    # ═══════════════════════════════════════════════════════════════
    # 8. CATEGORY FILTER PILLS (dynamic from DB stats)
    # ═══════════════════════════════════════════════════════════════
    if top_categories is None:
        top_categories = []

    category_options = [("all", "All", "🏷️")]
    for cat_name, _count in top_categories[:9]:
        if not cat_name:  # Skip None/empty to avoid crashes
            continue
        emoji = get_topic_category_emoji(cat_name)
        # Shorten long Wikipedia-style names for pill display
        short_name = cat_name.split("/")[-1].strip()  # "Music" not "https://...Music"
        if not short_name:  # Skip if splitting resulted in empty string
            continue
        category_options.append((cat_name, short_name, emoji))

    category_pills = _filter_pills(
        category_options,
        category_filter,
        active_cls="bg-pink-100 text-pink-700 border border-pink-300",
        build_url=lambda v: _build_filter_url(
            sort=sort,
            search=search,
            grade=grade_filter,
            language=language_filter,
            activity=activity_filter,
            age=age_filter,
            country=country_filter,
            category=v,
            per_page=per_page,
        ),
    )

    # ═══════════════════════════════════════════════════════════════
    # 9. COUNT ACTIVE FILTERS
    # Includes search so the FAB badge correctly reflects a text-only search.
    # Strip whitespace so "   " doesn't inflate the badge when the input is blank.
    # ═══════════════════════════════════════════════════════════════
    active_filters = bool(search and search.strip()) + sum(
        f != "all"
        for f in (
            grade_filter,
            language_filter,
            activity_filter,
            age_filter,
            country_filter,
            category_filter,
        )
    )

    # ═══════════════════════════════════════════════════════════════
    # 10. BUILD FLOATING FILTER BUTTON
    #
    # IMPORTANT: this element must NOT be a descendant of any element
    # with backdrop-filter/backdrop-blur. Chromium and Safari create a
    # new containing block for position:fixed children of such elements,
    # causing the FAB to be anchored to the sticky bar instead of the
    # viewport. It is rendered as a sibling of the sticky bar (see §12).
    # ═══════════════════════════════════════════════════════════════
    filter_button = A(
        # Decorative — aria_label on the <a> already describes the action
        UkIcon("sliders-horizontal", cls="size-5 shrink-0", aria_hidden="true"),
        # Label: hidden on mobile (icon-only circle), visible on sm+
        Span("Filters", cls="hidden sm:inline text-sm font-semibold leading-none"),
        # Active count badge
        (
            Span(
                str(active_filters),
                cls="absolute -top-1.5 -right-1.5 bg-red-500 text-white text-[10px] font-bold min-w-[1.1rem] h-[1.1rem] px-0.5 rounded-full flex items-center justify-center leading-none",
                aria_label=f"{active_filters} active filters",
            )
            if active_filters > 0
            else None
        ),
        href="#filter-modal",
        uk_toggle=True,
        aria_label=(
            f"Open filters ({active_filters} active)" if active_filters else "Open filters"
        ),
        # Must stay outside any backdrop-filter ancestor (see §12 return block)
        cls="fixed bottom-6 right-6 z-[999] flex items-center gap-2 "
        "bg-violet-600 hover:bg-violet-700 active:bg-violet-800 text-white "
        "p-3.5 sm:px-5 sm:py-3 rounded-full "
        "shadow-xl hover:shadow-violet-500/40 "
        "transition-all duration-150 hover:scale-105 active:scale-95 no-underline",
    )

    # ═══════════════════════════════════════════════════════════════
    # 11. BUILD FILTER MODAL WITH ACCORDION
    # ═══════════════════════════════════════════════════════════════

    # Reset filters link
    reset_link = (
        A(
            "Reset All Filters",
            href=_build_filter_url(
                sort=sort,
                search=search,
                grade="all",
                language="all",
                activity="all",
                age="all",
                country="all",
                category="all",
            ),
            cls="text-sm font-medium text-purple-600 hover:text-purple-700 hover:underline",
        )
        if active_filters > 0
        else None
    )

    # Track which filter values are explicitly shown as pills — to detect when the
    # active filter is outside the top-N set and needs an "active selection" pill.
    _top_country_codes = {str(code).upper() for code, _ in (top_countries or [])[:8]}
    _top_lang_codes = {code for code, _ in _lang_source[:7]}
    _top_cat_names = {cat for cat, _ in (top_categories or [])[:9] if cat}

    # Single dict passed into _render_typeahead_section and render_filter_suggestions
    # so filter state is never threaded as positional args.
    _current_filters = {
        "sort": sort,
        "search": search,
        "grade": grade_filter,
        "language": language_filter,
        "activity": activity_filter,
        "age": age_filter,
        "country": country_filter,
        "category": category_filter,
    }

    filter_modal = Div(
        Div(
            Div(
                # Header
                Div(
                    Div(
                        H3(
                            "Filter Creators",
                            cls="text-xl font-bold text-foreground mb-1",
                        ),
                        P(
                            (
                                f"{total_count:,} creators"
                                if total_count
                                else f"{grade_counts.get('all', 0)} on this page"
                            ),
                            cls=_CLS_MUTED_SM,
                        ),
                        cls="flex-1",
                    ),
                    # Close button
                    Button(
                        Span("✕", cls="text-xl"),
                        cls="uk-modal-close-default p-2 hover:bg-accent rounded-lg transition-colors",
                        type="button",
                    ),
                    cls="flex items-start justify-between mb-4 pb-4 border-b border-border",
                ),
                # Reset link
                (
                    Div(
                        reset_link,
                        cls="mb-4",
                    )
                    if reset_link
                    else None
                ),
                # Accordion with filters
                Accordion(
                    AccordionItem(
                        "Engagement",
                        Div(
                            (
                                _active_filter_pill(
                                    {
                                        "B+": "Some engagement",
                                        "B": "Growing audience",
                                        "C": "Early stage",
                                    }.get(grade_filter, grade_filter),
                                    _build_filter_url(
                                        sort=sort,
                                        search=search,
                                        grade="all",
                                        language=language_filter,
                                        activity=activity_filter,
                                        age=age_filter,
                                        country=country_filter,
                                        category=category_filter,
                                    ),
                                )
                                if grade_filter not in {"all", "A+", "A", "B+", "B", "C"}
                                else None
                            ),
                            grade_pills,
                        ),
                        open=(grade_filter != "all"),
                    ),
                    AccordionItem(
                        "Category",
                        Div(
                            # Active-selection pill when the active value isn't a top-N pill
                            (
                                _active_filter_pill(
                                    f"{get_topic_category_emoji(category_filter)} "
                                    f"{category_filter.split('/')[-1].strip() or category_filter}",
                                    _build_filter_url(
                                        sort=sort,
                                        search=search,
                                        grade=grade_filter,
                                        language=language_filter,
                                        activity=activity_filter,
                                        age=age_filter,
                                        country=country_filter,
                                        category="all",
                                    ),
                                )
                                if category_filter != "all"
                                and category_filter not in _top_cat_names
                                else None
                            ),
                            category_pills,
                            _render_typeahead_section(
                                "category",
                                "Search categories\u2026",
                                _current_filters,
                            ),
                        ),
                        open=(category_filter != "all"),
                    ),
                    AccordionItem(
                        "Language",
                        Div(
                            (
                                _active_filter_pill(
                                    (get_language_emoji(language_filter) or "\U0001f310")
                                    + " "
                                    + get_language_name(language_filter),
                                    _build_filter_url(
                                        sort=sort,
                                        search=search,
                                        grade=grade_filter,
                                        language="all",
                                        activity=activity_filter,
                                        age=age_filter,
                                        country=country_filter,
                                        category=category_filter,
                                    ),
                                )
                                if language_filter != "all"
                                and language_filter not in _top_lang_codes
                                else None
                            ),
                            language_pills,
                            _render_typeahead_section(
                                "language",
                                "Search languages\u2026",
                                _current_filters,
                            ),
                        ),
                        open=(language_filter != "all"),
                    ),
                    AccordionItem(
                        "Country",
                        Div(
                            (
                                _active_filter_pill(
                                    (get_country_flag(country_filter) or "\U0001f3f4")
                                    + " "
                                    + country_filter.upper(),
                                    _build_filter_url(
                                        sort=sort,
                                        search=search,
                                        grade=grade_filter,
                                        language=language_filter,
                                        activity=activity_filter,
                                        age=age_filter,
                                        country="all",
                                        category=category_filter,
                                    ),
                                )
                                if country_filter != "all"
                                and country_filter.upper() not in _top_country_codes
                                else None
                            ),
                            country_pills,
                            _render_typeahead_section(
                                "country",
                                "Search countries\u2026",
                                _current_filters,
                            ),
                        ),
                        open=(country_filter != "all"),
                    ),
                    AccordionItem(
                        "Activity Level",
                        activity_pills,
                        open=(activity_filter != "all"),
                    ),
                    AccordionItem(
                        "Channel Age",
                        age_pills,
                        open=(age_filter != "all"),
                    ),
                    multiple=True,
                    collapsible=True,
                    cls="space-y-2",
                ),
                cls="uk-modal-body bg-background rounded-t-3xl md:rounded-2xl p-6 max-h-[85vh] overflow-y-auto",
            ),
            cls="uk-modal-dialog uk-margin-auto-vertical",
        ),
        id="filter-modal",
        uk_modal="bg-close: true; esc-close: true;",
        cls="uk-modal",
    )

    # ═══════════════════════════════════════════════════════════════
    # 12. RETURN CLEAN TOP BAR + FLOATING BUTTON + MODAL
    #
    # ═══════════════════════════════════════════════════════════════
    # 12. RETURN: sticky bar + FAB + modal
    #
    # FAB and modal are siblings of the sticky bar, NOT children.
    # backdrop-blur-sm (backdrop-filter) creates a containing block in
    # Chromium/Safari that breaks position:fixed on descendants.
    # ═══════════════════════════════════════════════════════════════
    return Div(
        # ── Sticky search + sort bar ──────────────────────────────
        Div(
            Div(
                search_bar,
                sort_chips,
                cls="flex flex-col gap-2.5",
            ),
            cls="sticky top-0 bg-background/95 backdrop-blur-sm border-b border-border px-4 py-3 shadow-sm z-30",
        ),
        # ── FAB + modal: must be outside the backdrop-blur div above
        filter_button,
        filter_modal,
    )


def _render_creators_grid(
    creators: list[dict], favourite_ids: set[str] | None = None, compare_a_id: str = ""
) -> Div:
    """Grid of creator cards with strict row-based layout."""
    _favs = favourite_ids or set()
    return Div(
        *[
            _render_creator_card(
                creator,
                is_favourited=safe_get_value(creator, "id", "") in _favs,
                compare_a_id=compare_a_id,
            )
            for creator in creators
        ],
        cls="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-5",
    )


# =============================================================================
# CREATOR CARD SECTION BUILDERS
# =============================================================================


def _build_card_header(
    thumbnail_url: str,
    channel_name: str,
    channel_url: str,
    custom_url: str,
    current_subs: int,
    current_videos: int,
    rank: str,
    channel_age_days: int,
) -> Div:
    """Build card header: award-showcase rank badge, avatar, channel name, handle, and quick stats.

    No nested <a> tags — the whole card is already wrapped in an <a> by the
    caller, so channel_name is plain H3 text.  The YouTube link lives only in
    the footer as a <button onclick> to avoid invalid HTML nesting.
    """
    # Normalize custom URL to handle both "@" and non-"@" formats, but display with "@" for familiarity
    handle_display = f"@{custom_url.lstrip('@')}" if custom_url else None

    # Award-style rank colouring: gold top-3, silver top-10, neutral otherwise
    try:
        rank_int = int(rank)
    except (ValueError, TypeError):
        rank_int = 999
    rank_cls = (
        "bg-amber-400 text-amber-900"
        if rank_int <= 3
        else (
            "bg-slate-300 dark:bg-slate-600 text-slate-700 dark:text-slate-200"
            if rank_int <= 10
            else "bg-accent text-muted-foreground border border-border"
        )
    )

    return Div(
        # Avatar with rank badge anchored to its bottom-left corner
        Div(
            Img(
                src=thumbnail_url,
                alt=channel_name,
                cls="w-14 h-14 rounded-xl object-cover ring-2 ring-border",
            ),
            Div(
                f"#{rank}",
                cls=f"absolute -bottom-2 -left-2 {rank_cls} text-xs font-bold px-1.5 py-0.5 rounded-md shadow-sm whitespace-nowrap",
            ),
            cls="relative shrink-0",
        ),
        # Channel name + handle + quick stats — plain text, no nested <a>
        Div(
            H3(
                channel_name,
                cls="font-bold text-base text-foreground leading-tight truncate group-hover:text-primary transition-colors",
            ),
            (
                P(handle_display, cls="text-xs text-muted-foreground truncate mt-0.5")
                if handle_display
                else None
            ),
            P(
                f"{format_number(current_subs)} subs · {current_videos} videos",
                cls="text-xs text-muted-foreground truncate mt-0.5",
            ),
            cls="flex-1 min-w-0",
        ),
        cls="flex items-start gap-3",
    )


def _build_primary_metrics(
    current_subs: int, subs_change: int, current_views: int, views_change: int
) -> Div:
    """Build primary metrics section (subscribers and views)."""
    return Div(
        # Subscribers
        Div(
            Div(
                P("SUBSCRIBERS", cls=_CLS_LABEL),
                YtSourceBadge(),
                cls="flex items-center justify-center gap-1.5",
            ),
            H2(
                format_number(current_subs),
                cls="text-2xl sm:text-3xl font-bold text-blue-600 dark:text-blue-400 mt-1 truncate",
                title=f"{current_subs:,}",
            ),
            P(
                (
                    f"{format_number(subs_change, signed=True)} (30d)"
                    if subs_change is not None
                    else "—"
                ),
                cls="text-xs text-muted-foreground mt-1",
            ),
            cls="bg-blue-50 dark:bg-blue-900/20 rounded-lg p-3 text-center min-w-0 overflow-hidden",
        ),
        # Views
        Div(
            Div(
                P("VIEWS", cls=_CLS_LABEL),
                YtSourceBadge(),
                cls="flex items-center justify-center gap-1.5",
            ),
            H2(
                format_number(current_views),
                cls="text-2xl sm:text-3xl font-bold text-purple-600 dark:text-purple-400 mt-1 truncate",
                title=f"{current_views:,}",
            ),
            P(
                (
                    f"{format_number(views_change, signed=True)} (30d)"
                    if views_change is not None
                    else "—"
                ),
                cls="text-xs text-muted-foreground mt-1",
            ),
            cls="bg-purple-50 dark:bg-purple-900/20 rounded-lg p-3 text-center min-w-0 overflow-hidden",
        ),
        cls="grid grid-cols-2 gap-3 mb-4",
    )


def _format_ad_revenue(amount: float | None) -> str:
    return f"${format_number(round(amount))}" if amount is not None else "Unavailable"


def _format_ad_revenue_range(estimate: RevenueEstimate, *, annualized: bool = False) -> str:
    if estimate.low_usd is None or estimate.high_usd is None:
        return "Unavailable"
    months = 12 if annualized else 1
    return (
        f"{_format_ad_revenue(estimate.low_usd * months)} - "
        f"{_format_ad_revenue(estimate.high_usd * months)}"
    )


def _earnings_methodology_link() -> A:
    return A(
        "How this is estimated",
        href="/methodology",
        cls="text-xs text-primary underline underline-offset-2",
    )


def _build_performance_metrics(
    avg_views_per_video: int,
    current_videos: int,
    revenue_estimate: RevenueEstimate,
    views_per_sub: float,
) -> Div:
    """Build performance metrics grid."""
    return Div(
        Div(
            P(
                "AVG VIEWS",
                cls="text-xs font-semibold text-muted-foreground uppercase",
            ),
            P(
                format_number(avg_views_per_video),
                cls="text-lg font-bold text-foreground mt-1 truncate",
                title=f"{avg_views_per_video:,}",
            ),
            P("per video", cls=_CLS_MUTED_XS),
            cls="bg-accent rounded-lg p-3 text-center min-w-0 overflow-hidden",
        ),
        Div(
            Div(
                P("VIDEOS", cls="text-xs font-semibold text-muted-foreground uppercase"),
                YtSourceBadge(),
                cls="flex items-center justify-center gap-1.5",
            ),
            P(
                format_number(current_videos),
                cls="text-lg font-bold text-foreground mt-1 truncate",
                title=f"{current_videos:,}",
            ),
            P("published", cls=_CLS_MUTED_XS),
            cls="bg-accent rounded-lg p-3 text-center min-w-0 overflow-hidden",
        ),
        Div(
            P(
                "VIEWS/SUB",
                cls="text-xs font-semibold text-indigo-700 dark:text-indigo-400 uppercase",
            ),
            P(
                f"{format_float(views_per_sub, 1)}x",
                cls="text-lg font-bold text-indigo-600 dark:text-indigo-400 mt-1 truncate",
                title=f"{views_per_sub:.2f}x",
            ),
            P("audience reach", cls="text-xs text-indigo-500 dark:text-indigo-400"),
            cls="bg-indigo-50 dark:bg-indigo-900/20 rounded-lg p-3 text-center min-w-0 overflow-hidden",
        ),
        Div(
            Div(
                P(
                    "EST. AD REVENUE",
                    cls="text-xs font-semibold text-green-700 dark:text-green-400 uppercase",
                ),
                EstimatedBadge(),
                cls="flex items-center justify-center gap-1.5",
            ),
            P(
                _format_ad_revenue_range(revenue_estimate),
                cls="text-lg font-bold text-green-600 dark:text-green-400 mt-1 truncate",
                title=(
                    f"{_format_ad_revenue_range(revenue_estimate)} / month; "
                    "ad revenue scenario range only"
                ),
            ),
            Div(
                P(
                    f"Confidence: {revenue_estimate.confidence.replace('_', ' ').capitalize()}",
                    cls="text-xs text-green-600 dark:text-green-400",
                ),
                P(
                    f"Model: {revenue_estimate.model_version}",
                    cls="text-xs text-green-600 dark:text-green-400",
                ),
                P("/month scenario range", cls="text-xs text-green-600 dark:text-green-400"),
                cls="flex flex-col items-center",
            ),
            cls="bg-green-50 dark:bg-green-900/20 rounded-lg p-3 text-center min-w-0 overflow-hidden",
        ),
        cls="grid grid-cols-2 sm:grid-cols-4 gap-3 mb-4",
    )


def _build_growth_trend(
    growth_rate: float,
    growth_label: str,
    growth_style: str,
    subs_change: int | None = None,
) -> Div:
    """
    Build growth trend indicator section.

    Handles three states:
    1. Valid growth data: Shows percentage, label, and bar
    2. Tracking in progress (NULL/None): Shows "tracking" badge
    3. Zero growth with valid baseline: Shows 0% (legitimate)
    """
    # Check if growth data is available (not None/NULL from DB)
    has_growth_data = subs_change is not None

    if not has_growth_data:
        return Div(
            Div(
                P(
                    "GROWTH TRACKING",
                    cls="text-xs font-semibold text-muted-foreground",
                ),
                Div(
                    Span("📊", cls="text-2xl"),
                    Span(
                        "Initializing...",
                        cls="px-3 py-1.5 text-xs font-semibold rounded-full bg-blue-100 dark:bg-blue-900/30 text-blue-700 dark:text-blue-300 border border-blue-200 dark:border-blue-800",
                    ),
                    cls="flex items-center gap-3",
                ),
                P(
                    "Growth metrics available in 7+ days",
                    cls="text-xs text-muted-foreground mt-2",
                ),
                cls="flex flex-col items-center justify-center gap-2",
            ),
            cls="bg-gradient-to-br from-blue-50 dark:from-blue-900/10 to-indigo-50 dark:to-indigo-900/10 rounded-lg p-4 mb-4 border border-blue-100 dark:border-blue-900/30",
        )

    # Has valid growth data - show normal growth bar
    return Div(
        Div(
            P(
                "30-DAY TREND",
                cls="text-xs font-semibold text-muted-foreground",
            ),
            Div(
                P(
                    f"{growth_rate:+.1f}%",
                    cls="text-sm font-bold text-foreground",
                ),
                Span(
                    growth_label,
                    cls=f"px-2 py-1 text-xs font-semibold rounded-full border {growth_style}",
                ),
                cls="flex items-center gap-2",
            ),
            cls="flex justify-between items-center mb-3",
        ),
        # Growth bar
        Div(
            Div(
                cls=(
                    "h-2 bg-green-500 rounded-full"
                    if growth_rate >= 0
                    else "h-2 bg-red-500 rounded-full"
                ),
                style=f"width: {min(100, max(0, abs(growth_rate) * 5))}%",
            ),
            cls="w-full h-2 bg-border rounded-full overflow-hidden",
        ),
        cls=(
            "bg-green-50 dark:bg-green-900/20 rounded-lg p-3 mb-4"
            if growth_rate >= 0
            else "bg-red-50 dark:bg-red-900/20 rounded-lg p-3 mb-4"
        ),
    )


def _render_content_dna_preview(transcript_keywords, metadata=None, uploaded_at=None) -> Div | None:
    """Render bounded topics with explicit source and date provenance."""
    profile = parse_creator_topics(transcript_keywords, metadata, uploaded_at)
    if not profile.topics:
        return None

    chips = [
        Span(
            topic,
            cls="px-2 py-0.5 rounded text-xs text-foreground/60 bg-muted border border-border/50 break-words max-w-full",
        )
        for topic in profile.topics[:12]
    ]
    labels = [profile.source_label]
    if profile.computed_at:
        labels.append(f"Computed {profile.computed_at[:10]}")
    elif profile.uploaded_at:
        labels.append(f"Uploaded {profile.uploaded_at[:10]}; computation date unavailable")

    return Details(
        Summary(
            "Content keywords",
            cls="text-xs text-muted-foreground cursor-pointer select-none py-0.5",
        ),
        P(" | ".join(labels), cls="text-xs text-muted-foreground pt-2 break-words"),
        Div(*chips, cls="flex flex-wrap gap-1.5 pt-2"),
        cls="px-1",
    )


def _render_topic_categories(topic_categories: str | None) -> Div | None:
    """
    Render topic categories as clean emoji-only pills.

    Args:
        topic_categories: Comma-separated category names from DB
                         (e.g., "Music,Entertainment,Video game culture")

    Returns:
        Div with minimal emoji pills, or None if no categories

    Design: Ultra-clean emoji-only badges with subtle colors.
            Full category name appears on hover with Wikipedia link.
            Reduces visual overload while maintaining context.
    """
    if not topic_categories:
        return None

    # Parse categories - may be JSON array or comma-separated string
    raw_categories = []
    try:
        # Try parsing as JSON first (e.g., '["https://...", "https://..."]')
        parsed = json.loads(topic_categories)
        if isinstance(parsed, list):
            raw_categories = [str(item).strip() for item in parsed if item]
        else:
            raw_categories = [str(parsed).strip()]
    except (json.JSONDecodeError, TypeError):
        # Fallback to comma-separated string
        raw_categories = [cat.strip() for cat in str(topic_categories).split(",") if cat.strip()]

    if not raw_categories:
        return None

    # Extract category names from Wikipedia URLs
    categories = []
    for item in raw_categories:
        # If it's a Wikipedia URL, extract the category name from the slug
        if "wikipedia.org/wiki/" in item:
            try:
                # Extract everything after the last /wiki/
                slug = item.split("/wiki/")[-1].rstrip("/")
                # Decode URL encoding and convert underscores to spaces
                name = unquote(slug).replace("_", " ")
                if name:
                    categories.append(name)
            except Exception:
                continue
        else:
            # It's already a category name
            clean_name = item.strip("\"'[]").strip()
            if clean_name:
                categories.append(clean_name)

    if not categories:
        return None

    # Color palette for pills (subtle, professional)
    pill_colors = [
        "bg-blue-100 dark:bg-blue-900/40 hover:bg-blue-200 dark:hover:bg-blue-800/60",
        "bg-purple-100 dark:bg-purple-900/40 hover:bg-purple-200 dark:hover:bg-purple-800/60",
        "bg-green-100 dark:bg-green-900/40 hover:bg-green-200 dark:hover:bg-green-800/60",
        "bg-pink-100 dark:bg-pink-900/40 hover:bg-pink-200 dark:hover:bg-pink-800/60",
        "bg-indigo-100 dark:bg-indigo-900/40 hover:bg-indigo-200 dark:hover:bg-indigo-800/60",
    ]

    # Build emoji-only pills (limit to 5 for clean display)
    category_pills = []
    for idx, cat in enumerate(categories[:5]):
        emoji = get_topic_category_emoji(cat)
        # Create clean Wikipedia URL from category name (URL-encoded for special characters)
        wiki_slug = quote(cat.replace(" ", "_"))
        wiki_url = f"https://en.wikipedia.org/wiki/{wiki_slug}"
        color = pill_colors[idx % len(pill_colors)]

        category_pills.append(
            A(
                emoji,
                href=wiki_url,
                target="_blank",
                rel="noopener noreferrer",
                cls=f"inline-flex items-center justify-center w-8 h-8 rounded-full {color} text-base transition-all duration-200 no-underline hover:scale-110",
                title=f"{cat} (click to learn more)",
            )
        )

    return Div(
        *category_pills,
        cls="flex items-center justify-center gap-2 py-2 px-3 mb-3",
    )


def _render_bio(bio: str | None, max_chars: int = 130) -> P | None:
    """Render a truncated bio paragraph, or None if no bio is available."""
    if not bio:
        return None
    text = bio[:max_chars].rstrip() + "…" if len(bio) > max_chars else bio
    return P(
        text,
        cls="text-xs text-muted-foreground leading-relaxed mb-4 line-clamp-2",
    )


def _build_card_footer(
    last_updated: str,
    channel_url: str,
    creator_id: str = "",
    is_favourited: bool = False,
    last_synced: str = "",
) -> Div:
    """Card footer: recorded sync timestamp + optional heart + YouTube link.

    The YouTube link and favourite heart are <button> elements rather than <a>
    because the whole card is already wrapped in an <a> (profile link).
    Nested <a> tags are invalid HTML and cause browsers to silently drop the
    inner link.  Both buttons call event.stopPropagation() to prevent the card
    click from also triggering the outer link.
    """
    # json.dumps produces a fully JS-safe quoted string (handles backslashes,
    # newlines, and all special chars), not just single-quote substitution.
    js_url = json.dumps(channel_url)  # e.g. '"https://youtube.com/..."'

    # Heart button — only rendered when creator_id is available
    if creator_id:
        heart_cls = "w-3.5 h-3.5" + (
            " fill-red-500 text-red-500" if is_favourited else " text-gray-400"
        )
        heart_btn = Div(
            Button(
                UkIcon("heart", cls=heart_cls),
                hx_post=f"/creator/{creator_id}/favourite",
                hx_target=f"#fav-btn-{creator_id}",
                hx_swap="outerHTML",
                type="button",
                onclick="event.stopPropagation(); event.preventDefault();",
                aria_label="Toggle favourite",
                cls="flex items-center text-xs font-semibold text-gray-400 hover:text-red-500 dark:text-gray-500 dark:hover:text-red-400 transition-colors bg-transparent border-0 p-0 cursor-pointer",
            ),
            id=f"fav-btn-{creator_id}",
        )
    else:
        heart_btn = None

    return Div(
        Div(
            UkIcon("clock", cls="w-3 h-3 mr-1 opacity-50"),
            Span(
                (
                    f"Last synced {format_date_relative(last_synced)}"
                    if last_synced
                    else "Never synced"
                ),
                cls=_CLS_MUTED_XS,
                title=CREATOR_FRESHNESS_POLICY,
            ),
            cls="flex items-center gap-0.5",
        ),
        Div(
            heart_btn,
            # <button> stops the card-level click; JS opens YouTube in a new tab
            YoutubeChannelButton(
                channel_url,
                variant="ghost",
                as_button=True,
                onclick_js=f"event.stopPropagation(); event.preventDefault(); window.open({js_url}, '_blank', 'noopener,noreferrer')",
                size="sm",
            ),
            cls="flex items-center gap-3",
        ),
        cls="flex justify-between items-center mt-auto pt-3 border-t border-border",
    )


def _build_info_strip(
    language: str,
    country_code: str,
    channel_age_days: int,
    monthly_uploads: float,
    custom_url: str = "",
) -> Div | None:
    """Build clean emoji/icon strip showing key channel info."""
    # Build icon list
    icons = []

    # Country flag
    country_flag = get_country_flag(country_code)
    if country_flag:
        icons.append(
            Span(
                country_flag,
                title=f"Country: {country_code.upper()}",
                cls="text-lg",
            )
        )

    # Language
    if language:
        icons.append(
            Span(
                get_language_emoji(language),
                title=f"Language: {get_language_name(language)}",
                cls="text-lg",
            )
        )

    if channel_age_days:
        icons.append(
            Span(
                f"{get_age_emoji(channel_age_days)} {format_channel_age(channel_age_days)}",
                title=f"Channel age: {get_age_title(channel_age_days)}",
                cls="text-xs font-medium text-muted-foreground",
            )
        )

    activity_badge = get_activity_badge(monthly_uploads)
    if activity_badge:
        icons.append(
            Span(
                activity_badge,
                title=f"Upload frequency: {get_activity_title(monthly_uploads)}",
                cls="text-xs font-medium text-muted-foreground",
            )
        )

    if not icons:
        return None

    return Div(
        *icons,
        cls="flex items-center justify-center gap-3 py-2 bg-accent rounded-lg",
    )


def _build_recent_performance(
    avg_views_10: int | None,
    current_subs: int,
    avg_days_between_uploads: float | None,
    is_made_for_kids: bool,
    has_long_upload_status: bool,
) -> Div | None:
    """
    Tier 1 — "Recent Performance" microcard section (Tufte / Economist style).

    Shows a reach microbar (avg views of last 10 videos as % of subscribers)
    and upload cadence pill.  Brand safety badges only shown when relevant.

    Hidden entirely when avg_views_10 is not yet populated (pre-migration data).
    """
    if avg_views_10 is None:
        return None

    # ── Reach % bar ──────────────────────────────────────────────────────────
    # Reach = avg_views_10 / current_subscribers.  Reference ceiling = 10% of subs.
    # Below 2% → red (ghost channel); 2–7% → amber; ≥7% → green (highly engaged).
    reach_pct: float = (avg_views_10 / current_subs * 100) if current_subs > 0 else 0.0
    bar_pct = min(reach_pct / 10 * 100, 100)  # scale to a 10%-of-subs ceiling

    if reach_pct >= 7:
        bar_fill = "bg-emerald-500"
        reach_color = "text-emerald-600 dark:text-emerald-400"
        reach_label_cls = "bg-emerald-50 dark:bg-emerald-900/30 text-emerald-700 dark:text-emerald-300 border-emerald-200 dark:border-emerald-800"
    elif reach_pct >= 2:
        bar_fill = "bg-amber-400"
        reach_color = "text-amber-600 dark:text-amber-400"
        reach_label_cls = "bg-amber-50 dark:bg-amber-900/30 text-amber-700 dark:text-amber-300 border-amber-200 dark:border-amber-800"
    else:
        bar_fill = "bg-red-400"
        reach_color = "text-red-500 dark:text-red-400"
        reach_label_cls = "bg-red-50 dark:bg-red-900/30 text-red-700 dark:text-red-300 border-red-200 dark:border-red-800"

    reach_row = Div(
        # Label + value — left column
        Div(
            Span(
                "REACH",
                cls="text-[10px] font-semibold text-muted-foreground uppercase tracking-wide",
            ),
            Span(
                f"{format_percentage(reach_pct / 100)} of subs",
                cls=f"text-xs font-bold {reach_color}",
            ),
            cls="flex flex-col gap-0.5 min-w-[90px]",
        ),
        # Microbar — right column, Tufte-style: one thin rule, no grid
        Div(
            Div(
                cls=f"h-[5px] rounded-sm {bar_fill} transition-all",
                style=f"width:{bar_pct:.1f}%",
            ),
            cls="flex-1 h-[5px] bg-border rounded-sm overflow-hidden self-center",
            title=f"{format_number(avg_views_10)} avg views on last 10 videos",
        ),
        # Avg views absolute — right label
        Span(
            format_number(avg_views_10),
            cls="text-xs font-semibold text-muted-foreground text-right min-w-[44px]",
        ),
        cls="flex items-center gap-2",
    )

    # ── Cadence pill + brand-safety badges ───────────────────────────────────
    badges: list = []

    if avg_days_between_uploads is not None:
        if avg_days_between_uploads < 1:
            cadence_str = "multiple/day"
        elif avg_days_between_uploads < 7:
            cadence_str = f"every {avg_days_between_uploads:.0f}d"
        else:
            weeks = avg_days_between_uploads / 7
            cadence_str = f"every {weeks:.1f}w"
        badges.append(
            Span(
                f"⏱ {cadence_str}",
                cls="text-[10px] font-medium px-2 py-0.5 rounded-full bg-slate-100 dark:bg-slate-800 text-slate-600 dark:text-slate-300 border border-slate-200 dark:border-slate-700",
                title="Average days between uploads (last 10 videos)",
            )
        )

    if is_made_for_kids:
        badges.append(
            Span(
                "🧸 Kids",
                cls="text-[10px] font-medium px-2 py-0.5 rounded-full bg-yellow-50 dark:bg-yellow-900/30 text-yellow-700 dark:text-yellow-300 border border-yellow-200 dark:border-yellow-700",
                title="This channel is made for children (COPPA)",
            )
        )

    if has_long_upload_status:
        badges.append(
            Span(
                "⬆ Long video",
                cls="text-[10px] font-medium px-2 py-0.5 rounded-full bg-blue-50 dark:bg-blue-900/30 text-blue-700 dark:text-blue-300 border border-blue-200 dark:border-blue-700",
                title="Eligible to upload videos longer than 15 minutes",
            )
        )

    badge_row = Div(*badges, cls="flex flex-wrap gap-1.5") if badges else None

    return Div(
        # Section label — Tufte-style: flush left, text only, no borders
        P(
            "RECENT · last 10",
            cls="text-[10px] font-semibold text-muted-foreground uppercase tracking-widest mb-2",
        ),
        reach_row,
        badge_row,
        cls="px-3 py-2.5 rounded-lg bg-accent/50 border border-border/60",
    )


def _render_creator_card(creator: dict, is_favourited: bool = False, compare_a_id: str = "") -> Div:
    """
    Creator card - clean, data-driven design.

    Layout:
    [Thumbnail + Rank] | [Name + Badge]
    ────────────────────────────────────
    SUBSCRIBERS | VIEWS (large 2-col metrics)
    ────────────────────────────────────
    AVG/VID | VIDEOS | ENGAGEMENT | REVENUE (small 4-col metrics)
    ────────────────────────────────────
    RECENT · last 10  (reach microbar + cadence + brand safety)
    ────────────────────────────────────
    30-Day Trend bar
    ────────────────────────────────────
    Last synced · ❤ · Analyze → (footer)
    """

    # Extract all data
    channel_id = safe_get_value(creator, "channel_id", "N/A")
    channel_name = safe_get_value(creator, "channel_name", "Unknown")
    # Preserve existing channel_url if present, otherwise construct from channel_id
    channel_url = (
        safe_get_value(creator, "channel_url") or f"https://youtube.com/channel/{channel_id}"
    )
    # Default to None (not "C") so synced_partial creators don't inherit a false grade.
    rank = safe_get_value(creator, "_rank", "—")
    thumbnail_url = (
        safe_get_value(creator, "channel_thumbnail_url")
        or "https://via.placeholder.com/64x64?text=No+Image"
    )
    channel_age_days = safe_get_value(creator, "channel_age_days", 0)

    # Numeric fields
    current_subs = int(safe_get_value(creator, "current_subscribers", 0) or 0)
    current_views = int(safe_get_value(creator, "current_view_count", 0) or 0)
    current_videos = int(safe_get_value(creator, "current_video_count", 0) or 0)
    # Preserve None for delta fields (growth tracking initializing)
    subs_change_raw = safe_get_value(creator, "subscribers_change_30d", None)
    subs_change = int(subs_change_raw) if subs_change_raw is not None else None
    views_change_raw = safe_get_value(creator, "views_change_30d", None)
    views_change = int(views_change_raw) if views_change_raw is not None else None
    engagement_score = float(safe_get_value(creator, "engagement_score", 0) or 0)
    last_updated = safe_get_value(creator, "last_updated_at", "")
    last_synced_card = safe_get_value(creator, "last_synced_at", "")
    avg_views_per_video = calculate_avg_views_per_video(current_views, current_videos)
    growth_rate = calculate_growth_rate(subs_change, current_subs)
    views_per_sub = calculate_views_per_subscriber(current_views, current_subs)

    # === STATUS & STYLING ===
    sync_status = safe_get_value(creator, "sync_status", "pending")
    sync_badge_info = get_sync_status_badge(sync_status)
    # synced_partial: slate border (informative, not alarming).
    # Other non-synced states (pending/failed/invalid): amber border (action needed).
    if sync_status == "synced_partial":
        card_border = "border-l-4 border-slate-300 dark:border-slate-600"
    elif sync_status != "synced":
        card_border = "border-l-4 border-amber-400"
    else:
        card_border = ""

    growth_label, growth_style = get_growth_signal(growth_rate)

    # === INFO STRIP DATA ===
    custom_url = safe_get_value(creator, "custom_url", "")
    language = safe_get_value(creator, "default_language", "")
    country_code = safe_get_value(creator, "country_code", "")
    primary_category = safe_get_value(creator, "primary_category", "general") or "general"
    monthly_uploads = safe_get_value(creator, "monthly_uploads", 0)

    # Tier 1 recent performance fields
    avg_views_10_raw = safe_get_value(creator, "avg_views_10", None)
    avg_views_10 = int(avg_views_10_raw) if avg_views_10_raw is not None else None
    avg_days_raw = safe_get_value(creator, "avg_days_between_uploads", None)
    avg_days_between_uploads = float(avg_days_raw) if avg_days_raw is not None else None
    is_made_for_kids = bool(safe_get_value(creator, "is_made_for_kids", False))
    has_long_upload_status = bool(safe_get_value(creator, "has_long_upload_status", False))

    revenue_estimate = estimate_creator_ad_revenue(creator)
    keywords = safe_get_value(creator, "keywords", "")

    info_strip = _build_info_strip(
        language, country_code, channel_age_days, monthly_uploads, custom_url
    )

    # === COMPOSE CARD ===
    # Sync status banner — inline at the top of the body (not a MonsterUI header=
    # slot) so it doesn't inherit uk-card-header border/padding styling.
    sync_banner = (
        Div(
            "Channel unavailable on YouTube. Metrics are a historical snapshot.",
            cls="text-xs font-semibold text-center py-1 px-3 rounded-md bg-amber-100 text-amber-800 dark:bg-amber-900/30 dark:text-amber-300",
        )
        if safe_get_value(creator, "availability_status") == "unavailable"
        else (
            Div(
                f"{sync_badge_info[0]} {sync_badge_info[1]}",
                cls=f"text-xs font-semibold text-center py-1 px-3 rounded-md {sync_badge_info[2]}",
            )
            if sync_badge_info
            else None
        )
    )

    # All content goes into the Card body as positional args — including the
    # channel header block.  This matches the MonsterUI team-card pattern (ex_card3)
    # where DivLAligned(avatar, info) is the first body child, not a header= slot.
    # Using header= caused uk-card-header to apply its own border/padding, which
    # visually hid the body metric sections.
    card = Card(
        # ── Identity ──────────────────────────────────────────────────────────
        sync_banner,
        _build_card_header(
            thumbnail_url,
            channel_name,
            channel_url,
            custom_url,
            current_subs,
            current_videos,
            rank,
            channel_age_days,
        ),
        # ── Context ───────────────────────────────────────────────────────────
        # Topic categories rendered as clean emoji pills with Wikipedia links, plus
        _render_topic_categories(safe_get_value(creator, "topic_categories")),
        _render_bio(safe_get_value(creator, "channel_description")),
        # ── Metrics ───────────────────────────────────────────────────────────
        _build_primary_metrics(current_subs, subs_change, current_views, views_change),
        # Performance metrics grid: avg views/video, total videos, views/sub, est. revenue
        _build_performance_metrics(
            avg_views_per_video, current_videos, revenue_estimate, views_per_sub
        ),
        # Tier 1 — Recent Performance microcard (reach bar, cadence, brand safety)
        _build_recent_performance(
            avg_views_10=avg_views_10,
            current_subs=current_subs,
            avg_days_between_uploads=avg_days_between_uploads,
            is_made_for_kids=is_made_for_kids,
            has_long_upload_status=has_long_upload_status,
        ),
        # Growth trend (pass subs_change to determine if tracking is initializing)
        _build_growth_trend(growth_rate, growth_label, growth_style, subs_change),
        # Keywords if available, rendered as a single line of small italic text (not a full tag cloud)
        (
            P(
                keywords,
                cls="text-xs text-muted-foreground italic line-clamp-1 text-center",
            )
            if keywords
            else None
        ),
        # Info strp at bottom of the card body, showing language, country, channel age, and activity badges as emojis with tooltips
        info_strip,
        # Source attribution — one place, not per-metric badges on computed fields
        Div(
            YtSourceBadge(),
            P(
                "Subscriber, view & video counts sourced directly from YouTube. "
                "All other metrics are ViralVibes estimates.",
                cls="text-[10px] text-muted-foreground leading-relaxed",
            ),
            cls="flex items-start gap-1.5",
        ),
        # ── Footer slot (only the action row — no body content here) ──────────
        footer=_build_card_footer(
            last_updated,
            channel_url,
            creator_id=safe_get_value(creator, "id", ""),
            is_favourited=is_favourited,
            last_synced=last_synced_card,
        ),
        body_cls="space-y-3",
        cls=(
            CardT.hover,
            f"min-w-0 overflow-hidden w-full cursor-pointer {card_border}",
        ),
    )

    # Single outer <a> — the only link wrapping the card.
    # No <a> tags exist inside the card body; the YouTube button uses onclick.
    creator_uuid = safe_get_value(creator, "id", "")
    if not creator_uuid:
        return Div(
            card,
            Div(_earnings_methodology_link(), cls="flex justify-end px-2 py-1"),
            cls="min-w-0",
        )
    _compare_qs = (
        f"&a={quote(compare_a_id, safe='')}"
        if compare_a_id and compare_a_id != creator_uuid
        else ""
    )
    return Div(
        A(
            card,
            href=f"{creator_profile_url(creator)}?name={quote(channel_name)}{_compare_qs}",
            cls="block no-underline group min-w-0 w-full",
        ),
        Div(_earnings_methodology_link(), cls="flex justify-end px-2 py-1"),
        cls="min-w-0",
    )


def _render_pagination(
    page: int,
    total_pages: int,
    search: str,
    sort: str,
    grade_filter: str,
    language_filter: str,
    activity_filter: str,
    age_filter: str,
    country_filter: str,
    category_filter: str,
    per_page: int,
    total_count: int,
) -> Div:
    """
    Render pagination controls with smart page button display.

    Pattern inspired by FastHTML best practices:
    - Shows first, last, and current pages
    - Uses ellipsis (...) for skipped ranges
    - Highlights current page
    - Preserves all filter state in URLs
    """
    if total_pages <= 1:
        return Div()  # No pagination needed

    def page_link(page_num: int, label: str = None, is_current: bool = False):
        """Generate a page link button."""
        if label is None:
            label = str(page_num)

        url = _build_filter_url(
            sort=sort,
            search=search,
            grade=grade_filter,
            language=language_filter,
            activity=activity_filter,
            age=age_filter,
            country=country_filter,
            category=category_filter,
            page=page_num,
            per_page=per_page,
        )

        if is_current:
            return Span(
                label,
                cls="px-3 py-2 bg-purple-600 text-white font-semibold rounded-lg cursor-default",
            )
        else:
            return A(
                label,
                href=url,
                cls="px-3 py-2 bg-background border border-border text-foreground font-medium rounded-lg hover:bg-accent transition-colors no-underline",
            )

    def ellipsis():
        """Render ellipsis for skipped pages."""
        return Span("...", cls="px-2 text-muted-foreground")

    # Smart page button display logic (like the FastHTML example)
    buttons = []

    if total_pages <= 7:
        # Show all pages if 7 or fewer
        buttons = [page_link(p, is_current=(p == page)) for p in range(1, total_pages + 1)]
    elif page <= 3:
        # Near start: [1] [2] [3] [4] ... [last]
        buttons = [page_link(p, is_current=(p == page)) for p in range(1, 5)]
        buttons.append(ellipsis())
        buttons.append(page_link(total_pages))
    elif page >= total_pages - 2:
        # Near end: [1] ... [last-3] [last-2] [last-1] [last]
        buttons.append(page_link(1))
        buttons.append(ellipsis())
        buttons.extend(
            [page_link(p, is_current=(p == page)) for p in range(total_pages - 3, total_pages + 1)]
        )
    else:
        # Middle: [1] ... [current-1] [current] [current+1] ... [last]
        buttons.append(page_link(1))
        buttons.append(ellipsis())
        buttons.extend([page_link(p, is_current=(p == page)) for p in range(page - 1, page + 2)])
        buttons.append(ellipsis())
        buttons.append(page_link(total_pages))

    # Previous/Next buttons
    prev_button = (
        A(
            "← Previous",
            href=_build_filter_url(
                sort=sort,
                search=search,
                grade=grade_filter,
                language=language_filter,
                activity=activity_filter,
                age=age_filter,
                country=country_filter,
                category=category_filter,
                page=page - 1,
                per_page=per_page,
            ),
            cls="px-4 py-2 bg-background border border-border text-foreground font-medium rounded-lg hover:bg-accent transition-colors no-underline",
        )
        if page > 1
        else Span(
            "← Previous",
            cls="px-4 py-2 bg-accent text-muted-foreground font-medium rounded-lg cursor-not-allowed",
        )
    )

    next_button = (
        A(
            "Next →",
            href=_build_filter_url(
                sort=sort,
                search=search,
                grade=grade_filter,
                language=language_filter,
                activity=activity_filter,
                age=age_filter,
                country=country_filter,
                category=category_filter,
                page=page + 1,
                per_page=per_page,
            ),
            cls="px-4 py-2 bg-background border border-border text-foreground font-medium rounded-lg hover:bg-accent transition-colors no-underline",
        )
        if page < total_pages
        else Span(
            "Next →",
            cls="px-4 py-2 bg-accent text-muted-foreground font-medium rounded-lg cursor-not-allowed",
        )
    )

    # Results info
    start_result = (page - 1) * per_page + 1
    end_result = min(page * per_page, total_count)

    # When any filter is active the total came from PostgREST count=estimated
    # (see db.get_creators docstring) so it's approximate; prefix with '~' so
    # users don't treat it as an exact figure.
    _count_is_approx = (
        bool(search)
        or grade_filter != "all"
        or language_filter != "all"
        or activity_filter != "all"
        or age_filter != "all"
        or country_filter != "all"
        or category_filter != "all"
    )
    _total_prefix = "~" if _count_is_approx else ""

    return Div(
        # Results summary
        Div(
            P(
                f"Showing {start_result:,}\u2013{end_result:,} of {_total_prefix}{total_count:,} creators",
                cls=_CLS_MUTED_SM,
            ),
            cls="text-center mb-4",
        ),
        # Pagination controls
        Div(
            prev_button,
            Div(*buttons, cls="flex gap-1"),
            next_button,
            cls="flex items-center justify-center gap-4 flex-wrap",
        ),
        cls="py-8",
    )


def _render_handle_not_found_banner(search: str, is_authenticated: bool) -> Div:
    """
    Compact banner shown above the results grid when a @handle search
    returned no exact DB match — even if related creators are shown below.
    Reuses the same HTMX endpoint as the empty-state Flow 1.
    """
    action = AddCreatorForm(
        is_authenticated,
        prefill=search,
        return_url=f"/creators?search={quote_plus(search)}" if search else "/creators",
        size="sm",
        align="start",
    )

    return Div(
        Div(
            Div(
                UkIcon("info", cls="size-4 text-blue-500 shrink-0 mt-0.5"),
                P(
                    "We don’t have ",
                    Span(
                        search if search.startswith("@") else f"@{search}",
                        cls="font-semibold",
                    ),
                    " exactly. Closest matches below — or add it to the database.",
                    cls="text-sm text-foreground",
                ),
                cls="flex items-start gap-2 flex-1",
            ),
            action,
            cls="flex items-start justify-between gap-4 flex-wrap",
        ),
        cls="mb-4 px-4 py-3 rounded-xl border border-blue-200 bg-blue-50 "
        "dark:bg-blue-950/30 dark:border-blue-800",
    )


def _render_exact_handle_miss_banner(search: str) -> Div:
    """Explain that a bare handle-like query missed exactly but found text matches."""
    return Div(
        UkIcon("info", cls="size-4 text-blue-500 shrink-0 mt-0.5"),
        P(
            "No exact creator handle matched ",
            Span(search.strip(), cls="font-semibold"),
            ". Showing matches from creator names, profile text, categories, and keywords.",
            cls="text-sm text-foreground",
        ),
        cls="flex items-start gap-2 mb-4 px-4 py-3 rounded-xl border border-blue-200 "
        "bg-blue-50 dark:bg-blue-950/30 dark:border-blue-800",
        role="status",
    )


def _render_search_recovery(search: str, is_authenticated: bool = True) -> Div:
    """Render a compact recovery disclosure for name searches with no exact ID."""
    query = search.strip() or "creator"
    youtube_search_url = "https://www.youtube.com/results?search_query=" + quote_plus(query)
    action = AddCreatorForm(
        is_authenticated,
        prefill="",
        input_value=query,
        return_url=f"/creators?search={quote_plus(query)}",
        button_label="Request channel",
        size="sm",
        align="start",
    )
    return Div(
        Details(
            Summary(
                "Can't find the right channel? Request it",
                cls="cursor-pointer text-sm font-medium text-foreground",
            ),
            P(
                "You can paste a YouTube channel link, @handle, or channel ID.",
                cls="text-sm text-muted-foreground mt-2",
            ),
            action,
            P(
                A(
                    "Search YouTube directly",
                    href=youtube_search_url,
                    target="_blank",
                    rel="noopener noreferrer",
                    cls="text-sm text-primary hover:underline",
                ),
                cls="mt-2",
            ),
        ),
        cls="mt-4",
    )


def _render_empty_state(
    search: str,
    grade_filter: str,
    has_active_filters: bool,
    is_authenticated: bool = False,
    degraded: bool = False,
    handle_add_state: str = "",
    exact_handle_not_found: bool = False,
    exact_identifier_not_found: bool = False,
    identifier_not_found: bool = False,
    database_size_estimate: int = 0,
) -> Div:
    """Empty state when no creators found.

    Four progressive-disclosure flows:
    0. Query timed out / connection pool exhausted (degraded=True)
       → distinct message telling the user to loosen filters, not that no
         creators match
    1. @handle typed OR bare handle-like term (e.g. "mrbeast") with no match
       → one-click pre-filled "Add to ViralVibes" CTA
    2. Name search / filters, no results → inline handle submit form
    3. Truly empty DB → encourage playlist analysis
    """

    exact_handle_not_found = exact_identifier_not_found or exact_handle_not_found

    # ── shared "back to all" link ────────────────────────────────────────────
    back_link = A(
        "← Browse all creators",
        href="/creators",
        cls="text-sm text-muted-foreground hover:underline",
    )

    # ────────────────────────────────────────────────────────────────────────
    # FLOW 0 — degraded (statement timeout or connection-pool exhaustion)
    # Never claim "no creators match" when we didn't actually complete the
    # query — it misleads users into rewriting filters that would have worked.
    # ────────────────────────────────────────────────────────────────────────
    if degraded:
        if search and exact_handle_not_found:
            searched_scope = (
                f"about {format_number(database_size_estimate)} creator records"
                if database_size_estimate
                else "the creator catalog"
            )
            timeout_heading = "Broader creator search is taking longer than expected"
            timeout_message = (
                f"No exact creator handle matched {search.strip()}. The broader search "
                f"across {searched_scope} couldn't finish in time. "
                "Try a more specific keyword or phrase, then search again."
            )
        elif search:
            searched_scope = (
                f"about {format_number(database_size_estimate)} creator records"
                if database_size_estimate
                else "the creator catalog"
            )
            timeout_heading = "Creator search is taking longer than expected"
            timeout_message = (
                f"We couldn't finish searching {searched_scope} in time. "
                "Try a more specific keyword or phrase, then search again."
            )
        else:
            timeout_heading = "This filter combination is taking too long"
            timeout_message = (
                "We couldn't finish the query in time. Try loosening one of "
                "the filters — country or category usually helps most — or "
                "try a broader sort like Subscribers or Views."
            )
        return Card(
            Div(
                Span("⏱️", cls="text-5xl block text-center mb-3"),
                H2(
                    timeout_heading,
                    cls="text-center text-xl font-bold mb-1",
                ),
                P(
                    timeout_message,
                    cls="text-center text-sm text-muted-foreground mb-5 max-w-md mx-auto",
                ),
                Div(
                    A(
                        "Clear filters",
                        href="/creators",
                        cls=(
                            "inline-flex items-center gap-2 px-4 py-2 rounded-lg "
                            "bg-red-500 hover:bg-red-600 text-white text-sm font-semibold "
                            "transition-colors no-underline"
                        ),
                    ),
                    cls="flex justify-center",
                ),
                Div(back_link, cls="flex justify-center mt-4"),
                cls="p-10 space-y-0",
            ),
            cls="bg-amber-50 dark:bg-amber-950/20 border border-amber-200 dark:border-amber-900 max-w-md mx-auto",
        )

    channel_id_match = re.fullmatch(r"^UC[A-Za-z0-9_-]{22}$", search.strip())
    if channel_id_match and (identifier_not_found or exact_identifier_not_found):
        channel_id = search.strip()
        add_form = AddCreatorForm(
            is_authenticated,
            prefill=channel_id,
            return_url=f"/creators?search={quote_plus(search)}",
            button_label=f"Add {channel_id} to ViralVibes",
            size="md",
            align="center",
        )
        return Card(
            Div(
                Span("👀", cls="text-5xl block text-center mb-3"),
                H2(
                    f"{channel_id} isn't in our database yet",
                    cls="text-center text-xl font-bold mb-1",
                ),
                P(
                    "We'll sync this channel automatically once it is added.",
                    cls="text-center text-sm text-muted-foreground mb-5",
                ),
                Div(add_form, cls="flex justify-center"),
                Div(back_link, cls="flex justify-center mt-5"),
                cls="p-10 space-y-0",
            ),
            cls="bg-background border border-border max-w-sm mx-auto",
        )

    # ────────────────────────────────────────────────────────────────────────
    # FLOW 1 — handle-intent search, no match in DB
    # Triggers on "@mrbeast" AND bare "mrbeast" (same user intent, different
    # typing habit).  prefill always includes @ so the submit form is correct.
    # ────────────────────────────────────────────────────────────────────────
    # Strip once so "  @mrbeast" and "  mrbeast" both hit the handle path.
    _s = search.strip()
    if exact_identifier_not_found and _s and not _s.startswith("@"):
        return Card(
            Div(
                Span("👀", cls="text-5xl block text-center mb-3"),
                H2(
                    f'No creators match "{_s}"',
                    cls="text-center text-xl font-bold mb-1",
                ),
                P(
                    "No exact creator handle matched either. If you know the channel, "
                    "you can request it below.",
                    cls="text-center text-sm text-muted-foreground mb-5",
                ),
                _render_search_recovery(search, is_authenticated),
                Div(back_link, cls="flex justify-center mt-5"),
                cls="p-10 space-y-0",
            ),
            cls="bg-background border border-border max-w-md mx-auto",
        )

    if exact_handle_not_found and _s and not _s.startswith("@"):
        return Card(
            Div(
                Span("🔍", cls="text-5xl block text-center mb-3"),
                H2(
                    f'No creators match "{_s}"',
                    cls="text-center text-xl font-bold mb-1",
                ),
                P(
                    "No exact creator handle matched either. If you meant a specific "
                    "creator, search using their @handle.",
                    cls="text-center text-sm text-muted-foreground mb-5",
                ),
                Div(back_link, cls="flex justify-center mt-5"),
                cls="p-10 space-y-0",
            ),
            cls="bg-background border border-border max-w-md mx-auto",
        )
    _is_handle_intent = _s and (_s.startswith("@") or bool(_HANDLE_LIKE_RE.match(_s)))
    if _is_handle_intent:
        prefill = f"@{_s.lstrip('@').lower()}"
        add_form = AddCreatorForm(
            is_authenticated,
            prefill=prefill,
            return_url=f"/creators?search={quote_plus(search)}",
            button_label=f"Add {prefill} to ViralVibes",
            size="md",
            align="center",
        )
        if handle_add_state == "pending":
            add_cta = render_add_creator_status_result(
                status="processing",
                input_query=prefill,
                poll_on_load=is_authenticated,
                poll=is_authenticated,
            )
        elif handle_add_state == "failed":
            add_cta = Div(
                render_add_creator_status_result(status="failed"),
                add_form,
                cls="w-full space-y-3",
            )
        else:
            add_cta = add_form

        return Card(
            Div(
                Span("👀", cls="text-5xl block text-center mb-3"),
                H2(
                    f"{prefill} isn't in our database yet",
                    cls="text-center text-xl font-bold mb-1",
                ),
                P(
                    "We'll sync their stats automatically once added.",
                    cls="text-center text-sm text-muted-foreground mb-5",
                ),
                Div(add_cta, cls="flex justify-center"),
                Div(back_link, cls="flex justify-center mt-5"),
                cls="p-10 space-y-0",
            ),
            cls="bg-background border border-border max-w-sm mx-auto",
        )

    # ────────────────────────────────────────────────────────────────────────
    # FLOW 2 — name/filter search, no results
    # Surface the submit form inline — no need to scroll anywhere
    # ────────────────────────────────────────────────────────────────────────
    if has_active_filters:
        label = f'No creators match "{search}"' if search else "No creators match these filters"
        submit_area = (
            _render_search_recovery(search, is_authenticated)
            if search
            else AddCreatorForm(
                is_authenticated,
                prefill="",
                return_url="/creators",
                size="sm",
            )
        )

        return Card(
            Div(
                Span("🔍", cls="text-5xl block text-center mb-3"),
                H2(label, cls="text-center text-xl font-bold mb-1"),
                P(
                    (
                        "If you know the channel, request it below."
                        if search
                        else "Know their @handle? Submit it and they'll be added automatically."
                    ),
                    cls="text-center text-sm text-muted-foreground mb-5",
                ),
                submit_area,
                Div(
                    A(
                        "Clear filters",
                        href="/creators",
                        cls="text-sm text-muted-foreground hover:underline",
                    ),
                    cls="flex justify-center mt-4",
                ),
                cls="p-10 space-y-3",
            ),
            cls="bg-accent max-w-md mx-auto",
        )

    # ────────────────────────────────────────────────────────────────────────
    # FLOW 3 — truly empty DB
    # ────────────────────────────────────────────────────────────────────────
    return Card(
        Div(
            Span("🚀", cls="text-6xl block text-center mb-4"),
            H2(
                "No creators discovered yet",
                cls="text-center text-2xl font-bold mb-2",
            ),
            P(
                "Analyze YouTube playlists to automatically discover and track creators.",
                cls="text-center text-muted-foreground mb-2",
            ),
            Div(
                A(
                    Button("📊 Analyze Your First Playlist", cls=ButtonT.primary),
                    href="/#analyze-section",
                ),
                cls="flex justify-center",
            ),
            cls="space-y-4 p-12",
        ),
        cls="bg-background max-w-md mx-auto border border-border",
    )


# ============================================================================
# HELPER FUNCTIONS
# ============================================================================


def _count_by_grade(creators: list[dict]) -> dict:
    """Count creators by quality grade for filter pills."""
    counts = {"all": len(creators), "A+": 0, "A": 0, "B+": 0, "B": 0, "C": 0}
    for creator in creators:
        grade = safe_get_value(creator, "quality_grade", "C")
        if grade in counts:
            counts[grade] += 1
    return counts


# NOTE: Helper functions moved to utils/creator_metrics.py for better organization
# - get_language_emoji, get_language_name, get_activity_badge
# - estimate_creator_ad_revenue (versioned ad-only revenue model)


# ============================================================================
# CREATOR PROFILE PAGE
# ============================================================================


def _match_reason(peer: dict, seed: dict) -> str | None:
    """Short 'why this match' label comparing a peer to the seed creator.

    Returns at most two signals joined by ' · ', or None when insufficient
    data is available.  Designed to fit in a narrow w-28 tile at text-[9px].
    """
    reasons: list[str] = []

    peer_cat = (peer.get("primary_category") or "").strip()
    seed_cat = (seed.get("primary_category") or "").strip()
    if peer_cat and seed_cat:
        if peer_cat.lower() == seed_cat.lower():
            reasons.append("Same category")
        else:
            reasons.append("Related niche")

    try:
        peer_subs = int(peer.get("current_subscribers") or 0)
        seed_subs = int(seed.get("current_subscribers") or 0)
        if peer_subs and seed_subs:
            ratio = peer_subs / seed_subs
            if 0.5 <= ratio <= 2.0:
                reasons.append("Similar size")
            elif ratio > 2.0:
                reasons.append("Larger audience")
            # Smaller audience — not surfaced (not a positive signal for brands)
    except (TypeError, ValueError):
        pass  # Non-numeric DB value — omit size signal rather than crashing the rail

    return " · ".join(reasons) if reasons else None


def _render_similar_creators(
    creators: list[dict],
    category: str,
    country_code: str,
    current_creator_id: str = "",
    title: str = "You may also like",
    *,
    is_benchmark: bool = False,
    seed_creator: dict | None = None,
) -> Div | None:
    """
    Horizontal Apple-Music-style scroll rail of similar creators.

    ``is_benchmark=True`` → Rail 1 "Category Leaders": title becomes
    "Top {category} Creators" and each tile gets an amber "Benchmark" chip.
    Used for the category-sorted top-list (``similar_creators`` on the
    profile page).

    ``seed_creator=<dict>`` → Rail 2 "Similar Creators": a subtext line is
    added below the heading and each tile shows a computed match-reason chip
    ("Same category · Similar size" etc.).  Used for the embedding-based
    peers rail (``embedding_peers`` on the profile page).

    Returns None when the list is empty so callers can safely omit it.
    """
    if not creators:
        return None

    # Resolve heading — benchmark rail overrides the title parameter.
    if is_benchmark:
        rail_title = f"Top {category} Creators" if category else "Category Leaders"
    else:
        rail_title = title

    def _tile(c: dict):
        cid = c.get("id", "")
        name = c.get("channel_name") or "Creator"
        thumb = c.get("channel_thumbnail_url") or ""
        subs = int(c.get("current_subscribers") or 0)

        avatar = (
            Img(
                src=thumb,
                alt=name,
                cls="w-full aspect-square object-cover rounded-xl",
                loading="lazy",
            )
            if thumb
            else Div(
                Span(name[:1].upper(), cls="text-xl font-bold text-muted-foreground"),
                cls="w-full aspect-square rounded-xl bg-accent flex items-center justify-center",
            )
        )

        # Rail 2 only: derive a short match-reason label from the seed creator.
        _reason = _match_reason(c, seed_creator) if seed_creator else None

        return Div(
            A(
                Div(
                    avatar,
                    Div(
                        P(
                            name,
                            cls="text-xs font-semibold text-foreground leading-tight line-clamp-2 mt-2",
                        ),
                        Div(
                            Span(
                                format_number(subs),
                                cls=_CLS_MUTED_XS,
                            ),
                            cls="flex items-center gap-1.5 mt-0.5",
                        ),
                        (
                            P(
                                "Unavailable on YouTube; historical data",
                                cls="text-[10px] text-amber-700 dark:text-amber-300 mt-1",
                            )
                            if c.get("availability_status") == "unavailable"
                            else None
                        ),
                    ),
                    cls="flex flex-col",
                ),
                href=creator_profile_url(c),
                cls="no-underline",
            ),
            # ⇄ Compare link below the tile
            *(
                [
                    A(
                        UkIcon("git-compare", cls="w-3 h-3 mr-0.5"),
                        "Compare",
                        href=f"/compare?a={current_creator_id}&b={cid}",
                        cls="text-[10px] text-muted-foreground hover:text-primary no-underline flex items-center justify-center mt-1 transition-colors",
                    )
                ]
                if current_creator_id
                else []
            ),
            # Rail 1: amber "Benchmark" label signals this is a reference point.
            *(
                [
                    Span(
                        "Benchmark",
                        cls=(
                            "text-[9px] font-semibold text-center block mt-1 "
                            "text-amber-600 dark:text-amber-400"
                        ),
                    )
                ]
                if is_benchmark
                else []
            ),
            # Rail 2: short match-reason chip ("Same category · Similar size").
            *(
                [
                    Span(
                        _reason,
                        cls=(
                            "text-[9px] text-center text-muted-foreground "
                            "mt-0.5 px-1.5 py-px rounded-full bg-accent "
                            "truncate max-w-full"
                        ),
                    )
                ]
                if _reason
                else []
            ),
            cls="flex-shrink-0 w-28 sm:w-32 snap-start flex flex-col",
        )

    tiles = [_tile(c) for c in creators]

    # Determine the "See all" link — prefer category, fall back to country
    if category:
        see_all_href = _category_list_href(category)
        see_all_label = f"{get_topic_category_emoji(category)} {category}"
    elif country_code:
        see_all_href = f"/lists/country/{country_code.lower()}"
        see_all_label = f"{get_country_flag(country_code)} {country_code.upper()}"
    else:
        see_all_href = "/creators"
        see_all_label = "All creators"

    # Include rail mode so benchmark and similar rails on the same profile
    # page get distinct DOM ids (duplicate ids are invalid HTML).
    rail_mode = "benchmark" if is_benchmark else "similar"
    rail_id = f"{rail_mode}-rail-{current_creator_id or 'x'}"

    # Rail 2 subtext appears below the heading when a seed creator is provided.
    subtext = (
        P(
            "Matched by category, audience size and engagement",
            cls="text-xs text-muted-foreground mb-3",
        )
        if seed_creator
        else None
    )

    return Card(
        Div(
            H2(rail_title, cls=_CLS_HEADING),
            A(
                see_all_label + " →",
                href=see_all_href,
                cls="text-xs font-medium text-primary hover:underline no-underline shrink-0",
            ),
            cls=f"flex items-center justify-between {'mb-1' if subtext else 'mb-3'}",
        ),
        subtext,
        Div(
            *tiles,
            id=rail_id,
            cls=(
                "flex gap-3 overflow-x-auto pb-2"
                " snap-x snap-mandatory"
                " scrollbar-thin scrollbar-thumb-border scrollbar-track-transparent"
                " -mx-1 px-1"
            ),
        ),
        body_cls="p-5",
        cls="mb-6",
    )


def render_creator_profile_page(
    creator: dict,
    back_url: str = "/creators",
    context_ranks: dict | None = None,
    category_stats: dict | None = None,
    is_favourited: bool = False,
    similar_creators: list[dict] | None = None,
    peer_engagement_p75: float = 0.0,
    niche_leaderboard: list[dict] | None = None,
    recent_upload: dict | None = None,
    embedding_peers: list[dict] | None = None,
    embedding_peer_total: int = 0,
    is_authenticated: bool = False,
    compare_a_id: str = "",
) -> Div:
    """
    Full-page creator profile — award-showcase design.

    Args:
        creator:         Creator dict from get_creator_stats().
        back_url:        Href for the ← Back button.
        context_ranks:   Optional {country_rank, language_rank, category_rank}
                         ints from _get_context_ranks() in routes/creators.py.
        category_stats:  Optional pre-aggregated box plot stats from
                         get_cached_category_box_stats() — passed through to
                         render_category_box_plots(). None = show placeholder.
        is_favourited:   Whether the current user has already favourited this
                         creator.  Drives the initial heart-button state.
                         Pass False (default) for unauthenticated visitors.

    Layout:
      1. Cinematic banner + overlapping avatar + identity strip
      2. 4-up stat cards with 30d deltas
      3. Two-column body:
           Left  — About + Channel Info + Social Links + Featured Channels
           Right — Performance + trend bar + Topics (with rank chips) +
                   Rankings card + Category breakdown
      4. Similar creators horizontal scroll rail
      5. Sync / freshness footer
    """
    context_ranks = context_ranks or {}
    # ── identity ──────────────────────────────────────────────────────────────
    creator_id = safe_get_value(creator, "id", "")
    channel_id = safe_get_value(creator, "channel_id", "")
    channel_name = safe_get_value(creator, "channel_name", "Unknown Creator")
    custom_url = safe_get_value(creator, "custom_url", "")
    channel_url = (
        safe_get_value(creator, "channel_url") or f"https://www.youtube.com/channel/{channel_id}"
    )
    thumbnail_url = safe_get_value(creator, "channel_thumbnail_url") or "/static/favicon.jpeg"
    banner_url = safe_get_value(creator, "banner_image_url", "")
    bio = (
        safe_get_value(creator, "channel_description")
        or safe_get_value(creator, "description", "")
        or safe_get_value(creator, "bio", "")
    )
    keywords = safe_get_value(creator, "keywords", "")
    country_code = safe_get_value(creator, "country_code", "")
    language = safe_get_value(creator, "default_language", "")
    official = safe_get_value(creator, "official", False)
    hidden_subs = safe_get_value(creator, "hidden_subscriber_count", False)
    primary_category = safe_get_value(creator, "primary_category", "")
    published_at = safe_get_value(creator, "published_at", "")
    channel_age_days = safe_get_value(creator, "channel_age_days", 0) or 0
    monthly_uploads = safe_get_value(creator, "monthly_uploads", 0) or 0
    topic_categories_raw = safe_get_value(creator, "topic_categories")
    category_distribution = safe_get_value(creator, "category_distribution")
    transcript_keywords = safe_get_value(creator, "transcript_keywords")
    featured_channels_raw = safe_get_value(creator, "featured_channels_urls", "")
    last_synced = safe_get_value(creator, "last_synced_at", "")
    sync_status = safe_get_value(creator, "sync_status", "pending")

    # ── numeric stats ─────────────────────────────────────────────────────────
    current_subs = int(safe_get_value(creator, "current_subscribers", 0) or 0)
    current_views = int(safe_get_value(creator, "current_view_count", 0) or 0)
    current_videos = int(safe_get_value(creator, "current_video_count", 0) or 0)
    # Treat 0 as None — the DB DEFAULT is 0 and the worker writes NULL when the
    # baseline hasn't matured yet (< 7 days).  A "+0 30d" badge is misleading
    # noise: if change is genuinely 0 the stat cards already show that.
    subs_change_raw = safe_get_value(creator, "subscribers_change_30d", None)
    subs_change = (int(subs_change_raw) or None) if subs_change_raw is not None else None
    views_change_raw = safe_get_value(creator, "views_change_30d", None)
    views_change = (int(views_change_raw) or None) if views_change_raw is not None else None
    videos_change_raw = safe_get_value(creator, "videos_change_30d", None)
    videos_change = (int(videos_change_raw) or None) if videos_change_raw is not None else None
    engagement_score = float(safe_get_value(creator, "engagement_score", 0) or 0)

    # ── per-video stats (last 10 uploads — better signal than lifetime avg) ───
    # Populated by worker._fetch_recent_performance_stats on every sync.
    # Treat 0 as None — the schema has no DEFAULT so 0 means "not yet computed",
    # not "genuinely zero views/likes".  Using 0 would replace a valid lifetime
    # average with a trust-destroying zero on the profile.
    avg_views_10_raw = safe_get_value(creator, "avg_views_10")
    avg_views_10 = int(avg_views_10_raw) if avg_views_10_raw else None
    avg_likes_10_raw = safe_get_value(creator, "avg_likes_10")
    avg_likes_10 = int(avg_likes_10_raw) if avg_likes_10_raw else None
    avg_comments_10_raw = safe_get_value(creator, "avg_comments_10")
    avg_comments_10 = int(avg_comments_10_raw) if avg_comments_10_raw else None
    avg_days_raw = safe_get_value(creator, "avg_days_between_uploads")
    avg_days_between_uploads = float(avg_days_raw) if avg_days_raw else None
    recent_views_median_raw = safe_get_value(creator, "recent_views_median")
    recent_views_median = int(recent_views_median_raw) if recent_views_median_raw else None
    recent_video_sample_raw = safe_get_value(creator, "recent_video_sample_size")
    recent_video_sample_size = int(recent_video_sample_raw) if recent_video_sample_raw else 0
    outlier_scored_raw = safe_get_value(creator, "outlier_scored_video_count")
    outlier_scored_video_count = int(outlier_scored_raw) if outlier_scored_raw else 0
    outlier_method_version = safe_get_value(creator, "outlier_method_version", "")
    outlier_count_raw = safe_get_value(creator, "outlier_count")
    outlier_count = int(outlier_count_raw) if outlier_count_raw else 0
    outlier_videos = safe_get_value(creator, "outlier_videos") or []
    if isinstance(outlier_videos, str):
        try:
            outlier_videos = json.loads(outlier_videos)
        except Exception:
            outlier_videos = []
    if not isinstance(outlier_videos, list):
        outlier_videos = []
    if not outlier_count and outlier_videos:
        outlier_count = len(outlier_videos)

    # ── content flags (brand safety + format) ────────────────────────────────
    # Written by worker from channels.list status.madeForKids / longUploadsStatus
    is_made_for_kids = bool(safe_get_value(creator, "is_made_for_kids") or False)
    has_long_upload_status = bool(safe_get_value(creator, "has_long_upload_status") or False)

    # ── derived ───────────────────────────────────────────────────────────────
    growth_rate = calculate_growth_rate(subs_change, current_subs)
    growth_label, growth_style = get_growth_signal(growth_rate)
    # Prefer last-10-video average (recent performance) over lifetime average.
    # Fall back to lifetime calc when per-video data isn't populated yet.
    if avg_views_10 is not None:
        avg_views = avg_views_10
        avg_views_label = "Avg Views / Video (last 10)"
    else:
        avg_views = calculate_avg_views_per_video(current_views, current_videos)
        avg_views_label = "Avg Views / Video"
    views_per_sub = calculate_views_per_subscriber(current_views, current_subs)
    momentum_score = calculate_momentum_score(views_change, subs_change, current_subs)
    if momentum_score is not None:
        momentum_label, momentum_style = get_momentum_label(momentum_score)
    else:
        momentum_label, momentum_style = None, ""
    # Upload cadence as human-readable "every X days" string
    if avg_days_between_uploads and avg_days_between_uploads > 0:
        upload_cadence = f"every {format_float(avg_days_between_uploads, 1)} days"
    elif monthly_uploads and monthly_uploads > 0:
        upload_cadence = f"every {format_float(30.0 / monthly_uploads, 1)} days"
    else:
        upload_cadence = None
    revenue_estimate = estimate_creator_ad_revenue(creator)
    handle_display = f"@{custom_url.lstrip('@')}" if custom_url else ""
    country_flag = get_country_flag(country_code) if country_code else ""
    lang_emoji = get_language_emoji(language) if language else ""
    lang_name = get_language_name(language) if language else ""

    # ── parsed extras ─────────────────────────────────────────────────────────
    social_links = _extract_socials(bio or "", keywords or "")
    featured_ch_urls = _parse_featured_channels(featured_channels_raw or "")

    # ── context ranks (from route layer) ──────────────────────────────────────
    country_rank = context_ranks.get("country_rank")
    country_rank_as_of = context_ranks.get("country_rank_as_of")
    country_rank_snapshot_label = (
        f"Snapshot {format_date_relative(country_rank_as_of)}" if country_rank_as_of else None
    )
    language_rank = context_ranks.get("language_rank")
    category_rank = context_ranks.get("category_rank")

    # ── small helpers (private to this call) ─────────────────────────────────
    def _delta_badge(val: int | None, pct: float | None = None) -> Span | None:
        """Inline +/- badge for 30-day delta next to a stat value.

        When pct is provided (subscribers only) renders e.g. "+280K 30d  ↑6.7%".
        pct == 0 is treated as neutral (no arrow, grey) to avoid implying growth.
        """
        if val is None:
            return None
        colour = (
            "text-green-600 bg-green-50 dark:bg-green-900/30"
            if val > 0
            else (
                "text-red-600 bg-red-50 dark:bg-red-900/30"
                if val < 0
                else "text-muted-foreground bg-accent"
            )
        )
        text = f"{format_number(val, signed=True)} 30d"
        if pct is not None and pct != 0:
            arrow = "↑" if pct > 0 else "↓"
            text += f"  {arrow}{format_percentage(abs(pct) / 100)}"
        return Span(
            text,
            cls=f"text-xs font-semibold px-2 py-0.5 rounded-full {colour} ml-1.5",
        )

    def _info_row(icon: str, label: str, value: str):
        """One metadata row: UkIcon | label / value."""
        return Div(
            UkIcon(icon, cls="w-4 h-4 text-muted-foreground shrink-0 mt-0.5"),
            Div(
                Span(label, cls="text-xs text-muted-foreground block leading-none"),
                Span(value, cls="text-sm font-medium text-foreground leading-snug"),
            ),
            cls="flex items-start gap-2.5",
        )

    def _perf_row(label: str, value: str, value_cls: str = "text-foreground"):
        return Div(
            Span(label, cls=_CLS_MUTED_SM),
            Span(value, cls=f"text-sm font-semibold {value_cls}"),
            cls=_CLS_ROW_DIVIDED,
        )

    def _rank_chip(text: str, href: str, title: str):
        """Linked pill chip for rank badges in the identity strip."""
        return A(
            text,
            href=href,
            title=title,
            cls="text-xs font-semibold px-2 py-0.5 rounded-full bg-accent text-foreground hover:bg-accent/80 no-underline transition-colors",
        )

    def _safe_for_kids_badge():
        """Badge backed by the worker-collected YouTube status.madeForKids field."""
        return Span(
            UkIcon("shield-check", cls="w-3.5 h-3.5 mr-1 inline"),
            "Safe for Kids",
            title="YouTube marks this channel as Made for Kids. This signal comes from the worker sync.",
            cls=(
                "inline-flex items-center text-xs font-semibold "
                "bg-yellow-100 dark:bg-yellow-900/40 text-yellow-800 dark:text-yellow-300 "
                "px-2 py-0.5 rounded-full shrink-0"
            ),
        )

    def _stat_card(
        label,
        value,
        delta_val,
        number_cls,
        bg_cls,
        *,
        delta_pct=None,
        rank_line=None,
        label_badge=None,
    ):
        return Card(
            Div(
                (
                    Div(
                        P(
                            label,
                            cls="text-xs font-semibold text-muted-foreground uppercase tracking-widest",
                        ),
                        label_badge,
                        cls="flex items-center gap-1.5",
                    )
                    if label_badge
                    else P(
                        label,
                        cls="text-xs font-semibold text-muted-foreground uppercase tracking-widest",
                    )
                ),
                Div(
                    Span(value, cls=f"text-3xl font-bold {number_cls}"),
                    _delta_badge(delta_val, pct=delta_pct),
                    cls="flex items-baseline flex-wrap mt-1",
                ),
                rank_line,
            ),
            cls=f"{bg_cls} border-0",
            body_cls="p-4",
        )

    # ═══════════════════════════════════════════════════════════════════════════
    # SECTION 1 — Cinematic banner + overlapping avatar + identity strip
    # ═══════════════════════════════════════════════════════════════════════════
    # Banner layer
    banner_layer = (
        Div(
            # Dark gradient overlay — ensures text legibility on any banner image
            Div(
                cls="absolute inset-0 bg-gradient-to-t from-black/50 via-transparent to-transparent"
            ),
            style=(
                f"background-image:url('{_youtube_banner_rendition(banner_url)}');"
                "background-size:cover;background-position:center center;"
                "height:220px;"
            ),
            cls="relative w-full rounded-t-xl",
        )
        if banner_url
        else Div(
            cls="w-full rounded-t-xl bg-gradient-to-br from-blue-700 via-violet-700 to-pink-600",
            style="height:220px;",
        )
    )

    # Identity strip — sits below the banner, avatar overlaps upward
    identity_strip = Div(
        # ── Row 1: avatar (overlapping banner) + CTA buttons flush right ─────
        # Keeping avatar and buttons in the same row ensures buttons are always
        # reachable and never clip off-screen on narrow viewports.
        Div(
            Img(
                src=thumbnail_url,
                alt=channel_name,
                # Smaller avatar on mobile so the negative-margin lift stays proportional
                cls="w-20 h-20 sm:w-28 sm:h-28 rounded-2xl object-cover ring-4 ring-background shadow-xl -mt-10 sm:-mt-14",
            ),
            Div(
                YoutubeChannelButton(
                    channel_url,
                    variant="solid",
                    size="sm",
                    extra_cls="sm:px-4 sm:py-2 sm:text-sm",
                ),
                render_favourite_button(creator_id, is_favourited=is_favourited),
                A(
                    UkIcon("git-compare", cls="w-4 h-4 mr-1"),
                    "Compare",
                    href=(
                        f"/compare?a={compare_a_id}&b={creator_id}"
                        if compare_a_id and compare_a_id != creator_id
                        else f"/compare?a={creator_id}"
                    ),
                    id="compare-btn",
                    title="Compare this creator with another — click, then pick a second creator from the next screen",
                    cls="inline-flex items-center px-3 py-1.5 sm:px-4 sm:py-2 bg-accent hover:bg-accent/80 text-foreground text-xs sm:text-sm font-semibold rounded-lg no-underline transition-colors",
                ),
                A(
                    UkIcon("map", cls="w-4 h-4 mr-1"),
                    "Blueprint",
                    href=f"/creator/{creator_id}/blueprint?from={creator_profile_url(creator)}&name={quote_plus(channel_name)}",
                    title="Growth Blueprint — Studio-grounded actions ranked by confidence",
                    cls="inline-flex items-center px-3 py-1.5 sm:px-4 sm:py-2 bg-primary/10 hover:bg-primary/20 text-primary text-xs sm:text-sm font-semibold rounded-lg no-underline transition-colors",
                ),
                A(
                    UkIcon("arrow-left", cls="w-4 h-4 mr-1"),
                    "Back",
                    href=back_url,
                    cls="inline-flex items-center px-3 py-1.5 sm:px-4 sm:py-2 bg-accent hover:bg-accent/80 text-foreground text-xs sm:text-sm font-semibold rounded-lg no-underline transition-colors",
                ),
                cls="flex gap-2 ml-auto items-center flex-wrap justify-end",
            ),
            cls="flex items-end justify-between px-4 sm:px-5 pt-3",
        ),
        # ── Row 2: name + meta — full width so tags can wrap freely ──────────
        Div(
            # Name + badges
            Div(
                H1(
                    channel_name,
                    cls="text-xl sm:text-2xl lg:text-3xl font-bold text-foreground leading-tight",
                ),
                (
                    Span(
                        UkIcon("badge-check", cls="w-4 h-4 mr-1 inline"),
                        "Official",
                        cls="inline-flex items-center text-xs font-semibold bg-blue-100 dark:bg-blue-900/40 text-blue-700 dark:text-blue-300 px-2 py-0.5 rounded-full shrink-0",
                    )
                    if official
                    else None
                ),
                (_safe_for_kids_badge() if is_made_for_kids else None),
                cls="flex items-center gap-2 flex-wrap",
            ),
            # Rank chips — grade + subscriber rank badges, links to list pages
            *(
                [
                    Div(
                        (
                            _rank_chip(
                                f"#{country_rank} {country_flag} {country_code.upper()}",
                                href=f"/lists/country/{country_code.lower()}",
                                title=f"#{country_rank} by subscribers in {country_code.upper()}",
                            )
                            if country_rank is not None and country_code
                            else None
                        ),
                        (
                            Span(country_rank_snapshot_label, cls="text-xs text-muted-foreground")
                            if country_rank is not None and country_rank_snapshot_label
                            else None
                        ),
                        (
                            _rank_chip(
                                f"#{category_rank} {get_topic_category_emoji(primary_category)} {primary_category[:20]}",
                                href=_category_list_href(primary_category),
                                title=f"#{category_rank} by subscribers in {primary_category}",
                            )
                            if category_rank is not None and primary_category
                            else None
                        ),
                        cls="flex flex-wrap items-center gap-1.5 mt-1",
                    )
                ]
                if (country_rank is not None or category_rank is not None)
                else []
            ),
            # Handle + country + language + age tags
            # Previously these were width-starved inside a flex child with no
            # declared width, forcing each tag onto its own line. Now they sit
            # in a full-width block and wrap naturally.
            Div(
                (
                    Span(handle_display, cls="text-sm text-muted-foreground font-mono")
                    if handle_display
                    else None
                ),
                (
                    Span(
                        f"{country_flag} {country_code.upper()}",
                        cls=_CLS_MUTED_SM,
                        title=country_code.upper(),
                    )
                    if country_code
                    else None
                ),
                (Span(f"{lang_emoji} {lang_name}", cls=_CLS_MUTED_SM) if language else None),
                (
                    Span(
                        f"📅 {format_channel_age(channel_age_days)}",
                        cls="text-xs text-muted-foreground px-2 py-0.5 bg-accent rounded-full",
                    )
                    if channel_age_days
                    else None
                ),
                (
                    Span(
                        f"📹 {monthly_uploads:.1f}/mo",
                        cls="text-xs text-muted-foreground px-2 py-0.5 bg-accent rounded-full",
                    )
                    if monthly_uploads
                    else None
                ),
                cls="flex flex-wrap items-center gap-x-3 gap-y-1.5 mt-1.5",
            ),
            cls="px-4 sm:px-5 pb-4 sm:pb-5 pt-3",
        ),
        cls="bg-background",
    )

    banner_section = Div(
        banner_layer,
        identity_strip,
        cls="bg-background rounded-xl border border-border shadow-sm mb-6 overflow-hidden",
    )

    # ═══════════════════════════════════════════════════════════════════════════
    # SECTION 2 — 4-up stat cards (dark-mode safe)
    # ═══════════════════════════════════════════════════════════════════════════
    # Rank line for Subscribers card — prefer country, fall back to category
    _subs_rank_line = None
    if not hidden_subs:
        if country_rank is not None and country_code:
            _subs_rank_line = Div(
                Span(f"#{country_rank}", cls="text-xs font-bold text-blue-500 dark:text-blue-400"),
                Span(
                    f" in {country_flag} {country_code.upper()}",
                    cls=_CLS_MUTED_XS,
                ),
                (
                    Span(f" · {country_rank_snapshot_label}", cls=_CLS_MUTED_XS)
                    if country_rank_snapshot_label
                    else None
                ),
                cls="mt-2",
            )
        elif category_rank is not None and primary_category:
            _subs_rank_line = Div(
                Span(f"#{category_rank}", cls="text-xs font-bold text-blue-500 dark:text-blue-400"),
                Span(f" in {primary_category}", cls=_CLS_MUTED_XS),
                cls="mt-2",
            )

    stats_row = Grid(
        _stat_card(
            "Subscribers",
            format_number(current_subs) if not hidden_subs else "Hidden",
            subs_change,
            "text-blue-600 dark:text-blue-400",
            "bg-blue-50 dark:bg-blue-950/40",
            delta_pct=growth_rate if subs_change is not None else None,
            rank_line=_subs_rank_line,
        ),
        _stat_card(
            "Total Views",
            format_number(current_views),
            views_change,
            "text-violet-600 dark:text-violet-400",
            "bg-violet-50 dark:bg-violet-950/40",
        ),
        _stat_card(
            "Videos Published",
            format_number(current_videos),
            videos_change,
            "text-foreground",
            "bg-accent",
        ),
        _stat_card(
            "Est. Ad Revenue Range",
            (
                f"{_format_ad_revenue_range(revenue_estimate)}/mo"
                if revenue_estimate.low_usd is not None and revenue_estimate.high_usd is not None
                else _format_ad_revenue_range(revenue_estimate)
            ),
            None,
            "text-emerald-600 dark:text-emerald-400",
            "bg-emerald-50 dark:bg-emerald-950/40",
            label_badge=EstimatedBadge(),
        ),
        cols_sm=2,
        cols_lg=4,
        cls="mb-6",
    )

    # ═══════════════════════════════════════════════════════════════════════════
    # SECTION 3 — Two-column body
    # ═══════════════════════════════════════════════════════════════════════════

    # ── Left column: About + Channel Info ─────────────────────────────────────
    keyword_list = [k.strip() for k in keywords.split(",") if k.strip()] if keywords else []
    profile_summary = safe_get_value(creator, "profile_summary", "")
    profile_summary_metadata = safe_get_value(creator, "profile_summary_metadata", {})
    if isinstance(profile_summary_metadata, str):
        try:
            profile_summary_metadata = json.loads(profile_summary_metadata)
        except (TypeError, ValueError):
            profile_summary_metadata = {}
    if not isinstance(profile_summary_metadata, dict):
        profile_summary_metadata = {}
    summary_human_reviewed = (
        profile_summary_metadata.get("review_status") == "approved"
        and profile_summary_metadata.get("verification_status") == "human_reviewed"
        and bool(profile_summary_metadata.get("reviewed_at"))
    )
    keyword_pills = (
        Div(
            *[
                Span(
                    kw,
                    cls="text-xs px-2.5 py-1 bg-accent text-muted-foreground rounded-full",
                )
                for kw in keyword_list[:15]
            ],
            cls="flex flex-wrap gap-1.5 mt-3",
        )
        if keyword_list
        else None
    )

    about_card = Card(
        H2("About", cls="text-base font-bold text-foreground mb-3"),
        (
            Div(
                Div(
                    H3("Creator summary", cls="text-sm font-semibold text-foreground"),
                    Div(
                        Span(
                            "AI-generated",
                            cls="text-xs text-muted-foreground",
                        ),
                        EstimatedBadge(
                            detail=(
                                "AI-generated summary based on creator source fields; "
                                "not independently verified by YouTube."
                            )
                        ),
                        cls="flex items-center gap-1.5",
                    ),
                    cls="flex items-center justify-between gap-3 mb-2",
                ),
                P(
                    profile_summary,
                    cls="text-sm text-foreground leading-relaxed",
                ),
                P(
                    (
                        "Human-reviewed against creator source fields."
                        if summary_human_reviewed
                        else "Not independently verified."
                    ),
                    cls="mt-2 text-xs text-muted-foreground",
                ),
                cls="mb-5 border-l-2 border-primary/30 pl-4",
            )
            if profile_summary
            else None
        ),
        (
            H3("Channel description", cls="text-sm font-semibold text-foreground mb-2")
            if bio and profile_summary
            else None
        ),
        (
            P(
                bio,
                cls="text-sm text-muted-foreground leading-relaxed whitespace-pre-line",
            )
            if bio
            else (
                P("No description available.", cls="text-sm text-muted-foreground italic")
                if not profile_summary
                else None
            )
        ),
        keyword_pills,
        body_cls="p-5",
    )

    channel_info_items = [
        _info_row("link", "Handle", handle_display) if handle_display else None,
        _info_row("calendar", "Founded", published_at[:10] if published_at else "Unknown"),
        _info_row(
            "clock",
            "Channel Age",
            format_channel_age(channel_age_days) if channel_age_days else "Unknown",
        ),
        _info_row(
            "globe",
            "Country",
            f"{country_flag} {country_code.upper()}" if country_code else "Unknown",
        ),
        _info_row(
            "languages",
            "Language",
            f"{lang_emoji} {lang_name}" if language else "Unknown",
        ),
        _info_row("tag", "Category", primary_category) if primary_category else None,
        _info_row("video", "Total Videos", format_number(current_videos)),
        _info_row(
            "upload",
            "Upload Rate",
            (
                (
                    f"{format_float(monthly_uploads, 1)} videos/month"
                    + (f" ({upload_cadence})" if upload_cadence else "")
                )
                if monthly_uploads
                else "—"
            ),
        ),
        # Content format signals — useful for brand safety and deal type
        (
            _info_row("film", "Content Format", "Long-form uploads eligible")
            if has_long_upload_status
            else None
        ),
        (
            _info_row(
                "alert-triangle",
                "Audience",
                "Made for Kids — lower AdSense, no brand deals",
            )
            if is_made_for_kids
            else None
        ),
        (_info_row("eye-off", "Subscriber Count", "Hidden on YouTube") if hidden_subs else None),
    ]

    channel_info_card = Card(
        H2("Channel Info", cls="text-base font-bold text-foreground mb-4"),
        Div(*[i for i in channel_info_items if i], cls="space-y-3"),
        body_cls="p-5",
    )

    # ── Recent Upload card ─────────────────────────────────────────────────────
    # Use the parameter if explicitly provided, otherwise fall back to the
    # cached value stored in the creator row.
    _ru = recent_upload or safe_get_value(creator, "recent_upload")
    if isinstance(_ru, str):
        try:
            _ru = json.loads(_ru)
        except Exception:
            _ru = None
    recent_upload_card = None
    if isinstance(_ru, dict) and _ru.get("video_id"):
        ru_vid_id = _ru["video_id"]
        ru_title = _ru.get("title") or "Untitled"
        ru_thumb = _ru.get("thumbnail_url") or ""
        ru_views = int(_ru.get("view_count") or 0)
        ru_pub = _ru.get("published_at") or ""
        ru_dur_sec = int(_ru.get("duration_sec") or 0)
        ru_is_short = bool(_ru.get("is_short"))
        ru_url = f"https://www.youtube.com/watch?v={ru_vid_id}"
        ru_dur_str = f"{ru_dur_sec // 60}:{ru_dur_sec % 60:02d}" if ru_dur_sec > 0 else ""
        recent_upload_card = Card(
            Div(
                UkIcon("play-circle", cls="w-4 h-4 text-red-500 mr-2"),
                H2("Latest Upload", cls=_CLS_HEADING),
                *(
                    [
                        Span(
                            "#Shorts",
                            cls="text-xs font-semibold text-purple-600 dark:text-purple-400 ml-auto",
                        )
                    ]
                    if ru_is_short
                    else []
                ),
                cls="flex items-center mb-3",
            ),
            A(
                Div(
                    *(
                        [
                            Img(
                                src=ru_thumb,
                                alt=ru_title,
                                cls="w-full rounded-lg object-cover aspect-video",
                                loading="lazy",
                            )
                        ]
                        if ru_thumb
                        else []
                    ),
                    cls="relative",
                ),
                P(
                    ru_title,
                    cls="text-sm font-semibold text-foreground mt-2 line-clamp-2 hover:underline",
                ),
                href=ru_url,
                target="_blank",
                rel="noopener noreferrer",
                cls="no-underline block",
            ),
            Div(
                Span(
                    f"{format_number(ru_views)} views",
                    cls=_CLS_MUTED_XS,
                ),
                *(
                    [
                        Span("·", cls=_CLS_SEPARATOR),
                        Span(ru_dur_str, cls=_CLS_MUTED_XS),
                    ]
                    if ru_dur_str
                    else []
                ),
                *(
                    [
                        Span("·", cls=_CLS_SEPARATOR),
                        Span(format_date_relative(ru_pub), cls=_CLS_MUTED_XS),
                    ]
                    if ru_pub
                    else []
                ),
                cls="flex items-center flex-wrap mt-2",
            ),
            body_cls="p-5",
        )

    # Default left_col — overridden below if social/featured cards are present
    left_col = Div(
        about_card,
        channel_info_card,
        *([recent_upload_card] if recent_upload_card else []),
        cls="flex flex-col gap-4",
    )

    # ── Social links card ──────────────────────────────────────────────────────
    if social_links:
        social_card = Card(
            Div(
                UkIcon("share-2", cls="w-4 h-4 text-muted-foreground mr-2"),
                H2("Connect", cls=_CLS_HEADING),
                cls="flex items-center mb-4",
            ),
            Div(
                *[
                    A(
                        UkIcon(icon, cls="w-4 h-4 shrink-0"),
                        # For email show the address; for social show the label
                        Span(
                            label if icon != "mail" else href.replace("mailto:", ""),
                            cls="text-sm font-medium truncate",
                        ),
                        href=href,
                        target=None if href.startswith("mailto:") else "_blank",
                        rel=(None if href.startswith("mailto:") else "noopener noreferrer"),
                        cls=f"inline-flex items-center gap-2 no-underline transition-colors {_SOCIAL_COLOURS.get(icon, 'text-foreground hover:text-primary')}",
                    )
                    for icon, label, href in social_links
                ],
                cls="flex flex-col gap-2.5",
            ),
            body_cls="p-5",
        )
        left_col = Div(
            about_card,
            channel_info_card,
            social_card,
            *([recent_upload_card] if recent_upload_card else []),
            cls="flex flex-col gap-4",
        )

    # ── Featured channels card ─────────────────────────────────────────────────
    if featured_ch_urls:
        featured_card = Card(
            Div(
                UkIcon("users", cls="w-4 h-4 text-muted-foreground mr-2"),
                H2("Featured Channels", cls=_CLS_HEADING),
                cls="flex items-center mb-4",
            ),
            Div(
                *[
                    A(
                        UkIcon("external-link", cls="w-3.5 h-3.5 shrink-0"),
                        Span(
                            urlparse(url).path.lstrip("/@").split("?")[0] or url,
                            cls="text-sm truncate",
                        ),
                        href=url,
                        target="_blank",
                        rel="noopener noreferrer",
                        cls="inline-flex items-center gap-2 text-primary hover:underline no-underline",
                    )
                    for url in featured_ch_urls
                ],
                cls="flex flex-col gap-2",
            ),
            body_cls="p-5",
        )
        left_col = Div(
            about_card,
            channel_info_card,
            *([social_card] if social_links else []),
            featured_card,
            *([recent_upload_card] if recent_upload_card else []),
            cls="flex flex-col gap-4",
        )

    # ── Right column: Performance + Growth trend ───────────────────────────────
    # Hero-level secondary metrics
    # ── engagement comparison vs category peers ───────────────────────────────
    if peer_engagement_p75 > 0 and engagement_score > 0:
        eng_ratio = engagement_score / peer_engagement_p75
        if eng_ratio >= 1.1:
            eng_vs = f"{format_float(eng_ratio, 1)}× category avg"
            eng_vs_cls = "text-emerald-600 dark:text-emerald-400"
        elif eng_ratio <= 0.75:
            eng_vs = f"{format_float(eng_ratio, 1)}× category avg"
            eng_vs_cls = "text-red-500"
        else:
            eng_vs = "≈ category avg"
            eng_vs_cls = "text-muted-foreground"
    else:
        eng_vs = None
        eng_vs_cls = ""

    secondary_metrics = Div(
        _perf_row(avg_views_label, format_number(avg_views)),
        # Per-video engagement detail — only shown when last-10 data is available
        *(
            [
                _perf_row(
                    "Avg Likes / Video (last 10)",
                    format_number(avg_likes_10),
                    "text-pink-600 dark:text-pink-400",
                ),
                _perf_row(
                    "Avg Comments / Video (last 10)",
                    format_number(avg_comments_10),
                    "text-violet-600 dark:text-violet-400",
                ),
            ]
            if avg_likes_10 is not None and avg_comments_10 is not None
            else []
        ),
        _perf_row("Views / Subscriber", f"{format_float(views_per_sub, 2)}x"),
        _perf_row(
            "Upload Rate",
            (
                (
                    f"{format_float(monthly_uploads, 1)} / month"
                    + (f" ({upload_cadence})" if upload_cadence else "")
                )
                if monthly_uploads
                else "—"
            ),
        ),
        Div(
            Div(
                Span(
                    "Engagement Score",
                    cls=_CLS_MUTED_SM,
                ),
                Div(
                    Span(
                        f"{format_float(engagement_score)} / 10",
                        cls="text-sm font-semibold "
                        + ("text-blue-600" if engagement_score >= 7 else "text-foreground"),
                    ),
                    *([Span(eng_vs, cls=f"text-xs ml-2 {eng_vs_cls}")] if eng_vs else []),
                    cls="flex items-center gap-1",
                ),
                cls=_CLS_ROW_PY,
            ),
        ),
        *(
            [
                Div(
                    Div(
                        Span("Momentum", cls=_CLS_MUTED_SM),
                        EstimatedBadge(detail=_EST_MOMENTUM_DETAIL),
                        cls="flex items-center gap-1.5",
                    ),
                    Div(
                        Span(
                            format_float(momentum_score, 0),
                            cls="text-sm font-bold text-foreground",
                        ),
                        Span(
                            momentum_label,
                            cls=f"text-xs font-semibold px-2 py-0.5 rounded-full border ml-2 {momentum_style}",
                        ),
                        cls="flex items-center",
                    ),
                    cls=_CLS_ROW_PY,
                )
            ]
            if momentum_label
            else []
        ),
    )

    # ── Creator insight callout — "what does this mean for me?" ───────────────
    # Surfaces one high-signal, actionable sentence below the metrics table.
    _insight_text = None
    _insight_cls = "bg-blue-50 dark:bg-blue-950/30 border-blue-200 dark:border-blue-800"
    _insight_icon = "lightbulb"
    _insight_icon_cls = "w-4 h-4 text-blue-500 shrink-0 mt-0.5"

    if avg_views_10 is not None and avg_views_10 > 0:
        if avg_views_10 >= 1_000_000:
            _insight_text = (
                f"Your last 10 videos averaged {format_number(avg_views_10)} views — "
                "a strong signal for premium brand partnership pitches."
            )
            _insight_cls = (
                "bg-emerald-50 dark:bg-emerald-950/30 border-emerald-200 dark:border-emerald-800"
            )
            _insight_icon_cls = "w-4 h-4 text-emerald-500 shrink-0 mt-0.5"
        elif avg_views_10 >= 100_000:
            _insight_text = (
                f"Your last 10 videos averaged {format_number(avg_views_10)} views — "
                "mid-tier reach. Consistency here unlocks higher CPM advertisers."
            )
        else:
            _insight_text = (
                f"Your recent videos average {format_number(avg_views_10)} views. "
                "Growing this number is the fastest path to higher ad and deal revenue."
            )
    elif engagement_score > 0 and eng_vs:
        _insight_text = f"Engagement is {eng_vs}. Brands pay a premium for channels whose audiences actually interact."

    if is_made_for_kids and _insight_text is None:
        _insight_text = (
            "This channel is designated Made for Kids. "
            "AdSense CPM is ~90% lower than standard content and brand sponsorships are unavailable."
        )
        _insight_cls = "bg-yellow-50 dark:bg-yellow-950/30 border-yellow-200 dark:border-yellow-800"
        _insight_icon = "alert-triangle"
        _insight_icon_cls = "w-4 h-4 text-yellow-500 shrink-0 mt-0.5"

    creator_insight = (
        Div(
            UkIcon(_insight_icon, cls=_insight_icon_cls),
            P(_insight_text, cls="text-xs text-foreground leading-relaxed"),
            cls=f"flex items-start gap-2 p-3 rounded-lg border {_insight_cls} mt-3",
        )
        if _insight_text
        else None
    )
    has_growth_data = subs_change is not None
    if has_growth_data:
        bar_width = min(100, max(2, abs(growth_rate) * 5))
        bar_colour = "bg-emerald-500" if growth_rate >= 0 else "bg-red-500"
        trend_bg = (
            "bg-emerald-50 dark:bg-emerald-950/30"
            if growth_rate >= 0
            else "bg-red-50 dark:bg-red-950/30"
        )
        trend_section = Div(
            DivFullySpaced(
                P(
                    "30-Day Growth",
                    cls=_CLS_LABEL,
                ),
                Div(
                    Span(f"{growth_rate:+.1f}%", cls="text-sm font-bold text-foreground"),
                    Span(
                        growth_label,
                        cls=f"text-xs font-semibold px-2 py-0.5 rounded-full border {growth_style} ml-2",
                    ),
                    cls="flex items-center",
                ),
            ),
            Div(
                Div(
                    cls=f"h-2 {bar_colour} rounded-full transition-all",
                    style=f"width:{bar_width}%",
                ),
                cls="w-full h-2 bg-border rounded-full overflow-hidden mt-2",
            ),
            cls=f"{trend_bg} rounded-xl p-4 mt-4",
        )
    else:
        trend_section = Div(
            UkIcon("bar-chart-2", cls="w-6 h-6 text-muted-foreground mb-1"),
            P(
                "Growth tracking initializing",
                cls=_CLS_VALUE_SM,
            ),
            P(
                "A baseline was just set — come back in 7+ days to see your 30-day growth rate.",
                cls="text-xs text-muted-foreground mt-0.5",
            ),
            cls="flex flex-col items-center text-center bg-accent rounded-xl p-4 mt-4",
        )

    performance_card = Card(
        H2("Performance", cls="text-base font-bold text-foreground mb-1"),
        secondary_metrics,
        *([creator_insight] if creator_insight else []),
        trend_section,
        Div(
            DivFullySpaced(
                Div(
                    UkIcon("circle-dollar-sign", cls="w-4 h-4 text-emerald-500 mr-1.5"),
                    Span(
                        "Est. Monthly Ad Revenue Range",
                        cls=_CLS_LABEL,
                    ),
                    EstimatedBadge(),
                    cls="flex items-center gap-1.5",
                ),
                Span(
                    _format_ad_revenue_range(revenue_estimate),
                    cls="text-sm font-bold text-emerald-600 dark:text-emerald-400",
                ),
                cls="mb-2 flex-wrap gap-x-3 gap-y-2",
            ),
            Div(
                DivFullySpaced(
                    Span("Est. Annual Ad Revenue Range", cls=_CLS_LABEL),
                    Span(
                        _format_ad_revenue_range(revenue_estimate, annualized=True),
                        cls="text-sm font-semibold text-foreground tabular-nums",
                    ),
                    cls="flex-wrap gap-x-3 gap-y-1",
                ),
                P(
                    "Monthly estimate x 12; not a forecast.",
                    cls="text-xs text-muted-foreground mt-1",
                ),
                cls="border-t border-emerald-500/20 pt-3 mt-3",
            ),
            P(
                "Ad revenue only; excludes sponsorships and merchandise. "
                "Public-data estimate, not verified earnings. The range is not a confidence interval.",
                cls="text-xs text-muted-foreground mt-2",
            ),
            P(
                f"Confidence: {revenue_estimate.confidence.replace('_', ' ')}. "
                f"Model: {revenue_estimate.model_version}.",
                cls="text-xs text-muted-foreground mt-1",
            ),
            _earnings_methodology_link(),
            cls="bg-emerald-50 dark:bg-emerald-950/30 rounded-xl p-4 mt-4",
        ),
        body_cls="p-5",
    )

    # ── Recent standouts: continuous, age- and duration-adjusted score ───────
    outlier_card = None
    if recent_video_sample_size > 0:
        outlier_rows = []
        has_current_method = outlier_method_version == OUTLIER_METHOD_VERSION
        for video in outlier_videos[:5]:
            if not isinstance(video, dict) or not video.get("video_id"):
                continue
            vid_id = video.get("video_id", "")
            vid_title = video.get("title") or "Untitled"
            vid_thumb = video.get("thumbnail_url") or ""
            vid_views = int(video.get("view_count") or 0)
            vid_pub = video.get("published_at") or ""
            vid_multiplier = float(video.get("view_multiplier") or 0)
            vid_url = (
                f"https://www.youtube.com/shorts/{vid_id}"
                if video.get("is_short")
                else f"https://www.youtube.com/watch?v={vid_id}"
            )
            if has_current_method:
                outlier_percentile = float(video.get("outlier_percentile") or 50)
                observed_rate = float(video.get("observed_views_per_day") or 0)
                expected_rate = float(video.get("expected_views_per_day") or 0)
                comparison_count = int(video.get("comparison_sample_size") or 0)
                score_position = min(100.0, max(50.0, outlier_percentile))
                score_label = f"P{outlier_percentile:.0f} · {format_float(vid_multiplier, 1)}x"
                baseline_label = "P50 baseline"
                score_details = [
                    Span(f"{format_number(vid_views)} total views", cls=_CLS_MUTED_XS),
                    Span(
                        f"{format_float(observed_rate, 1)} views/day",
                        cls="text-xs font-medium text-foreground",
                    ),
                    Span(f"Expected {format_float(expected_rate, 1)}/day", cls=_CLS_MUTED_XS),
                    Span(
                        f"Compared with {comparison_count} earlier uploads",
                        cls=_CLS_MUTED_XS,
                    ),
                ]
            else:
                score_position = min(100.0, max(50.0, 100 * vid_multiplier / (1 + vid_multiplier)))
                score_label = f"Legacy {format_float(vid_multiplier, 1)}x"
                baseline_label = "Raw median baseline"
                score_details = [
                    Span(f"{format_number(vid_views)} total views", cls=_CLS_MUTED_XS),
                    Span(
                        f"Recent median {format_number(recent_views_median or 0)} views",
                        cls=_CLS_MUTED_XS,
                    ),
                    Span(f"From last {recent_video_sample_size} uploads", cls=_CLS_MUTED_XS),
                ]
            outlier_rows.append(
                A(
                    Img(
                        src=vid_thumb or "/static/favicon.jpeg",
                        alt=vid_title,
                        cls="w-full aspect-video rounded-md object-cover bg-accent",
                        loading="lazy",
                    ),
                    Div(
                        Div(
                            P(
                                vid_title,
                                cls="text-sm font-semibold text-foreground line-clamp-2 min-h-10",
                            ),
                            Span(
                                score_label,
                                cls="text-sm font-bold text-amber-700 dark:text-amber-300 tabular-nums",
                                title=(
                                    "Empirical percentile and multiplier among prior, duration-similar uploads"
                                    if has_current_method
                                    else "Legacy raw-view multiple relative to the recent sample median"
                                ),
                            ),
                            cls="flex items-start justify-between gap-2 mt-2",
                        ),
                        Div(
                            Div(
                                Span(baseline_label, cls="text-[10px] text-muted-foreground"),
                                Span(
                                    score_label,
                                    cls="text-[10px] font-semibold text-amber-700 dark:text-amber-300",
                                ),
                                cls="flex items-center justify-between mb-1",
                            ),
                            Div(
                                Div(
                                    cls="absolute top-0 bottom-0 left-1/2 w-px bg-muted-foreground/60"
                                ),
                                Div(
                                    cls="absolute top-1/2 -translate-y-1/2 size-2 rounded-full bg-amber-500 ring-2 ring-background",
                                    style=f"left:{score_position:.1f}%",
                                ),
                                cls="relative h-2 rounded-full bg-accent",
                            ),
                            cls="mt-3",
                        ),
                        Div(
                            *score_details,
                            Span(
                                format_date_relative(vid_pub) if vid_pub else "", cls=_CLS_MUTED_XS
                            ),
                            cls="flex flex-col gap-1 mt-3",
                        ),
                        cls="p-3",
                    ),
                    href=vid_url,
                    target="_blank",
                    rel="noopener noreferrer",
                    cls=(
                        "w-64 sm:w-72 shrink-0 snap-start rounded-lg border border-border "
                        "bg-card hover:bg-accent/40 no-underline transition-colors"
                    ),
                )
            )

        outlier_card = Card(
            Div(
                UkIcon("sparkles", cls="w-4 h-4 text-amber-500 mr-2"),
                H2("Recent standouts", cls=_CLS_HEADING),
                Span(
                    f"{outlier_count} above P50" if has_current_method else "Legacy scores",
                    cls=(
                        "text-xs font-semibold px-2 py-0.5 rounded-full ml-auto "
                        "bg-amber-100 dark:bg-amber-900/40 text-amber-800 dark:text-amber-300"
                        if has_current_method
                        else "text-xs font-semibold px-2 py-0.5 rounded-full ml-auto bg-accent text-muted-foreground"
                    ),
                ),
                cls="flex items-center mb-4",
            ),
            P(
                (
                    "Ranked by empirical percentile of lifetime views/day among previous, "
                    "duration-similar uploads. P50 is the baseline."
                    if has_current_method
                    else "Showing the previous raw-view median method until this creator refreshes."
                ),
                cls="text-xs text-muted-foreground mb-3",
            ),
            P(
                (
                    f"Scored {outlier_scored_video_count} of {recent_video_sample_size} recent uploads."
                    if has_current_method
                    else f"Legacy result from the last {recent_video_sample_size} uploads."
                ),
                cls="text-xs text-muted-foreground mb-3",
            ),
            (
                Div(
                    *outlier_rows,
                    cls="flex gap-3 overflow-x-auto snap-x snap-mandatory pb-2",
                )
                if outlier_rows
                else Div(
                    UkIcon(
                        (
                            "check-circle"
                            if has_current_method and outlier_scored_video_count
                            else "info"
                        ),
                        cls="w-4 h-4 text-muted-foreground shrink-0",
                    ),
                    P(
                        (
                            "No uploads are above their duration-adjusted baseline."
                            if has_current_method and outlier_scored_video_count
                            else (
                                "Not enough comparable view data to score this sample yet."
                                if has_current_method
                                else "No legacy outliers stored; the new score will appear on the next creator sync."
                            )
                        ),
                        cls="text-xs text-muted-foreground leading-relaxed",
                    ),
                    cls="flex items-start gap-2 p-3 rounded-lg bg-accent/50",
                )
            ),
            body_cls="p-5",
        )

    # ── Rankings card (country / language / category) ─────────────────────────
    ranking_rows = []
    if country_rank is not None and country_code:
        ranking_rows.append(
            Div(
                Span(
                    f"{country_flag} {country_code.upper()}",
                    cls=_CLS_MUTED_SM,
                ),
                Div(
                    A(
                        f"#{country_rank}",
                        href=f"/lists/country/{country_code.lower()}",
                        cls="text-sm font-bold text-primary hover:underline no-underline",
                        title=f"Ranked #{country_rank} in {country_code.upper()} by subscribers",
                    ),
                    Span("in country", cls="text-xs text-muted-foreground ml-1"),
                    (
                        Span(
                            f" · {country_rank_snapshot_label}",
                            cls="text-xs text-muted-foreground ml-1",
                        )
                        if country_rank_snapshot_label
                        else None
                    ),
                    cls="flex items-center",
                ),
                cls=_CLS_ROW_DIVIDED,
            )
        )
    if language_rank is not None and language:
        ranking_rows.append(
            Div(
                Span(f"{lang_emoji} {lang_name}", cls=_CLS_MUTED_SM),
                Div(
                    A(
                        f"#{language_rank}",
                        href=f"/lists/language/{language.lower()}",
                        cls="text-sm font-bold text-primary hover:underline no-underline",
                        title=f"Ranked #{language_rank} in {lang_name} by subscribers",
                    ),
                    Span("in language", cls="text-xs text-muted-foreground ml-1"),
                    cls="flex items-center",
                ),
                cls=_CLS_ROW_DIVIDED,
            )
        )
    if category_rank is not None and primary_category:
        ranking_rows.append(
            Div(
                Span(
                    f"{get_topic_category_emoji(primary_category)} {primary_category}",
                    cls=_CLS_MUTED_SM,
                ),
                Div(
                    A(
                        f"#{category_rank}",
                        href=_category_list_href(primary_category),
                        cls="text-sm font-bold text-primary hover:underline no-underline",
                        title=f"Ranked #{category_rank} in {primary_category} by subscribers",
                    ),
                    Span("in category", cls="text-xs text-muted-foreground ml-1"),
                    cls="flex items-center",
                ),
                cls=_CLS_ROW_DIVIDED,
            )
        )

    rankings_card = (
        Card(
            Div(
                UkIcon("trophy", cls="w-4 h-4 text-amber-500 mr-2"),
                H2("Rankings", cls=_CLS_HEADING),
                cls="flex items-center mb-3",
            ),
            Div(*ranking_rows),
            body_cls="p-5",
        )
        if ranking_rows
        else None
    )

    # Topic categories card — pills link to list pages; primary cat shows rank chip
    topic_pill_section = None
    if topic_categories_raw:
        parsed_cats = []
        try:
            parsed = json.loads(topic_categories_raw)
            raw_list = parsed if isinstance(parsed, list) else [str(parsed)]
        except (json.JSONDecodeError, TypeError):
            raw_list = [c.strip() for c in str(topic_categories_raw).split(",") if c.strip()]
        for item in raw_list:
            if "wikipedia.org/wiki/" in str(item):
                try:
                    slug = str(item).split("/wiki/")[-1].rstrip("/")
                    name = unquote(slug).replace("_", " ")
                    if name:
                        parsed_cats.append(name)
                except Exception:
                    pass
            else:
                clean = str(item).strip("\"'[]").strip()
                if clean:
                    parsed_cats.append(clean)

        if parsed_cats:
            pill_palette = [
                "bg-blue-100 dark:bg-blue-900/40 text-blue-700 dark:text-blue-300",
                "bg-violet-100 dark:bg-violet-900/40 text-violet-700 dark:text-violet-300",
                "bg-emerald-100 dark:bg-emerald-900/40 text-emerald-700 dark:text-emerald-300",
                "bg-pink-100 dark:bg-pink-900/40 text-pink-700 dark:text-pink-300",
                "bg-amber-100 dark:bg-amber-900/40 text-amber-700 dark:text-amber-300",
            ]
            pills = [
                A(
                    f"{get_topic_category_emoji(cat)} {cat}",
                    href=_category_list_href(cat),
                    cls=f"text-xs font-medium no-underline hover:underline inline-flex items-center px-3 py-1 rounded-full {pill_palette[i % len(pill_palette)]}",
                )
                for i, cat in enumerate(parsed_cats)
            ]
            topic_pill_section = Card(
                H2("Topics", cls="text-base font-bold text-foreground mb-3"),
                Div(*pills, cls="flex flex-wrap gap-2"),
                body_cls="p-5",
            )

    # Category distribution bars
    cat_dist_card = None
    if category_distribution:
        try:
            dist = (
                json.loads(category_distribution)
                if isinstance(category_distribution, str)
                else category_distribution
            )
            if isinstance(dist, dict) and dist:
                total_dist = sum(dist.values()) or 1
                bar_colours = [
                    "bg-blue-400",
                    "bg-violet-400",
                    "bg-emerald-400",
                    "bg-pink-400",
                    "bg-amber-400",
                    "bg-indigo-400",
                    "bg-teal-400",
                    "bg-rose-400",
                ]
                bars = [
                    Div(
                        Span(
                            f"{get_topic_category_emoji(cat)} {cat}",
                            cls="text-sm text-foreground w-44 shrink-0 truncate",
                        ),
                        Div(
                            Div(
                                cls=f"h-4 {bar_colours[i % len(bar_colours)]} rounded-r-full transition-all",
                                style=f"width:{min(100, round(count / total_dist * 100))}%",
                            ),
                            cls="flex-1 h-4 bg-accent rounded-full overflow-hidden",
                        ),
                        Span(
                            f"{round(count / total_dist * 100)}%",
                            cls="text-xs font-semibold text-muted-foreground w-10 text-right shrink-0",
                        ),
                        cls="flex items-center gap-3",
                    )
                    for i, (cat, count) in enumerate(sorted(dist.items(), key=lambda x: -x[1])[:8])
                ]
                cat_dist_card = Card(
                    H2(
                        "Content Breakdown",
                        cls="text-base font-bold text-foreground mb-4",
                    ),
                    Div(*bars, cls="space-y-3"),
                    body_cls="p-5",
                )
        except Exception:
            pass

    # ── Niche Leaderboard card ──────────────────────────────────────────────
    leaderboard_card = None
    if niche_leaderboard and primary_category:
        lb_rows = []
        for i, peer in enumerate(niche_leaderboard):
            peer_id = peer.get("id", "")
            peer_name = peer.get("channel_name", "Unknown")
            peer_thumb = peer.get("channel_thumbnail_url") or "/static/favicon.jpeg"
            peer_eng = float(peer.get("engagement_score") or 0)
            peer_subs = int(peer.get("current_subscribers") or 0)
            is_self = peer_id == creator_id
            row_cls = (
                "flex items-center gap-3 py-2 px-2 rounded-lg bg-primary/10 border border-primary/30"
                if is_self
                else "flex items-center gap-3 py-2"
            )
            lb_rows.append(
                Div(
                    Span(f"{i + 1}", cls="text-xs font-bold text-muted-foreground w-4 shrink-0"),
                    Img(
                        src=peer_thumb,
                        alt=peer_name,
                        cls="size-7 rounded-full object-cover shrink-0",
                    ),
                    Div(
                        A(
                            peer_name,
                            href=f"/creator/{peer_id}" if peer_id else "#",
                            cls="text-xs font-semibold text-foreground hover:underline line-clamp-1"
                            + (" text-primary" if is_self else ""),
                        ),
                        Span(
                            format_number(peer_subs),
                            cls=_CLS_MUTED_XS,
                        ),
                        cls="flex-1 min-w-0",
                    ),
                    Span(
                        format_float(peer_eng),
                        cls="text-xs font-bold text-blue-600 shrink-0",
                        title="Engagement score",
                    ),
                    cls=row_cls,
                )
            )
        leaderboard_card = Card(
            Div(
                UkIcon("flame", cls="w-4 h-4 text-orange-500 mr-2"),
                H2(
                    f"Top {primary_category}",
                    cls=_CLS_HEADING,
                ),
                Span(
                    "by engagement",
                    cls="text-xs text-muted-foreground ml-auto",
                ),
                cls="flex items-center mb-3",
            ),
            Div(*lb_rows, cls="space-y-0.5"),
            A(
                f"See all {primary_category} creators →",
                href=_category_list_href(primary_category),
                cls="mt-3 block text-xs text-primary hover:underline text-right",
            ),
            body_cls="p-5",
        )

    right_col = Div(
        performance_card,
        *([outlier_card] if outlier_card else []),
        rankings_card,
        *([leaderboard_card] if leaderboard_card else []),
        render_mentions_placeholder(creator_id),
        topic_pill_section,
        cat_dist_card,
        *(
            [content_dna]
            if (
                content_dna := _render_content_dna_preview(
                    transcript_keywords,
                    safe_get_value(creator, "transcript_keywords_metadata"),
                    safe_get_value(creator, "transcript_keywords_updated_at"),
                )
            )
            is not None
            else []
        ),
        cls="flex flex-col gap-4",
    )

    body_cols = Grid(left_col, right_col, cols_sm=1, cols_lg=2, cls="mb-6")

    # ═══════════════════════════════════════════════════════════════════════════
    # SECTION 4 — Similar creators rail
    # ═══════════════════════════════════════════════════════════════════════════
    similar_section = _render_similar_creators(
        similar_creators or [],
        primary_category,
        country_code,
        current_creator_id=creator_id,
        is_benchmark=True,
    )

    # ═══════════════════════════════════════════════════════════════════════════
    # SECTION 4b — Embedding-based peers rail ("Similar creators")
    # Only rendered when embedding_peers is a non-empty list.
    # Passing None means the caller found no row in creator_peers → hide section.
    # ═══════════════════════════════════════════════════════════════════════════
    # When embedding peers exist we also offer a one-click jump to the full
    # /creators/like/{handle} landing page (shareable URL + optional CSV
    # contact export when peers have contact info). Handle slug is sourced
    # from custom_url so it matches the public URL shape; custom_url is
    # stored lowercase without "@", which is exactly what the route expects.
    # CTA copy surfaces the additional peers available on the landing page
    # (embedding_peer_total counts the full peer list; the rail is a slice)
    # so users get real information scent for clicking through.
    # ═══════════════════════════════════════════════════════════════════════════
    _peer_handle_slug = (custom_url or "").lstrip("@").lower()
    _extra_peers = max(0, embedding_peer_total - len(embedding_peers or []))
    _noun = "lookalike" if _extra_peers == 1 else "lookalikes"
    _cta_label = (
        f"See {_extra_peers} more {_noun} for {channel_name} →"
        if _extra_peers > 0
        else f"Open the lookalike page for {channel_name} →"
    )
    _lookalike_cta = (
        Div(
            A(
                _cta_label,
                href=f"/creators/like/{_peer_handle_slug}",
                cls=(
                    "inline-flex items-center gap-1 text-sm font-medium "
                    "text-primary hover:underline no-underline"
                ),
            ),
            cls="mt-3 px-1",
        )
        if embedding_peers and _peer_handle_slug
        else None
    )

    embedding_peers_section = (
        Div(
            _render_similar_creators(
                embedding_peers,
                primary_category,
                country_code,
                current_creator_id=creator_id,
                title="Similar Creators",
                seed_creator=creator,
            ),
            _lookalike_cta,
        )
        if embedding_peers  # None or [] → section is suppressed
        else None
    )

    # ═══════════════════════════════════════════════════════════════════════════
    # SECTION 5 — Sync / freshness footer
    # ═══════════════════════════════════════════════════════════════════════════
    sync_colour = {
        "synced": "text-emerald-600",
        "synced_partial": "text-amber-500",
        "pending": "text-amber-600",
        "failed": "text-red-600",
        "invalid": "text-red-500",
        "not_found": "text-muted-foreground",
    }.get(sync_status, "text-muted-foreground")

    sync_icon_map = {
        "synced": "check-circle",
        "synced_partial": "check-circle-2",
        "pending": "clock",
        "failed": "x-circle",
        "invalid": "alert-circle",
        "not_found": "search-x",
    }

    sync_uk_icon = sync_icon_map.get(sync_status, "circle")

    footer_section = Div(
        UkIcon(sync_uk_icon, cls=f"w-3.5 h-3.5 {sync_colour}"),
        Span(sync_status.title(), cls=f"text-xs font-semibold {sync_colour}"),
        Span("·", cls=_CLS_SEPARATOR),
        Span(
            (f"Last synced {format_date_relative(last_synced)}" if last_synced else "Never synced"),
            cls=_CLS_MUTED_XS,
            title=CREATOR_FRESHNESS_POLICY,
        ),
        Span("·", cls=_CLS_SEPARATOR),
        Span(
            f"ID {creator_id[:8]}…",
            cls="text-xs text-muted-foreground font-mono",
            title=creator_id,
        ),
        Span("·", cls=_CLS_SEPARATOR),
        A(
            "Check sponsor rates",
            href="/sponsor-rates",
            cls="text-xs text-primary hover:underline",
        ),
        cls="flex items-center justify-center flex-wrap gap-1 py-4 text-center",
    )

    # ═══════════════════════════════════════════════════════════════════════════
    # SECTION 5 — Category comparison box plots
    # ═══════════════════════════════════════════════════════════════════════════
    # Combine "you may also like" (similar_creators) and embedding peers into
    # one deduplicated pool so all peer scatter points come from faces the
    # viewer already sees elsewhere on the page.
    _peer_pool = (similar_creators or []) + (embedding_peers or [])
    _peers_deduped = list(
        {p["id"]: p for p in _peer_pool if p.get("id") and p.get("id") != creator_id}.values()
    )
    box_plot_section = render_category_box_plots(creator, category_stats, peers=_peers_deduped)

    availability_notice = None
    if safe_get_value(creator, "availability_status") == "unavailable":
        checked_at = safe_get_value(creator, "availability_checked_at", "")
        availability_notice = Div(
            P("Channel unavailable on YouTube", cls="font-semibold"),
            P("The metrics shown are a historical snapshot.", cls="text-sm"),
            (
                P(f"Last checked {format_date_relative(checked_at)}", cls="text-xs")
                if checked_at
                else None
            ),
            cls="mb-4 rounded-md border border-amber-200 bg-amber-50 p-4 text-amber-900 dark:border-amber-800 dark:bg-amber-900/20 dark:text-amber-200",
        )

    return Div(
        availability_notice,
        banner_section,
        stats_row,
        body_cols,
        render_video_deep_dive(creator),
        similar_section,
        embedding_peers_section,
        box_plot_section,
        footer_section,
        P(CREATOR_FRESHNESS_POLICY, cls="text-xs text-muted-foreground mt-3"),
        # Sign-in CTA for logged-out visitors
        (
            _render_profile_signin_cta(f"/creators/@{custom_url.lstrip('@') or creator_id}")
            if not is_authenticated
            else None
        ),
        # HTMX OOB injection point for the soft auth modal (e.g. unauthenticated
        # heart-button click).  Starts empty; populated server-side via
        # hx-swap-oob="innerHTML" when toggle_favourite_route detects no session.
        Div(id="auth-modal-mount"),
        cls="max-w-5xl mx-auto px-4 pb-16 pt-6",
    )


def creator_profile_page_title(creator: dict) -> str:
    """Single source for creator profile ``<title>`` text."""
    name = safe_get_value(creator, "channel_name", "Creator")
    return f"{name} YouTube Stats - ViralVibes"


# Minimal country-code → display name mapping for SEO descriptions.
# Covers the creators that appear most often; falls back to the code itself
# for countries not listed (e.g. "NG", "TH") rather than suppressing the
# location signal entirely.
_COUNTRY_DISPLAY_NAMES: dict[str, str] = {
    "US": "the United States",
    "GB": "the United Kingdom",
    "CA": "Canada",
    "AU": "Australia",
    "DE": "Germany",
    "FR": "France",
    "IN": "India",
    "BR": "Brazil",
    "MX": "Mexico",
    "ES": "Spain",
    "IT": "Italy",
    "JP": "Japan",
    "KR": "South Korea",
    "RU": "Russia",
    "PH": "the Philippines",
    "ID": "Indonesia",
    "NL": "the Netherlands",
    "PL": "Poland",
    "TR": "Turkey",
    "SE": "Sweden",
}


def _creator_country_display_name(country_code: str) -> str:
    """Return a human-readable name for an ISO 3166-1 alpha-2 country code.

    Returns an empty string for blank or malformed input so callers can
    safely do ``if name: descriptors.append(...)``.
    """
    if not country_code:
        return ""
    code = country_code.strip().upper()
    if len(code) != 2 or not code.isalpha():
        return ""
    return _COUNTRY_DISPLAY_NAMES.get(code, code)


def creator_profile_head(creator: dict) -> tuple:
    """Return canonical, description, and social tags for a creator profile."""
    creator_id = safe_get_value(creator, "id", "")
    path = creator_profile_url(creator)
    title = creator_profile_page_title(creator)
    name = safe_get_value(creator, "channel_name", "this creator")
    category = safe_get_value(creator, "primary_category", "")
    country_code = safe_get_value(creator, "country_code", "")
    country_name = _creator_country_display_name(country_code)
    subscribers = int(safe_get_value(creator, "current_subscribers", 0) or 0)
    views = int(safe_get_value(creator, "current_view_count", 0) or 0)
    thumbnail = safe_get_value(creator, "channel_thumbnail_url", "")

    descriptors = []
    if subscribers:
        descriptors.append(f"{format_number(subscribers)} subscribers")
    if views:
        descriptors.append(f"{format_number(views)} views")
    if category:
        descriptors.append(f"{category} creator")
    if country_name:
        descriptors.append(f"based in {country_name}")

    if descriptors:
        desc = f"Explore {name}'s YouTube stats: {', '.join(descriptors)}."
    else:
        desc = f"Explore {name}'s YouTube growth, audience, engagement, and similar creators."
    desc = f"{desc} Updated creator intelligence from ViralVibes."

    image = thumbnail if thumbnail.startswith(("http://", "https://")) else None

    # ── schema.org/Person JSON-LD ─────────────────────────────────────────────
    # sameAs links to the creator's YouTube channel(s); critical for
    # Google Knowledge Panel eligibility and rich-result association.
    channel_url = safe_get_value(creator, "channel_url", "")
    channel_id = safe_get_value(creator, "channel_id", "")
    custom_url_raw = safe_get_value(creator, "custom_url", "")

    same_as: list[str] = []
    if channel_url and channel_url.startswith("http"):
        same_as.append(channel_url)
    elif channel_id:
        same_as.append(f"https://www.youtube.com/channel/{channel_id}")
    if custom_url_raw:
        handle = custom_url_raw.lstrip("@").lower()
        handle_url = f"https://www.youtube.com/@{handle}"
        if handle_url not in same_as:
            same_as.append(handle_url)

    person_ld: dict = {
        "@context": "https://schema.org",
        "@type": "Person",
        "name": name,
        "url": canonical_url(path),
    }
    if same_as:
        person_ld["sameAs"] = same_as[0] if len(same_as) == 1 else same_as
    if image:
        person_ld["image"] = image
    if category:
        person_ld["knowsAbout"] = category
    if subscribers:
        person_ld["interactionStatistic"] = {
            "@type": "InteractionCounter",
            "interactionType": "https://schema.org/SubscribeAction",
            "userInteractionCount": subscribers,
        }

    breadcrumb = BreadcrumbList(
        [
            ("Home", "/"),
            ("Top Creators", "/creators/top"),
            (name, None),
        ]
    )

    return (
        Canonical(path),
        MetaDescription(desc),
        *OgTags(title=title, description=desc, path=path, image=image),
        JsonLd(person_ld),
        breadcrumb,
    )


# ============================================================================
# HANDLE SEARCH PREVIEW CARD
# ============================================================================


def render_creator_preview(handle: str, channel_info: dict, search: str = "") -> Container:
    """Render preview card for new creator found via handle search.

    Shows basic info from YouTube API with "Add to Database" button.
    """
    channel_id = channel_info.get("channel_id")
    title = channel_info.get("title", "Unknown Creator")
    custom_url = channel_info.get("custom_url", handle.lstrip("@"))
    thumbnail = channel_info.get("thumbnail", "")
    description = channel_info.get("description", "")
    subs = channel_info.get("subscriber_count", 0)
    views = channel_info.get("view_count", 0)
    videos = channel_info.get("video_count", 0)
    country = channel_info.get("country")

    return Container(
        # Hero banner
        Div(
            H1(
                "📍 Creator Found on YouTube",
                cls="text-4xl font-bold text-foreground mb-2",
            ),
            P(
                f"Found {handle} on YouTube. Add them to your database to track their stats.",
                cls="text-lg text-muted-foreground",
            ),
            cls="mb-8",
        ),
        # Preview card
        Card(
            # Channel header with avatar
            Div(
                Div(
                    Img(
                        src=thumbnail or "/static/favicon.jpeg",
                        alt=title,
                        cls="w-24 h-24 rounded-full object-cover border-4 border-white shadow-lg",
                    ),
                    cls="flex-shrink-0",
                ),
                Div(
                    H2(title, cls="text-2xl font-bold text-foreground"),
                    P(
                        handle,
                        cls="text-lg text-muted-foreground font-mono",
                    ),
                    (
                        Div(
                            get_country_flag(country),
                            Span(
                                country.upper(),
                                cls="ml-2 text-sm text-muted-foreground",
                            ),
                            cls="flex items-center mt-2",
                        )
                        if country
                        else None
                    ),
                    cls="ml-6",
                ),
                cls="flex items-center mb-6",
            ),
            # Stats grid
            Div(
                Div(
                    P("Subscribers", cls="text-xs text-muted-foreground uppercase"),
                    P(
                        format_number(subs),
                        cls="text-2xl font-bold text-foreground mt-1",
                    ),
                    cls="text-center bg-blue-50 rounded-lg p-4",
                ),
                Div(
                    P("Total Views", cls="text-xs text-muted-foreground uppercase"),
                    P(
                        format_number(views),
                        cls="text-2xl font-bold text-foreground mt-1",
                    ),
                    cls="text-center bg-green-50 rounded-lg p-4",
                ),
                Div(
                    P("Videos", cls="text-xs text-muted-foreground uppercase"),
                    P(
                        format_number(videos),
                        cls="text-2xl font-bold text-foreground mt-1",
                    ),
                    cls="text-center bg-purple-50 rounded-lg p-4",
                ),
                cls="grid grid-cols-3 gap-4 mb-6",
            ),
            # Description
            (
                Div(
                    P("About", cls="text-sm font-semibold text-foreground mb-2"),
                    P(
                        description[:200] + ("..." if len(description) > 200 else ""),
                        cls="text-sm text-muted-foreground leading-relaxed",
                    ),
                    cls="mb-6",
                )
                if description
                else None
            ),
            # Action buttons
            Div(
                Form(
                    Input(type="hidden", name="handle", value=handle),
                    Input(type="hidden", name="channel_id", value=channel_id),
                    Input(type="hidden", name="channel_name", value=title),
                    Input(type="hidden", name="custom_url", value=custom_url),
                    Input(type="hidden", name="thumbnail", value=thumbnail),
                    Button(
                        "✅ Add to Database & Track Stats",
                        type="submit",
                        cls="w-full bg-gradient-to-r from-blue-600 to-blue-500 text-white font-semibold py-3 px-6 rounded-lg hover:from-blue-700 hover:to-blue-600 transition-all shadow-md hover:shadow-lg",
                    ),
                    method="POST",
                    action="/creators/add",
                ),
                A(
                    "← Back to Search",
                    href="/creators",
                    cls="block text-center text-muted-foreground hover:text-foreground font-medium mt-4 no-underline",
                ),
                cls="border-t pt-6 mt-6",
            ),
            cls="max-w-2xl mx-auto",
        ),
        cls=ContainerT.xl,
    )


# =============================================================================
# /creators/top — A+ tier SEO landing pages
# =============================================================================


def _top_intro_copy(
    category_label: str | None,
    total_count: int,
    *,
    made_for_kids_only: bool = False,
) -> tuple[str, str, str]:
    """Return (h1, lede, meta_description) tuned for SEO + readability.

    Editorial tone matches routes/about.py — lead paragraph, concrete numbers,
    no marketing fluff. Used for both ``<title>``/``<meta description>`` and
    on-page H1/intro.
    """
    if made_for_kids_only:
        h1 = "Top Made for Kids YouTube Creators"
        lede = (
            f"Browse {format_number(total_count)} YouTube channels designated as made for kids, "
            "ranked by subscriber count."
        )
        desc = (
            f"Browse {format_number(total_count)} YouTube channels designated as made for kids. "
            "Ranked by subscriber count."
        )
        return h1, lede, desc

    if category_label is None:
        h1 = "Top YouTube Creators"
        lede = (
            f"A curated shortlist of {format_number(total_count)} high-engagement YouTube creators "
            "ranked by engagement quality, not subscriber count. Every channel "
            "below has cleared ViralVibes' threshold for viewer retention, "
            "comment velocity, and like-to-view ratio."
        )
        desc = (
            f"Browse {format_number(total_count)} high-engagement YouTube creators across "
            "every niche. Ranked by engagement quality and audience signal. "
            "Check each creator record for its last-synced timestamp and sync status."
        )
        return h1, lede, desc

    h1 = f"Top {category_label} YouTube Creators"
    lede = (
        f"The {format_number(total_count)} highest-engagement {category_label} channels on "
        "YouTube — ranked by engagement quality. This is the shortlist agencies, "
        "sponsors and researchers start with before drilling into individual "
        "creator profiles."
    )
    desc = (
        f"Discover {format_number(total_count)} top {category_label.lower()} "
        "YouTube creators. Ranked by engagement quality and reach. "
        "Check each creator record for its last-synced timestamp and sync status."
    )
    return h1, lede, desc


def _render_top_pagination(
    *,
    page: int,
    total_pages: int,
    base_path: str,
) -> Div | None:
    """Minimal Prev / Next pagination for the landing pages."""
    if total_pages <= 1:
        return None

    prev_page = page - 1 if page > 1 else None
    next_page = page + 1 if page < total_pages else None

    def _link(label: str, target_page: int | None) -> A:
        if target_page is None:
            return A(
                label,
                cls=(
                    "px-4 py-2 rounded-md text-sm font-medium "
                    "text-muted-foreground/50 cursor-not-allowed border border-border"
                ),
                aria_disabled="true",
            )
        href = base_path if target_page == 1 else f"{base_path}?page={target_page}"
        return A(
            label,
            href=href,
            cls=(
                "px-4 py-2 rounded-md text-sm font-medium border border-border "
                "hover:bg-accent transition-colors no-underline text-foreground"
            ),
        )

    return Div(
        _link("← Previous", prev_page),
        Span(
            f"Page {page} of {total_pages}",
            cls="text-sm text-muted-foreground",
        ),
        _link("Next →", next_page),
        cls="flex items-center justify-between gap-4 mt-12 max-w-2xl mx-auto",
    )


def render_creators_top_page(
    *,
    creators: list[dict],
    category_slug: str | None,
    category_label: str | None,
    total_count: int,
    page: int,
    page_size: int,
    made_for_kids_only: bool = False,
) -> Div:
    """Editorial landing-page renderer for ``/creators/top`` and category variants.

    Note: The outer Titled() / NavComponent wrapping is done by main.py so the
    nav and footer stay consistent. SEO ``<head>`` tags (canonical, OG, JSON-LD)
    are emitted via ``creators_top_head()`` which main.py inserts into hdrs.
    """
    base_path = "/creators/top" if category_slug is None else f"/creators/top/{category_slug}"
    h1, lede, _ = _top_intro_copy(
        category_label, total_count, made_for_kids_only=made_for_kids_only
    )
    total_pages = max(1, (total_count + page_size - 1) // page_size) if total_count else 1

    # Hero: gradient H1 + mono eyebrow + lede — matches the StaticPage rhythm
    # without dragging in the full helper (we need a grid below, not prose).
    if made_for_kids_only:
        eyebrow = "Made for Kids"
    else:
        eyebrow = (
            "High Engagement" if category_label is None else f"High Engagement · {category_label}"
        )
    hero = Div(
        Div(
            Span(
                eyebrow.upper(),
                cls=(
                    "inline-block text-xs font-mono font-medium tracking-[0.18em] "
                    "text-muted-foreground mb-4"
                ),
            ),
            H1(
                h1,
                cls=(
                    "text-4xl sm:text-5xl lg:text-6xl font-bold tracking-tight text-foreground mb-6"
                ),
            ),
            P(
                lede,
                cls="text-lg sm:text-xl text-muted-foreground leading-relaxed max-w-3xl",
            ),
            P(
                CREATOR_FRESHNESS_POLICY,
                cls="text-sm text-muted-foreground leading-relaxed max-w-3xl mt-4",
            ),
            Div(cls="h-px w-24 bg-primary/40 mt-10"),
            cls="max-w-4xl",
        ),
        cls="py-16 sm:py-20 lg:py-24",
    )

    if not creators:
        body = Div(
            P(
                "No creators found in this slice yet. Check back as the catalogue grows.",
                cls="text-muted-foreground text-center py-16",
            ),
            cls="max-w-2xl mx-auto",
        )
    else:
        # Reuse the standard 3-up grid + creator card so this page stays
        # visually consistent with /creators. No favourites context here —
        # these pages render the same to authenticated and anonymous users.
        body_content = [
            _render_creators_grid(creators, favourite_ids=None),
            _render_top_pagination(
                page=page,
                total_pages=total_pages,
                base_path=base_path,
            ),
        ]
        if not made_for_kids_only:
            body_content.append(_render_top_drill_in_cta(category_label=category_label))
        body = Div(*body_content)

    kids_list_link = (
        Div(
            A(
                "Browse Top Made for Kids Creators →",
                href="/creators/top/made-for-kids",
                cls="text-sm font-medium text-primary hover:underline no-underline",
            ),
            A(
                "Browse Global Top Channels →",
                href="/lists/global",
                cls="text-sm font-medium text-primary hover:underline no-underline",
            ),
            cls="flex flex-wrap gap-x-6 gap-y-2 mb-8",
        )
        if category_slug is None
        else None
    )

    return Container(
        hero,
        kids_list_link,
        body,
        cls=ContainerT.xl,
    )


def _render_top_drill_in_cta(*, category_label: str | None) -> Div:
    """Reciprocal link back into the /creators research tool.

    Closes the discovery → research loop: a user who's browsed the curated
    A+ cut can drill into the full filter UI with the same constraints
    pre-applied. Encoded with ``quote`` because ``A+`` contains a reserved
    character.
    """
    params = {"grade": "A+"}
    if category_label is not None:
        params["category"] = category_label
    href = f"/creators?{urlencode(params)}"

    label = (
        "Explore high-engagement creators on /creators"
        if category_label is None
        else f"Explore high-engagement {category_label} creators on /creators"
    )

    return Div(
        Div(
            Span(
                "OR DIG DEEPER",
                cls=("block text-[10px] font-mono tracking-[0.22em] text-muted-foreground/70 mb-2"),
            ),
            P(
                "Want to combine this filter with country, language, or growth filters? "
                "Open the same set in the search tool — sortable, paginated, exportable.",
                cls="text-sm text-muted-foreground leading-relaxed",
            ),
            A(
                label + " →",
                href=href,
                cls=(
                    "inline-flex items-center mt-4 text-sm font-medium "
                    "text-primary hover:underline no-underline"
                ),
            ),
            cls="max-w-2xl",
        ),
        cls="mt-16 pt-10 border-t border-border/60",
    )


def creators_top_page_title(
    category_label: str | None,
    *,
    made_for_kids_only: bool = False,
) -> str:
    """Single source for the ``<title>`` and visible chrome title.

    Used by both ``creators_top_head`` (for ``<title>`` + OG) and ``main.py``
    (for ``Titled(...)``) so the two can never drift.
    """
    if made_for_kids_only:
        return "Top Made for Kids YouTube Creators — ViralVibes"
    if category_label is None:
        return "Top YouTube Creators — ViralVibes"
    return f"Top {category_label} YouTube Creators — ViralVibes"


def creators_top_head(
    *,
    category_slug: str | None,
    category_label: str | None,
    total_count: int,
    creators: list | None = None,
    made_for_kids_only: bool = False,
) -> tuple:
    """Return ``<head>`` tags for the top-creators landing page.

    Returned as a tuple so main.py can splat them next to the existing
    NavComponent wrapping: ``Titled(title, Container(...), *head_tags)``.

    When ``creators`` is supplied an ``ItemList`` JSON-LD block is appended
    so Google can produce rich snippets for the ranked list.
    """
    base_path = "/creators/top" if category_slug is None else f"/creators/top/{category_slug}"
    _, _, meta_desc = _top_intro_copy(
        category_label, total_count, made_for_kids_only=made_for_kids_only
    )
    page_title = creators_top_page_title(category_label, made_for_kids_only=made_for_kids_only)

    if category_slug is None:
        crumb_items: list[tuple[str, str | None]] = [
            ("Home", "/"),
            ("Top Creators", None),
        ]
    else:
        crumb_label = "Made for Kids" if made_for_kids_only else category_label or category_slug
        crumb_items = [
            ("Home", "/"),
            ("Top Creators", "/creators/top"),
            (crumb_label, None),
        ]

    tags: list = [
        Canonical(base_path),
        MetaDescription(meta_desc),
        *OgTags(title=page_title, description=meta_desc, path=base_path),
        BreadcrumbList(crumb_items),
    ]

    if creators:
        items = [
            (c.get("channel_name") or "", f"/creator/{c['id']}") for c in creators if c.get("id")
        ]
        if items:
            tags.append(ItemListJsonLd(name=page_title, description=meta_desc, items=items))

    return tuple(tags)


# =============================================================================
# /creators/like/{handle} — embedding-based lookalike landing pages
# =============================================================================
# Programmatic SEO surface backed by the `creator_peers` table. Each page is
# anonymous-friendly, shows ≤20 similar creators (in similarity order), and
# offers a free CSV download with verified business contacts inline.


def _lookalike_seed_handle(seed: dict) -> str:
    """Best-effort @handle for display ("MrBeast" → "@mrbeast")."""
    raw = (seed.get("custom_url") or "").strip().lstrip("@")
    return f"@{raw}" if raw else (seed.get("channel_name") or "this creator")


def _format_contact_summary(contact_count: int, peer_count: int) -> str:
    """Numeric badge copy for the hero — "12 of 20 with verified contacts"."""
    if not peer_count:
        return ""
    if not contact_count:
        return "Contacts being extracted — check back soon."
    if contact_count == peer_count:
        return f"All {peer_count} have verified business contacts."
    return f"{contact_count} of {peer_count} have verified business contacts."


def _render_lookalike_contact_strip(peer: dict) -> Div | None:
    """Thin contact bar shown under each peer card.

    Only renders when the peer actually has at least one extractable signal.
    Designed to be visually subordinate to the card itself — the card is the
    creator, the strip is the data attached to them.
    """
    email = peer.get("extracted_email")
    website = peer.get("extracted_website")
    instagram = peer.get("extracted_instagram")
    x_url = peer.get("extracted_x")

    if not any((email, website, instagram, x_url)):
        return None

    chips: list = []
    if email:
        chips.append(
            A(
                "📩 ",
                Span(email, cls="font-mono text-xs"),
                href=f"mailto:{email}",
                cls=(
                    "inline-flex items-center gap-1 px-2 py-1 rounded-md "
                    "bg-primary/[0.06] text-primary text-xs font-medium "
                    "hover:bg-primary/10 transition-colors no-underline truncate max-w-full"
                ),
            )
        )
    if website:
        chips.append(
            A(
                "🔗 Website",
                href=website,
                target="_blank",
                rel="nofollow noopener",
                cls=(
                    "inline-flex items-center gap-1 px-2 py-1 rounded-md "
                    "bg-accent/40 text-foreground/80 text-xs font-medium "
                    "hover:bg-accent transition-colors no-underline"
                ),
            )
        )
    if instagram:
        chips.append(
            A(
                "Instagram",
                href=instagram,
                target="_blank",
                rel="nofollow noopener",
                cls=(
                    "inline-flex items-center px-2 py-1 rounded-md "
                    "bg-accent/40 text-foreground/80 text-xs font-medium "
                    "hover:bg-accent transition-colors no-underline"
                ),
            )
        )
    if x_url:
        chips.append(
            A(
                "X",
                href=x_url,
                target="_blank",
                rel="nofollow noopener",
                cls=(
                    "inline-flex items-center px-2 py-1 rounded-md "
                    "bg-accent/40 text-foreground/80 text-xs font-medium "
                    "hover:bg-accent transition-colors no-underline"
                ),
            )
        )

    return Div(
        *chips,
        cls="flex flex-wrap gap-1.5 mt-2 px-1",
    )


def _render_lookalike_grid(peers: list[dict]) -> Div:
    """3-up grid: each cell wraps the standard creator card + contact strip.

    Re-uses ``_render_creator_card`` so spacing, hover, and dark-mode tokens
    match the rest of the discovery surfaces. The strip is a sibling, never
    nested inside the card's anchor.
    """
    # Inject _rank so the standard card shows a sane "#N" badge per peer
    # (peer order is similarity-ranked; rank 1 = closest).
    cells = []
    for i, p in enumerate(peers, start=1):
        peer_with_rank = {**p, "_rank": str(i)}
        cells.append(
            Div(
                _render_creator_card(peer_with_rank, is_favourited=False),
                _render_lookalike_contact_strip(p),
                cls="flex flex-col",
            )
        )
    return Div(
        *cells,
        cls="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-5",
    )


def render_creators_like_page(
    *,
    seed: dict,
    peers: list[dict],
    contact_count: int,
) -> Div:
    """Editorial layout for ``/creators/like/{handle}``.

    Layout
    ------
    * Hero — gradient H1 ("Creators like @handle"), eyebrow, lede with
      contact-count badge, accent rule.
    * Action bar — CSV download (anonymous-friendly) + breadcrumb back
      to the seed creator's profile.
    * 3-up grid of similarity-ordered peers, each with a contact strip.
    * Footer CTA — link into ``/creators`` filter UI for deeper research.
    """
    handle = _lookalike_seed_handle(seed)
    seed_name = seed.get("channel_name") or handle
    seed_id = seed.get("id") or ""
    peer_count = len(peers)
    summary = _format_contact_summary(contact_count, peer_count)

    hero = Div(
        Div(
            Span(
                "LOOKALIKE LIST",
                cls=(
                    "inline-block text-xs font-mono font-medium tracking-[0.18em] "
                    "text-muted-foreground mb-4"
                ),
            ),
            H1(
                Span("Creators like ", cls="text-foreground/70"),
                Span(
                    seed_name,
                    cls=(
                        "bg-gradient-to-r from-foreground to-foreground/70 "
                        "bg-clip-text text-transparent"
                    ),
                ),
                cls="text-4xl sm:text-5xl lg:text-6xl font-bold tracking-tight mb-6",
            ),
            P(
                f"{peer_count} channels ranked by audience-overlap similarity to {handle}. ",
                Span(summary, cls="font-medium text-foreground") if summary else None,
                cls="text-lg sm:text-xl text-muted-foreground leading-relaxed max-w-3xl",
            ),
            Div(cls="h-px w-24 bg-primary/40 mt-10"),
            cls="max-w-4xl",
        ),
        cls="py-16 sm:py-20 lg:py-24",
    )

    action_bar = Div(
        A(
            "← Back to ",
            Span(handle, cls="font-medium"),
            href=f"/creator/{seed_id}",
            cls=(
                "inline-flex items-center text-sm text-muted-foreground "
                "hover:text-foreground transition-colors no-underline"
            ),
        ),
        (
            A(
                "⬇ Export contacts (CSV)",
                href=f"/creators/like/{seed.get('custom_url', '').lstrip('@').lower() or handle.lstrip('@')}/export",
                cls=(
                    "inline-flex items-center px-4 py-2 rounded-md text-sm font-medium "
                    "bg-primary text-primary-foreground hover:bg-primary/90 "
                    "transition-colors no-underline shadow-sm"
                ),
            )
            if contact_count > 0
            else Span(
                "CSV export will be available once contacts are extracted",
                cls="text-sm text-muted-foreground italic",
            )
        ),
        cls="flex items-center justify-between gap-4 mb-8 flex-wrap",
    )

    grid = _render_lookalike_grid(peers)

    footer_cta = Div(
        Div(
            Span(
                "OR DIG DEEPER",
                cls=("block text-[10px] font-mono tracking-[0.22em] text-muted-foreground/70 mb-2"),
            ),
            P(
                f"Want to filter {handle}-style creators by country, growth, "
                "or category? Open the full search to combine signals.",
                cls="text-sm text-muted-foreground leading-relaxed",
            ),
            A(
                "Open the creator search →",
                href="/creators",
                cls=(
                    "inline-flex items-center mt-4 text-sm font-medium "
                    "text-primary hover:underline no-underline"
                ),
            ),
            cls="max-w-2xl",
        ),
        cls="mt-16 pt-10 border-t border-border/60",
    )

    return Container(
        hero,
        action_bar,
        grid,
        footer_cta,
        cls=ContainerT.xl,
    )


def creators_like_page_title(seed: dict) -> str:
    """Single source for the ``<title>`` and visible chrome title."""
    name = seed.get("channel_name") or _lookalike_seed_handle(seed)
    return f"Creators like {name} — ViralVibes"


def creators_like_head(*, seed: dict, peer_count: int, contact_count: int) -> tuple:
    """Return ``<head>`` tags for the lookalike landing page."""
    handle = (seed.get("custom_url") or "").lstrip("@").lower()
    path = f"/creators/like/{handle}" if handle else "/creators"
    title = creators_like_page_title(seed)
    name = seed.get("channel_name") or _lookalike_seed_handle(seed)

    if contact_count:
        desc = (
            f"{peer_count} creators similar to {name} on YouTube — ranked by "
            f"audience overlap. {contact_count} include verified business "
            "contacts. Free CSV download."
        )
    else:
        desc = (
            f"{peer_count} YouTube channels similar to {name}, ranked by "
            "audience overlap. Updated as new creators are discovered."
        )

    return (
        Canonical(path),
        MetaDescription(desc),
        *OgTags(title=title, description=desc, path=path),
    )
