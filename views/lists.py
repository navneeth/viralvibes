"""
Creator Lists view — curated, pre-filtered creator rankings.
Each tab is a different lens on the creators database.
"""

import logging
import json
import pycountry
from fasthtml.common import *
from monsterui.all import *
from urllib.parse import quote, urlencode

from constants import CREATOR_FRESHNESS_POLICY
from utils import format_number, safe_get_value, slugify
from utils.creator_metrics import (
    get_country_flag,
    get_country_name,
    get_language_emoji,
    get_language_name,
    format_channel_age,
)
from services.rankings import ranking_category_search_terms
from views.creators import get_topic_category_emoji

logger = logging.getLogger(__name__)


def _login_href(return_url: str = "/lists") -> str:
    return f"/login?{urlencode({'return_url': return_url})}"


def _render_lists_editors_rail() -> "Div":
    """Mount point for EditorsShortlistRail on /lists.

    Lazy-imported + defensively wrapped so a rail-side failure (or a slow
    counts probe during a Supabase blip) can never take down the page.
    """
    try:
        from components.editors_shortlist import EditorsShortlistRail
        from routes.creators import get_aplus_category_counts

        return EditorsShortlistRail(
            counts=get_aplus_category_counts(),
            headline="Start with the Shortlist",
            subhead="High engagement creators — the curated cut behind every list below.",
        )
    except Exception:  # pragma: no cover — never block /lists
        logger.exception("Editors' Shortlist rail failed to render on /lists")
        return Div()


# ─────────────────────────────────────────────────────────────────────────────
# Helper wrappers
# ─────────────────────────────────────────────────────────────────────────────


def get_country_flag_emoji(country_code: str) -> str:
    """Get flag emoji for country code, fallback to 🌐 if not found."""
    flag = get_country_flag(country_code)
    return flag if flag else "🌐"


def _unslugify(slug: str) -> str:
    """Convert a URL slug back to a space-separated search term / display name."""
    return slug.replace("-", " ")


# ─────────────────────────────────────────────────────────────────────────────
# Tab definitions
# Each entry: (id, label, icon, description, coming_soon)
# ─────────────────────────────────────────────────────────────────────────────
LISTS_TABS = [
    (
        "top-rated",
        "Top Rated",
        "star",
        "Creators with the highest quality scores — consistent upload cadence, strong engagement, and growing audiences.",
        False,
    ),
    (
        "global",
        "Most Subscribed",
        "users",
        "All browseable creators ranked by subscriber count. Choose a top 50, 100, or 500 window.",
        False,
    ),
    (
        "most-active",
        "Most Active",
        "zap",
        "Average gap across up to 50 recent uploads. Channels must have uploaded within the past 90 days.",
        False,
    ),
    (
        "by-country",
        "By Country",
        "globe",
        "Browse creators grouped by their home country. Discover regional talent around the world.",
        False,
    ),
    (
        "by-category",
        "By Category",
        "grid",
        "Explore creators grouped by topic/niche. Find channels in specific content categories.",
        False,
    ),
    (
        "by-language",
        "By Language",
        "languages",
        "Browse creators grouped by their primary content language. Discover talent across linguistic communities.",
        False,
    ),
    (
        "rising",
        "Rising Stars",
        "trending-up",
        "Channels with at least 50,000 subscribers, ranked by measured growth over a 30-day-or-longer baseline.",
        False,
    ),
    (
        "veterans",
        "Veterans",
        "award",
        "Channels that have been publishing for 10+ years. Proven, durable creators.",
        False,
    ),
    (
        "new-channels",
        "New Channels",
        "sparkles",
        "Channels created in the last year. Early-stage creators to watch.",
        False,
    ),
    (
        "niche-heatmap",
        "Niche Heat Map",
        "flame",
        "Aggregate momentum across all tracked niches. Spot which categories are surging or cooling.",
        False,
    ),
]


# ─────────────────────────────────────────────────────────────────────────────
# Creator Row Component (reusable)
# ─────────────────────────────────────────────────────────────────────────────


def _creator_row(
    creator: dict,
    rank: int,
    show_growth: bool = False,
    show_activity: bool = False,
    show_recent_cadence: bool = False,
):
    """
    Renders a single creator row for list views.

    Args:
        creator: Creator dict with stats
        rank: Ranking position (1-based)
        show_growth: If True, shows 30-day growth instead of total views
        show_activity: If True, shows monthly uploads instead of total views
        show_recent_cadence: If True, shows the average interval between recent uploads

    Returns:
        Div with creator row layout
    """
    channel_name = safe_get_value(creator, "channel_name", "Unknown Creator")
    channel_url = safe_get_value(creator, "channel_url", "#")
    custom_url = safe_get_value(creator, "custom_url", "")
    thumbnail_url = safe_get_value(creator, "channel_thumbnail_url", "")
    current_subs = safe_get_value(creator, "current_subscribers", 0)
    current_views = safe_get_value(creator, "current_view_count", 0)
    current_videos = safe_get_value(creator, "current_video_count", 0)
    country_code = safe_get_value(creator, "country_code", "")
    # DB column is `default_language`; the historical `language` key silently
    # defaulted to "en" for every row because that column does not exist.
    language = safe_get_value(creator, "default_language", "en")
    subs_change = safe_get_value(creator, "subscribers_change_30d", 0)
    monthly_uploads = safe_get_value(creator, "monthly_uploads", 0)

    # The database rate uses the completed baseline and normalizes longer windows.
    growth_rate = 0
    if show_growth:
        try:
            growth_rate = float(safe_get_value(creator, "growth_rate_30d", 0) or 0)
        except (TypeError, ValueError):
            growth_rate = 0

    # Determine what metric to show in stats column
    if show_growth:
        stat_value = f"{growth_rate:+.1f}%"
        baseline = safe_get_value(creator, "baseline_subscribers")
        window_days = safe_get_value(creator, "growth_window_days")
        try:
            window_label = f"{float(window_days):g}d"
            stat_label = (
                f"+{format_number(subs_change)} over {window_label} · "
                f"base {format_number(baseline)}"
            )
        except (TypeError, ValueError):
            stat_label = "completed baseline unavailable"
    elif show_recent_cadence:
        interval_days = safe_get_value(creator, "avg_days_between_uploads", None)
        try:
            interval_days = float(interval_days)
        except (TypeError, ValueError):
            interval_days = 0
        if interval_days <= 0.01:
            stat_value = "—"
        elif interval_days < 1:
            stat_value = f"~{round(interval_days * 24 * 60)} min"
        else:
            stat_value = f"~{interval_days:.1f} days"
        stat_label = "average gap"
    elif show_activity:
        stat_value = f"{monthly_uploads:.1f}/mo" if monthly_uploads else "—"
        stat_label = "uploads"
    else:
        stat_value = format_number(current_views)
        stat_label = "views"

    return Div(
        # Rank number
        Div(
            Span(str(rank), cls="text-sm font-bold text-muted-foreground"),
            cls="w-8 shrink-0 text-center",
        ),
        # Avatar
        Div(
            Img(
                src=thumbnail_url or "/static/favicon.jpeg",
                alt=channel_name,
                cls="size-10 rounded-full object-cover",
            ),
            cls="shrink-0",
        ),
        # Name + handle
        Div(
            A(
                channel_name,
                href=(
                    f"/creator/{safe_get_value(creator, 'id', '')}"
                    if safe_get_value(creator, "id")
                    else channel_url
                ),
                cls="text-sm font-semibold text-foreground hover:underline line-clamp-1",
            ),
            Div(
                Span(
                    custom_url or channel_name[:20],
                    cls="text-xs text-muted-foreground",
                ),
                # Country + language badges (inline)
                (
                    Span(
                        f"{get_country_flag(country_code)} {get_language_emoji(language)}",
                        cls="text-xs ml-1",
                        title=f"{country_code} · {get_language_name(language)}",
                    )
                    if country_code or language != "en"
                    else None
                ),
                cls="flex items-center gap-1",
            ),
            Span(
                f"{format_number(current_subs)} subscribers",
                cls="text-xs text-muted-foreground",
            ),
            cls="flex-1 min-w-0 flex flex-col",
        ),
        # Metric column (views/growth/activity)
        Div(
            Div(
                Span(stat_value, cls="text-sm font-medium text-foreground"),
                Span(
                    stat_label,
                    cls=(
                        "text-xs text-muted-foreground whitespace-normal break-words max-w-40"
                        if show_growth
                        else "text-xs text-muted-foreground"
                    ),
                ),
                cls="flex flex-col items-end",
            ),
            cls=(
                "shrink-0 w-40 text-right"
                if show_growth
                else "hidden md:block shrink-0 w-24 text-right"
            ),
        ),
        cls="flex items-center gap-3 p-3 rounded-xl border border-border bg-background hover:bg-accent transition-colors",
    )


def _creator_mini_row(creator: dict, rank: int):
    """
    Compact creator row for grouped sections (by country/category).
    Shows less info to fit 5 per group.

    Args:
        creator: Creator dict with stats
        rank: Ranking position within group (1-based)

    Returns:
        Div with compact creator row layout
    """
    channel_name = safe_get_value(creator, "channel_name", "Unknown Creator")
    channel_url = safe_get_value(creator, "channel_url", "#")
    creator_id = safe_get_value(creator, "id", "")
    thumbnail_url = safe_get_value(creator, "channel_thumbnail_url", "")
    current_subs = safe_get_value(creator, "current_subscribers", 0)

    profile_href = f"/creator/{creator_id}" if creator_id else channel_url

    return Div(
        # Rank
        Span(
            str(rank),
            cls="text-xs font-bold text-muted-foreground w-4 shrink-0 text-center",
        ),
        # Avatar (smaller)
        Img(
            src=thumbnail_url or "/static/favicon.jpeg",
            alt=channel_name,
            cls="size-8 rounded-full object-cover shrink-0",
        ),
        # Name
        A(
            channel_name,
            href=profile_href,
            cls="text-sm font-medium text-foreground hover:underline line-clamp-1 flex-1 min-w-0",
        ),
        # Subscribers
        Span(
            format_number(current_subs),
            cls="text-xs font-semibold text-muted-foreground shrink-0 hidden sm:inline",
        ),
        cls="flex items-center gap-2 p-2 rounded-lg border border-border bg-background hover:bg-accent transition-colors",
    )


# ─────────────────────────────────────────────────────────────────────────────
# List Heart Button — save/unsave a list to the user dashboard
# ─────────────────────────────────────────────────────────────────────────────


def _list_heart_btn(
    list_key: str,
    list_label: str,
    list_url: str,
    is_fav: bool,
    *,
    authenticated: bool = False,
):
    """
    Heart toggle button that bookmarks/unbookmarks a curated list.

    Authenticated users see a clickable heart that toggles via HTMX POST.
    Unauthenticated users see a greyed-out heart that links to login.

    The POST response is this same component with the new is_fav state, so
    hx-swap=outerHTML replaces the entire form in-place.
    """
    btn_id = f"heart-{list_key.replace(':', '-').replace(' ', '-')}"
    icon_cls = "size-4 " + (
        "fill-red-500 text-red-500" if is_fav else "text-gray-300 group-hover:text-red-400"
    )
    if not authenticated:
        return A(
            UkIcon("heart", cls="size-4 text-gray-200"),
            id=btn_id,
            href=_login_href(list_url or "/lists"),
            title="Sign in with Google to save lists to your dashboard",
            cls="inline-flex items-center p-1",
        )
    return Form(
        Input(type="hidden", name="list_key", value=list_key),
        Input(type="hidden", name="list_label", value=list_label),
        Input(type="hidden", name="list_url", value=list_url),
        Button(
            UkIcon("heart", cls=icon_cls),
            type="submit",
            title="Remove from dashboard" if is_fav else "Save to dashboard",
            cls="inline-flex items-center p-1 rounded hover:bg-gray-100 transition-colors group",
        ),
        id=btn_id,
        hx_post="/me/favourite-list",
        hx_swap="outerHTML",
        hx_target=f"#{btn_id}",
        cls="inline m-0 p-0",
    )


# ─────────────────────────────────────────────────────────────────────────────
# Group card builders (country / category) — used by both initial render
# and HTMX load-more partials
# ─────────────────────────────────────────────────────────────────────────────


def _country_group_card(
    country_data: dict,
    fav_keys: frozenset = frozenset(),
    authenticated: bool = False,
) -> Div:
    """Render a single country group card with its top creators."""
    country_code = country_data["country_code"]
    count = country_data["count"]
    creators = country_data["creators"]

    country_name = get_country_name(country_code)
    list_key = f"country:{country_code}"
    list_label = f"{get_country_flag(country_code) or '🌍'} {country_name}"
    list_url = f"/lists/country/{country_code}"

    return Div(
        # Header: flag + name + creator count + heart
        Div(
            A(
                Span(get_country_flag(country_code), cls="text-2xl shrink-0"),
                Div(
                    H3(
                        country_name,
                        cls="text-base font-bold text-foreground leading-tight",
                    ),
                    Span(country_code, cls="text-xs text-muted-foreground font-mono"),
                    cls="flex flex-col min-w-0",
                ),
                Span(
                    f"{format_number(count)} creators →",
                    cls="ml-auto shrink-0 text-xs font-medium text-primary",
                ),
                href=list_url,
                cls="flex items-center gap-2 hover:opacity-75 transition-opacity flex-1 min-w-0",
            ),
            _list_heart_btn(
                list_key, list_label, list_url, list_key in fav_keys, authenticated=authenticated
            ),
            cls="flex items-center gap-2",
        ),
        (
            Div(
                *[_creator_mini_row(c, rank=i + 1) for i, c in enumerate(creators)],
                cls="space-y-2 mt-3",
            )
            if creators
            else P("No creators yet", cls="text-xs text-muted-foreground mt-2")
        ),
        cls="p-4 rounded-xl border border-border bg-background hover:border-primary/40 transition-colors",
    )


def _category_group_card(
    category_data: dict,
    fav_keys: frozenset = frozenset(),
    authenticated: bool = False,
) -> Div:
    """Render a single category group card with its top creators."""
    category = category_data["category"]
    count = category_data["count"]
    creators = category_data["creators"]

    emoji = get_topic_category_emoji(category)
    # Strip any Wikipedia URL prefix that may slip through
    display_name = category.split("/")[-1].strip() if "/" in category else category
    # Title-case for readability
    display_name = display_name.title() if display_name == display_name.lower() else display_name

    list_key = f"category:{display_name}"
    list_label = f"{emoji} {display_name}"
    list_url = f"/lists/category/{slugify(display_name)}"

    return Div(
        # Header: emoji + name + creator count + heart
        Div(
            A(
                Span(emoji, cls="text-2xl shrink-0"),
                Span(
                    display_name,
                    cls="text-base font-bold text-foreground leading-tight flex-1 min-w-0",
                ),
                Span(
                    f"{format_number(count)} creators →",
                    cls="ml-auto shrink-0 text-xs font-medium text-primary",
                ),
                href=list_url,
                cls="flex items-center gap-2 hover:opacity-75 transition-opacity flex-1 min-w-0",
            ),
            _list_heart_btn(
                list_key, list_label, list_url, list_key in fav_keys, authenticated=authenticated
            ),
            cls="flex items-center gap-2",
        ),
        (
            Div(
                *[_creator_mini_row(c, rank=i + 1) for i, c in enumerate(creators)],
                cls="space-y-2 mt-3",
            )
            if creators
            else P("No creators yet", cls="text-xs text-muted-foreground mt-2")
        ),
        cls="p-4 rounded-xl border border-border bg-background hover:border-primary/40 transition-colors",
    )


def _language_group_card(
    language_data: dict,
    fav_keys: frozenset = frozenset(),
    authenticated: bool = False,
) -> Div:
    """Render a single language group card with its top creators."""
    language_code = language_data["language_code"]
    count = language_data["count"]
    creators = language_data["creators"]

    language_name = get_language_name(language_code)
    emoji = get_language_emoji(language_code)

    list_key = f"language:{language_code.lower()}"
    list_label = f"{emoji} {language_name}"
    list_url = f"/lists/language/{language_code.lower()}"

    return Div(
        # Header: emoji + name + creator count + heart
        Div(
            A(
                Span(emoji, cls="text-2xl shrink-0"),
                Div(
                    H3(
                        language_name,
                        cls="text-base font-bold text-foreground leading-tight",
                    ),
                    Span(language_code.upper(), cls="text-xs text-muted-foreground font-mono"),
                    cls="flex flex-col min-w-0",
                ),
                Span(
                    f"{format_number(count)} creators →",
                    cls="ml-auto shrink-0 text-xs font-medium text-primary",
                ),
                href=list_url,
                cls="flex items-center gap-2 hover:opacity-75 transition-opacity flex-1 min-w-0",
            ),
            _list_heart_btn(
                list_key, list_label, list_url, list_key in fav_keys, authenticated=authenticated
            ),
            cls="flex items-center gap-2",
        ),
        (
            Div(
                *[_creator_mini_row(c, rank=i + 1) for i, c in enumerate(creators)],
                cls="space-y-2 mt-3",
            )
            if creators
            else P("No creators yet", cls="text-xs text-muted-foreground mt-2")
        ),
        cls="p-4 rounded-xl border border-border bg-background hover:border-primary/40 transition-colors",
    )


def _load_more_button(
    url: str,
    target_id: str,
    next_offset: int,
    label: str,
    *,
    oob: bool = False,
    total: int = 0,
) -> Div:
    """
    HTMX "Show more" button that appends the next batch into *target_id*.
    Uses hx-get + hx-swap=beforeend so existing cards stay in place.

    Args:
        oob: When True, sets hx-swap-oob="true" so HTMX replaces this
             element out-of-band.  Pass oob=True when this button is part of
             a load-more partial response (so it swaps itself in place).
        total: When non-zero, forwarded as &total=N in the URL so the
               partial handler can skip re-running get_lists_meta().
    """
    href = f"{url}?offset={next_offset}"
    if total:
        href += f"&total={total}"

    return Div(
        Button(
            UkIcon("chevrons-down", cls="size-4"),
            label,
            hx_get=href,
            hx_target=f"#{target_id}",
            hx_swap="beforeend",
            hx_indicator=f"#{target_id}-spinner",
            hx_disabled_elt="this",
            cls="flex items-center gap-2 text-sm font-medium px-4 py-2 rounded-lg border border-border bg-background hover:bg-accent transition-colors",
        ),
        Span(id=f"{target_id}-spinner", cls="htmx-indicator"),
        id=f"{target_id}-load-more",
        hx_swap_oob="true" if oob else None,
        cls="flex justify-center mt-4",
    )


def _page_based_load_more_button(
    endpoint_url: str,
    section_type: str,
    page: int,
    total_pages: int | None = None,
    has_more: bool | None = None,
) -> Div:
    """
    HTMX "Load More" button for page-based detail views.

    Generates a button that fetches the next page and appends rows to a list,
    or an empty out-of-band placeholder when at the last page.

    Args:
        endpoint_url: Full URL with {section_type} (e.g., "/lists/country/US/more")
        section_type: List type used for IDs (country/category/language/ranking).
        page: Current page number (1-based)
        total_pages: Total number of pages for count-based pagination.
        has_more: Whether another page exists when totals are not available.

    Returns:
        Div with load-more button or empty OOB placeholder
    """
    list_id = f"{section_type}-creators-list"
    btn_id = f"{section_type}-load-more-btn"

    show_button = has_more if has_more is not None else page < (total_pages or 1)
    return (
        Div(
            Button(
                "Load More",
                hx_get=f"{endpoint_url}?page={page + 1}",
                hx_target=f"#{list_id}",
                hx_swap="beforeend",
                cls="w-full px-4 py-2 rounded-lg border border-border bg-background hover:bg-accent transition-colors",
            ),
            id=btn_id,
            hx_swap_oob="true",
            cls="mt-8 text-center",
        )
        if show_button
        else Div(id=btn_id, hx_swap_oob="true")
    )


# ─────────────────────────────────────────────────────────────────────────────
# Tab Content Renderers
# ─────────────────────────────────────────────────────────────────────────────


def _render_top_rated_content(
    creators: list[dict],
    description: str,
    fav_keys: frozenset = frozenset(),
    authenticated: bool = False,
) -> Div:
    """Renders Top Rated tab with quality-sorted creators."""
    if not creators:
        return _placeholder_content(description, coming_soon=False)

    return Div(
        # Description + count + heart
        DivFullySpaced(
            P(description, cls="text-sm text-muted-foreground max-w-xl"),
            Div(
                Span(
                    f"{len(creators)} creators",
                    cls="text-sm font-medium text-foreground",
                ),
                _list_heart_btn(
                    "top-rated",
                    "🏆 Top Rated",
                    "/lists?tab=top-rated",
                    "top-rated" in fav_keys,
                    authenticated=authenticated,
                ),
                cls="shrink-0 hidden sm:flex items-center gap-2",
            ),
            cls="mb-6 gap-4 flex-col sm:flex-row items-start sm:items-center",
        ),
        # Creator rows
        Div(
            *[_creator_row(creator, rank=i + 1) for i, creator in enumerate(creators)],
            cls="space-y-3",
        ),
        cls="min-h-64",
    )


def _render_global_top_content(
    creators: list[dict],
    description: str,
    *,
    selected_size: int,
    page: int,
    page_size: int,
    has_next: bool,
    cursor_history: list[list[int | str]] | None = None,
    degraded: bool = False,
    fav_keys: frozenset = frozenset(),
    authenticated: bool = False,
    base_path: str = "/lists",
) -> Div:
    """Render a subscriber-ranked slice of the complete browseable population."""
    start_rank = (page - 1) * page_size + 1
    end_rank = start_rank + len(creators) - 1
    cursor_history = cursor_history or []

    def _page_href(target_page: int, history: list[list[int | str]]) -> str:
        params = {"size": str(selected_size), "page": str(target_page)}
        if base_path == "/lists":
            params["tab"] = "global"
        if history:
            params["cursors"] = json.dumps(history, separators=(",", ":"))
        return f"{base_path}?{urlencode(params)}"

    next_history = list(cursor_history)
    if creators and has_next:
        try:
            next_history.append(
                [int(creators[-1].get("current_subscribers") or 0), str(creators[-1]["id"])]
            )
        except (KeyError, TypeError, ValueError):
            has_next = False

    return Div(
        DivFullySpaced(
            P(description, cls="text-sm text-muted-foreground max-w-xl"),
            Div(
                Form(
                    (
                        Input(type="hidden", name="tab", value="global")
                        if base_path == "/lists"
                        else None
                    ),
                    Label(
                        "Top ",
                        Select(
                            *[
                                Option(
                                    str(size),
                                    value=str(size),
                                    selected=size == selected_size,
                                )
                                for size in (50, 100, 500)
                            ],
                            name="size",
                            cls="rounded-md border border-border bg-background px-2 py-1.5 text-sm",
                        ),
                        cls="flex items-center gap-2 text-sm text-muted-foreground",
                    ),
                    Button(
                        "Apply",
                        type="submit",
                        cls="rounded-md border border-border px-3 py-1.5 text-sm font-medium hover:bg-accent",
                    ),
                    action=base_path,
                    method="get",
                    cls="flex items-center gap-2",
                ),
                _list_heart_btn(
                    "global",
                    "Most Subscribed",
                    f"{base_path}?tab=global" if base_path == "/lists" else base_path,
                    "global" in fav_keys,
                    authenticated=authenticated,
                ),
                cls="flex items-center gap-3",
            ),
            cls="mb-6 gap-4 flex-col sm:flex-row items-start sm:items-center",
        ),
        (
            Div(
                UkIcon("alert-circle", cls="size-6 text-muted-foreground"),
                P(
                    "We couldn't load the subscriber ranking right now. Please try again.",
                    cls="text-sm text-muted-foreground",
                ),
                cls="mt-6 py-12 flex items-center justify-center gap-3",
            )
            if degraded
            else Div(
                P(
                    (
                        f"Showing ranks {start_rank}–{end_rank} within the top {selected_size}."
                        if creators
                        else f"No eligible creators are available in the top {selected_size} yet."
                    ),
                    cls="text-xs text-muted-foreground mb-3",
                ),
                (
                    Div(
                        *[
                            _creator_row(creator, rank=start_rank + i)
                            for i, creator in enumerate(creators)
                        ],
                        cls="space-y-3",
                    )
                    if creators
                    else _empty_detail_state("No creators are available for this ranking yet.")
                ),
            )
        ),
        (
            Div(
                (
                    A(
                        "Previous",
                        href=_page_href(page - 1, cursor_history[:-1]),
                        cls="text-sm font-medium text-primary hover:underline",
                    )
                    if page > 1
                    else Span("Previous", cls="text-sm text-muted-foreground/50")
                ),
                Span(f"Page {page}", cls="text-sm text-muted-foreground"),
                (
                    A(
                        "Next",
                        href=_page_href(page + 1, next_history),
                        cls="text-sm font-medium text-primary hover:underline",
                    )
                    if has_next
                    else Span("Next", cls="text-sm text-muted-foreground/50")
                ),
                cls="flex items-center justify-between max-w-2xl mt-6",
            )
            if page > 1 or has_next
            else None
        ),
        cls="min-h-64",
    )


def render_global_top_page(
    creators: list[dict],
    *,
    selected_size: int,
    page: int,
    page_size: int,
    has_next: bool,
    cursor_history: list[list[int | str]] | None = None,
    degraded: bool = False,
    fav_keys: frozenset = frozenset(),
    authenticated: bool = False,
) -> Div:
    """Render the canonical, independently paginated Global Top page."""
    description = LISTS_TABS[1][3]
    return Div(
        H1("Global Top YouTube Channels", cls="text-3xl font-bold text-foreground pt-8"),
        P(CREATOR_FRESHNESS_POLICY, cls="text-sm text-muted-foreground mt-3 mb-6"),
        _render_global_top_content(
            creators,
            description,
            selected_size=selected_size,
            page=page,
            page_size=page_size,
            has_next=has_next,
            cursor_history=cursor_history,
            degraded=degraded,
            fav_keys=fav_keys,
            authenticated=authenticated,
            base_path="/lists/global",
        ),
    )


def _render_most_active_content(
    creators: list[dict],
    description: str,
    fav_keys: frozenset = frozenset(),
    authenticated: bool = False,
) -> Div:
    """Renders Most Active tab with upload frequency."""
    if not creators:
        return _placeholder_content(description, coming_soon=False)

    return Div(
        DivFullySpaced(
            P(description, cls="text-sm text-muted-foreground max-w-xl"),
            Div(
                Span(
                    f"{len(creators)} creators",
                    cls="text-sm font-medium text-foreground",
                ),
                _list_heart_btn(
                    "most-active",
                    "⚡ Most Active",
                    "/lists?tab=most-active",
                    "most-active" in fav_keys,
                    authenticated=authenticated,
                ),
                cls="shrink-0 hidden sm:flex items-center gap-2",
            ),
            cls="mb-6 gap-4 flex-col sm:flex-row items-start sm:items-center",
        ),
        Div(
            *[
                _creator_row(creator, rank=i + 1, show_recent_cadence=True)
                for i, creator in enumerate(creators)
            ],
            cls="space-y-3",
        ),
        cls="min-h-64",
    )


def _render_by_country_content(
    country_rankings: list[dict],
    description: str,
    total_countries: int = 0,
    fav_keys: frozenset = frozenset(),
    authenticated: bool = False,
) -> Div:
    """
    Renders By Country tab with grouped country sections.

    Shows the initial batch of country cards plus a dynamic load-more button
    when more countries exist in the database.

    Args:
        country_rankings: First page of {country_code, count, creators} dicts
        description: Tab description text
        total_countries: Total distinct countries in DB (for load-more badge)
    """
    if not country_rankings:
        return _placeholder_content(description, coming_soon=False)

    shown = len(country_rankings)
    has_more = total_countries > shown

    return Div(
        DivFullySpaced(
            P(description, cls="text-sm text-muted-foreground max-w-xl"),
            Div(
                A(
                    (f"{total_countries} countries" if total_countries else f"{shown} countries"),
                    href="/lists/countries",
                    cls="text-sm font-medium text-primary hover:underline no-underline",
                    title="Explore all countries",
                ),
                cls="shrink-0 hidden sm:block",
            ),
            cls="mb-6 gap-4 flex-col sm:flex-row items-start sm:items-center",
        ),
        # Country cards grid — HTMX load-more appends into this div
        Div(
            *[
                _country_group_card(c, fav_keys=fav_keys, authenticated=authenticated)
                for c in country_rankings
            ],
            id="country-groups-grid",
            cls="grid grid-cols-1 md:grid-cols-2 gap-4",
        ),
        # Load-more button (only shown when more exist)
        (
            _load_more_button(
                url="/lists/more-countries",
                target_id="country-groups-grid",
                next_offset=shown,
                label=f"Show more countries ({total_countries - shown} remaining)",
                total=total_countries,
            )
            if has_more
            else None
        ),
        cls="min-h-64",
    )


def _render_by_category_content(
    category_rankings: list[dict],
    description: str,
    total_categories: int = 0,
    fav_keys: frozenset = frozenset(),
    authenticated: bool = False,
) -> Div:
    """
    Renders By Category tab with grouped category sections.

    Shows the initial batch of category cards plus a dynamic load-more button
    when more categories exist in the database.

    Args:
        category_rankings: First page of {category, count, creators} dicts
        description: Tab description text
        total_categories: Total distinct categories in DB (for load-more badge)
    """
    if not category_rankings:
        return _placeholder_content(description, coming_soon=False)

    shown = len(category_rankings)
    has_more = total_categories > shown

    return Div(
        DivFullySpaced(
            P(description, cls="text-sm text-muted-foreground max-w-xl"),
            Div(
                A(
                    (
                        f"{total_categories} categories"
                        if total_categories
                        else f"{shown} categories"
                    ),
                    href="/lists/categories",
                    cls="text-sm font-medium text-primary hover:underline no-underline",
                    title="Explore all categories",
                ),
                cls="shrink-0 hidden sm:block",
            ),
            cls="mb-6 gap-4 flex-col sm:flex-row items-start sm:items-center",
        ),
        # Category cards grid — HTMX load-more appends into this div
        Div(
            *[
                _category_group_card(c, fav_keys=fav_keys, authenticated=authenticated)
                for c in category_rankings
            ],
            id="category-groups-grid",
            cls="grid grid-cols-1 md:grid-cols-2 gap-4",
        ),
        # Load-more button (only shown when more exist)
        (
            _load_more_button(
                url="/lists/more-categories",
                target_id="category-groups-grid",
                next_offset=shown,
                label=f"Show more categories ({total_categories - shown} remaining)",
                total=total_categories,
            )
            if has_more
            else None
        ),
        cls="min-h-64",
    )


def _render_by_language_content(
    language_rankings: list[dict],
    description: str,
    total_languages: int = 0,
    fav_keys: frozenset = frozenset(),
    authenticated: bool = False,
) -> Div:
    """
    Renders By Language tab with grouped language sections.

    Shows the initial batch of language cards plus a dynamic load-more button
    when more languages exist in the database.

    Args:
        language_rankings: First page of {language_code, count, creators} dicts
        description: Tab description text
        total_languages: Total distinct languages in DB (for load-more badge)
    """
    if not language_rankings:
        return _placeholder_content(description, coming_soon=False)

    shown = len(language_rankings)
    has_more = total_languages > shown

    return Div(
        DivFullySpaced(
            P(description, cls="text-sm text-muted-foreground max-w-xl"),
            Div(
                A(
                    (f"{total_languages} languages" if total_languages else f"{shown} languages"),
                    href="/lists/languages",
                    cls="text-sm font-medium text-primary hover:underline no-underline",
                    title="Explore all languages",
                ),
                cls="shrink-0 hidden sm:block",
            ),
            cls="mb-6 gap-4 flex-col sm:flex-row items-start sm:items-center",
        ),
        # Language cards grid — HTMX load-more appends into this div
        Div(
            *[
                _language_group_card(c, fav_keys=fav_keys, authenticated=authenticated)
                for c in language_rankings
            ],
            id="language-groups-grid",
            cls="grid grid-cols-1 md:grid-cols-2 gap-4",
        ),
        # Load-more button (only shown when more exist)
        (
            _load_more_button(
                url="/lists/more-languages",
                target_id="language-groups-grid",
                next_offset=shown,
                label=f"Show more languages ({total_languages - shown} remaining)",
                total=total_languages,
            )
            if has_more
            else None
        ),
        cls="min-h-64",
    )


def _render_rising_content(
    creators: list[dict],
    description: str,
    fav_keys: frozenset = frozenset(),
    authenticated: bool = False,
    favorite_url: str = "/lists?tab=rising",
    show_description: bool = True,
) -> Div:
    """Renders Rising Stars tab with growth metrics."""
    if not creators:
        return _placeholder_content(description, coming_soon=False)

    return Div(
        DivFullySpaced(
            (
                P(description, cls="text-sm text-muted-foreground max-w-xl")
                if show_description
                else None
            ),
            Div(
                Span(
                    f"{len(creators)} creators",
                    cls="text-sm font-medium text-foreground",
                ),
                _list_heart_btn(
                    "rising",
                    "🚀 Rising Stars",
                    favorite_url,
                    "rising" in fav_keys,
                    authenticated=authenticated,
                ),
                cls="shrink-0 hidden sm:flex items-center gap-2",
            ),
            cls="mb-6 gap-4 flex-col sm:flex-row items-start sm:items-center",
        ),
        Div(
            *[
                _creator_row(creator, rank=i + 1, show_growth=True)
                for i, creator in enumerate(creators)
            ],
            cls="space-y-3",
        ),
        cls="min-h-64",
    )


def _rising_unavailable_content() -> Div:
    return Div(
        P(
            "Rising Stars is temporarily unavailable. Please try again later.",
            cls="text-sm text-muted-foreground",
        ),
        cls="min-h-64",
    )


def render_rising_stars_page(
    creators: list[dict],
    *,
    fav_keys: frozenset = frozenset(),
    authenticated: bool = False,
    degraded: bool = False,
) -> Div:
    """Render the dedicated, signed-out-accessible Rising Stars ranking."""
    description = LISTS_TABS[6][3]
    return Div(
        H1(
            "Rising Stars: Fastest-Growing YouTube Channels",
            cls="text-3xl font-bold text-foreground pt-8",
        ),
        P(
            "Ranked by subscriber growth normalized to 30 days from a measured baseline "
            "at least 30 days old. Eligible channels have at least 50,000 subscribers.",
            cls="text-sm text-muted-foreground max-w-2xl mt-2 mb-6",
        ),
        (
            _rising_unavailable_content()
            if degraded
            else _render_rising_content(
                creators,
                description,
                fav_keys=fav_keys,
                authenticated=authenticated,
                favorite_url="/lists/rising-stars",
                show_description=False,
            )
        ),
    )


def _render_simple_creator_list(
    creators: list[dict],
    description: str,
    tab_id: str,
    heart_label: str,
    fav_keys: frozenset = frozenset(),
    authenticated: bool = False,
    show_growth: bool = False,
    show_activity: bool = False,
) -> Div:
    """
    Shared layout for tabs that render a flat ranked list of creators.

    Handles the empty-state, header bar (description + count + heart button),
    and creator rows. Tab-specific render functions delegate here so the
    structure stays consistent and isn't duplicated.
    """
    if not creators:
        return _placeholder_content(description, coming_soon=False)

    return Div(
        DivFullySpaced(
            P(description, cls="text-sm text-muted-foreground max-w-xl"),
            Div(
                Span(
                    f"{len(creators)} creators",
                    cls="text-sm font-medium text-foreground",
                ),
                _list_heart_btn(
                    tab_id,
                    heart_label,
                    f"/lists?tab={tab_id}",
                    tab_id in fav_keys,
                    authenticated=authenticated,
                ),
                cls="shrink-0 hidden sm:flex items-center gap-2",
            ),
            cls="mb-6 gap-4 flex-col sm:flex-row items-start sm:items-center",
        ),
        Div(
            *[
                _creator_row(
                    creator, rank=i + 1, show_growth=show_growth, show_activity=show_activity
                )
                for i, creator in enumerate(creators)
            ],
            cls="space-y-3",
        ),
        cls="min-h-64",
    )


def _render_veterans_content(
    creators: list[dict],
    description: str,
    fav_keys: frozenset = frozenset(),
    authenticated: bool = False,
) -> Div:
    """Renders Veterans tab with channel age."""
    return _render_simple_creator_list(
        creators,
        description,
        tab_id="veterans",
        heart_label="🏅 Veterans",
        fav_keys=fav_keys,
        authenticated=authenticated,
    )


def _render_new_channels_content(
    creators: list[dict],
    description: str,
    fav_keys: frozenset = frozenset(),
    authenticated: bool = False,
) -> Div:
    """Renders New Channels tab — channels created within the last year."""
    return _render_simple_creator_list(
        creators,
        description,
        tab_id="new-channels",
        heart_label="✨ New Channels",
        fav_keys=fav_keys,
        authenticated=authenticated,
        show_activity=True,
    )


def _placeholder_content(description: str, coming_soon: bool = False):
    """Renders the placeholder body for a single tab panel."""

    if coming_soon:
        return Div(
            Div(
                UkIcon("clock", cls="size-10 text-muted-foreground mb-3"),
                H3("Coming Soon", cls="text-lg font-semibold text-foreground mb-1"),
                P(
                    description,
                    cls="text-sm text-muted-foreground max-w-sm text-center",
                ),
                cls="flex flex-col items-center justify-center py-20 px-6",
            ),
            cls="min-h-64",
        )

    return Div(
        # Top bar — filter hint + count placeholder
        DivFullySpaced(
            P(
                description,
                cls="text-sm text-muted-foreground max-w-xl",
            ),
            Div(
                Span("— creators", cls="text-sm font-medium text-foreground"),
                cls="shrink-0 hidden sm:block",
            ),
            cls="mb-6 gap-4 flex-col sm:flex-row items-start sm:items-center",
        ),
        # Skeleton rows — 8 placeholder cards
        Div(
            *[_skeleton_row(i) for i in range(8)],
            cls="space-y-3",
        ),
        cls="min-h-64",
    )


def _skeleton_row(index: int):
    """A single animated skeleton placeholder for a creator row."""
    # Stagger opacity slightly so they don't pulse in perfect unison
    opacity = (
        "opacity-100" if index % 3 == 0 else ("opacity-80" if index % 3 == 1 else "opacity-60")
    )
    return Div(
        # Rank number
        Div(
            Span(str(index + 1), cls="text-sm font-bold text-muted-foreground"),
            cls="w-8 shrink-0 text-center",
        ),
        # Avatar skeleton
        Div(cls="size-10 rounded-full bg-muted animate-pulse shrink-0"),
        # Name + meta skeletons
        Div(
            Div(cls="h-4 bg-muted animate-pulse rounded w-36 mb-1.5"),
            Div(cls="h-3 bg-muted animate-pulse rounded w-24"),
            cls="flex-1 min-w-0",
        ),
        # Stats skeletons (hidden on small screens)
        Div(
            Div(cls="h-4 bg-muted animate-pulse rounded w-16"),
            cls="hidden sm:block shrink-0",
        ),
        Div(
            Div(cls="h-4 bg-muted animate-pulse rounded w-12"),
            cls="hidden md:block shrink-0",
        ),
        # Grade badge skeleton
        Div(cls="h-6 bg-muted animate-pulse rounded-full w-8 shrink-0"),
        cls=f"flex items-center gap-3 p-3 rounded-xl border border-border bg-background {opacity}",
    )


def _tab_li(tab_id: str, label: str, icon: str, is_active: bool, badge: str = ""):
    """Renders a single tab <li> with icon + label and optional count badge."""
    active_cls = "uk-active" if is_active else ""
    return Li(
        A(
            UkIcon(icon, cls="size-4 shrink-0"),
            Span(label, cls="hidden sm:inline"),
            Span(label[0], cls="sm:hidden font-medium"),  # Initial on mobile
            # Live count badge (e.g. "24" countries)
            (
                Span(
                    badge,
                    cls="hidden sm:inline text-xs font-semibold bg-muted text-muted-foreground px-1.5 py-0.5 rounded-full ml-0.5",
                )
                if badge
                else None
            ),
            href="#",
            cls="flex items-center gap-1.5 text-sm font-medium",
        ),
        cls=active_cls,
    )


# ─────────────────────────────────────────────────────────────────────────────
# HTMX Partial Renderers — called by routes/lists.py partial handlers
# ─────────────────────────────────────────────────────────────────────────────


def render_more_countries(
    groups: list[dict],
    next_offset: int,
    has_more: bool,
    total: int = 0,
    fav_keys: frozenset = frozenset(),
    authenticated: bool = False,
) -> FT:
    """
    HTMX partial response for load-more countries.

    Returns:
        - New country group cards (appended into #country-groups-grid by hx-swap=beforeend)
        - An oob-swap to replace the old load-more button div
    """
    cards = [_country_group_card(g, fav_keys=fav_keys, authenticated=authenticated) for g in groups]

    # Build the replacement load-more element; oob=True makes the element
    # carry hx-swap-oob itself so no extra wrapper div is needed.
    new_button = (
        _load_more_button(
            url="/lists/more-countries",
            target_id="country-groups-grid",
            next_offset=next_offset,
            label="Show more countries",
            oob=True,
            total=total,
        )
        if has_more
        else Div(id="country-groups-grid-load-more", hx_swap_oob="true")  # clears the button
    )

    return (*cards, new_button)


def render_more_categories(
    groups: list[dict],
    next_offset: int,
    has_more: bool,
    total: int = 0,
    fav_keys: frozenset = frozenset(),
    authenticated: bool = False,
) -> FT:
    """
    HTMX partial response for load-more categories.

    Returns:
        - New category group cards (appended into #category-groups-grid)
        - An oob-swap to replace the old load-more button div
    """
    cards = [
        _category_group_card(g, fav_keys=fav_keys, authenticated=authenticated) for g in groups
    ]

    new_button = (
        _load_more_button(
            url="/lists/more-categories",
            target_id="category-groups-grid",
            next_offset=next_offset,
            label="Show more categories",
            oob=True,
            total=total,
        )
        if has_more
        else Div(id="category-groups-grid-load-more", hx_swap_oob="true")  # clears the button
    )

    return (*cards, new_button)


def render_more_languages(
    groups: list[dict],
    next_offset: int,
    has_more: bool,
    total: int = 0,
    fav_keys: frozenset = frozenset(),
    authenticated: bool = False,
) -> FT:
    """
    HTMX partial response for load-more languages.

    Returns:
        - New language group cards (appended into #language-groups-grid by hx-swap=beforeend)
        - An oob-swap to replace the old load-more button div
    """
    cards = [
        _language_group_card(g, fav_keys=fav_keys, authenticated=authenticated) for g in groups
    ]

    new_button = (
        _load_more_button(
            url="/lists/more-languages",
            target_id="language-groups-grid",
            next_offset=next_offset,
            label="Show more languages",
            oob=True,
            total=total,
        )
        if has_more
        else Div(id="language-groups-grid-load-more", hx_swap_oob="true")  # clears the button
    )

    return (*cards, new_button)


def render_lists_page(
    active_tab: str = "top-rated",
    tab_data: dict = None,
    fav_keys: frozenset = frozenset(),
    authenticated: bool = False,
) -> FT:
    """
    Renders the full /lists page with tabbed creator list navigation.
    Tabs use UIkit's switcher for zero-JS panel switching.

    Args:
        active_tab: Currently active tab ID
        tab_data: Dict with data for each tab type, including total_countries
                  and total_categories counts for dynamic badges + load-more
    """
    if tab_data is None:
        tab_data = {}

    total_countries = tab_data.get("total_countries", 0)
    total_categories = tab_data.get("total_categories", 0)
    total_languages = tab_data.get("total_languages", 0)

    # Dynamic badges driven by live DB counts
    tab_badges: dict[str, str] = {}
    if total_countries:
        tab_badges["by-country"] = str(total_countries)
    if total_categories:
        tab_badges["by-category"] = str(total_categories)
    if total_languages:
        tab_badges["by-language"] = str(total_languages)

    tab_items = []
    panel_items = []

    # Normalize active_tab to a known tab id; fall back to the first tab if invalid.
    valid_tab_ids = [tab_id for tab_id, *_ in LISTS_TABS]
    normalized_active_tab = active_tab if active_tab in valid_tab_ids else valid_tab_ids[0]

    for i, (tab_id, label, icon, description, coming_soon) in enumerate(LISTS_TABS):
        is_active = tab_id == normalized_active_tab
        badge = tab_badges.get(tab_id, "")
        tab_items.append(_tab_li(tab_id, label, icon, is_active, badge=badge))

        # Render appropriate content based on tab type
        if coming_soon:
            panel_items.append(Li(_placeholder_content(description, coming_soon=True)))
        elif tab_id == "top-rated":
            creators = tab_data.get("top_rated", [])
            panel_items.append(
                Li(_render_top_rated_content(creators, description, fav_keys, authenticated))
            )
        elif tab_id == "global":
            panel_items.append(
                Li(
                    _render_global_top_content(
                        tab_data.get("global_top", []),
                        description,
                        selected_size=tab_data.get("global_top_size", 50),
                        page=tab_data.get("global_top_page", 1),
                        page_size=tab_data.get("global_top_page_size", 50),
                        has_next=tab_data.get("global_top_has_next", False),
                        cursor_history=tab_data.get("global_top_cursor_history", []),
                        degraded=tab_data.get("global_top_degraded", False),
                        fav_keys=fav_keys,
                        authenticated=authenticated,
                    )
                )
            )
        elif tab_id == "most-active":
            creators = tab_data.get("most_active", [])
            panel_items.append(
                Li(_render_most_active_content(creators, description, fav_keys, authenticated))
            )
        elif tab_id == "by-country":
            country_rankings = tab_data.get("country_rankings", [])
            panel_items.append(
                Li(
                    _render_by_country_content(
                        country_rankings,
                        description,
                        total_countries=total_countries,
                        fav_keys=fav_keys,
                        authenticated=authenticated,
                    )
                )
            )
        elif tab_id == "by-category":
            category_rankings = tab_data.get("category_rankings", [])
            panel_items.append(
                Li(
                    _render_by_category_content(
                        category_rankings,
                        description,
                        total_categories=total_categories,
                        fav_keys=fav_keys,
                        authenticated=authenticated,
                    )
                )
            )
        elif tab_id == "by-language":
            language_rankings = tab_data.get("language_rankings", [])
            panel_items.append(
                Li(
                    _render_by_language_content(
                        language_rankings,
                        description,
                        total_languages=total_languages,
                        fav_keys=fav_keys,
                        authenticated=authenticated,
                    )
                )
            )
        elif tab_id == "rising":
            creators = tab_data.get("rising", [])
            panel_items.append(
                Li(
                    _rising_unavailable_content()
                    if tab_data.get("rising_degraded")
                    else _render_rising_content(creators, description, fav_keys, authenticated)
                )
            )
        elif tab_id == "veterans":
            creators = tab_data.get("veterans", [])
            panel_items.append(
                Li(_render_veterans_content(creators, description, fav_keys, authenticated))
            )
        elif tab_id == "new-channels":
            creators = tab_data.get("new_channels", [])
            panel_items.append(
                Li(_render_new_channels_content(creators, description, fav_keys, authenticated))
            )
        elif tab_id == "niche-heatmap":
            panel_items.append(Li(render_niche_heatmap_tab(tab_data.get("heatmap", []))))
        else:
            panel_items.append(Li(_placeholder_content(description, coming_soon=False)))

    return Div(
        # ── Page header ────────────────────────────────────────────────────────
        Div(
            H1(
                "Creator Lists",
                cls="text-2xl sm:text-3xl font-bold text-foreground",
            ),
            P(
                "Curated rankings of YouTube creators across different dimensions.",
                cls="text-muted-foreground mt-1 text-sm sm:text-base",
            ),
            P(CREATOR_FRESHNESS_POLICY, cls="text-sm text-muted-foreground mt-3"),
            cls="mb-6 pt-6",
        ),
        # ── Featured free tool ─────────────────────────────────────────────────
        A(
            Div(
                Span(
                    "FREE CREATOR TOOL",
                    cls="text-xs font-semibold uppercase tracking-[0.16em] text-red-600",
                ),
                H2(
                    "Check YouTube monetization readiness",
                    cls="text-lg font-bold text-foreground mt-1",
                ),
                P(
                    "Paste a channel URL or handle to review public YPP thresholds.",
                    cls="text-sm text-muted-foreground mt-1",
                ),
                cls="flex-1",
            ),
            Span("Open checker →", cls="text-sm font-semibold text-red-600 shrink-0"),
            href="/tools/youtube-monetization-checker",
            cls="flex items-center justify-between gap-4 rounded-lg border border-border bg-card px-5 py-4 no-underline mb-6 hover:border-red-300",
        ),
        # ── Editors' Shortlist rail ────────────────────────────────────────────
        # Surfaces the A+ tier landing pages so curated lists remain one click
        # away from the broader directory below. Lazy-imported + try/except so
        # a rail-side failure can never take down /lists.
        _render_lists_editors_rail(),
        # ── Tab bar (horizontally scrollable on mobile) ────────────────────────
        Div(
            TabContainer(
                *tab_items,
                uk_switcher="connect: #lists-panels; animation: uk-animation-fade",
                alt=True,
                cls="flex-nowrap overflow-x-auto",
            ),
            cls="overflow-x-auto -mx-4 px-4 sm:mx-0 sm:px-0",
        ),
        # ── Tab panels ─────────────────────────────────────────────────────────
        Ul(
            *panel_items,
            id="lists-panels",
            cls="uk-switcher mt-6",
        ),
        cls="max-w-4xl mx-auto px-4 pb-16",
    )


# ─────────────────────────────────────────────────────────────────────────────
# Detail Page Shared Helpers
# ─────────────────────────────────────────────────────────────────────────────


def _empty_detail_state(message: str) -> Div:
    """Empty-state body for detail pages when no creators are found."""
    return Div(
        UkIcon("users", cls="size-10 text-muted-foreground mb-3"),
        P(message, cls="text-sm text-muted-foreground"),
        cls="mt-6 py-16 flex flex-col items-center justify-center text-center",
    )


def _country_load_error_state(country_code: str, page: int = 1) -> Div:
    """Show a retryable error instead of presenting a failed country query as empty."""
    query = f"?page={page}" if page > 1 else ""
    return Div(
        UkIcon("alert-circle", cls="size-10 text-muted-foreground mb-3"),
        P("We couldn't load this country list right now.", cls="text-sm text-muted-foreground"),
        A(
            "Try again",
            href=f"/lists/country/{country_code.lower()}{query}",
            cls="mt-3 text-sm text-primary hover:underline",
        ),
        cls="mt-6 py-16 flex flex-col items-center justify-center text-center",
    )


# ─────────────────────────────────────────────────────────────────────────────
# Country Detail Page View
# ─────────────────────────────────────────────────────────────────────────────


def render_country_detail_page(
    country_code: str,
    creators: list[dict],
    page: int = 1,
    total_pages: int = 1,
    total_count: int = 0,
    page_size: int = 20,
    degraded: bool = False,
) -> Div:
    """
    Render the detailed country-wise creator rankings page.

    Shows all creators from a specific country with pagination support.

    Args:
        country_code: ISO 3166-1 alpha-2 country code
        creators: List of creator dicts for this page
        page: Current page number (1-based)
        total_pages: Total number of pages
        total_count: Planned estimate, reconciled with the returned page when possible
        page_size: Number of creators per page (must match the route limit)

    Returns:
        Div component with full detail page
    """
    country_name = get_country_name(country_code)
    country_flag = get_country_flag(country_code) or "🌍"

    # Pagination info
    start_rank = (page - 1) * page_size + 1
    end_rank = min(page * page_size, total_count)

    if degraded and not creators:
        creator_list_content = _country_load_error_state(country_code, page)
    else:
        creator_list_content = Div(
            (
                P(
                    "Some list details may be temporarily unavailable. Refresh to try again.",
                    cls="text-sm text-amber-700 dark:text-amber-300 mb-4",
                )
                if degraded
                else None
            ),
            (
                P(
                    f"Showing {format_number(start_rank)}–{format_number(end_rank)} of about {format_number(total_count)} creators",
                    cls="text-sm text-muted-foreground mb-6",
                )
                if total_count and creators
                else (
                    _empty_detail_state("No more creators on this page.")
                    if page > 1 and not creators
                    else None
                )
            ),
            Div(
                *[_creator_row(creator, rank=start_rank + i) for i, creator in enumerate(creators)],
                id="country-creators-list",
                cls="space-y-3",
            ),
            cls="mt-6",
        )
        if not degraded and not total_count:
            creator_list_content = _empty_detail_state(f"No creators from {country_name} yet.")

    return Div(
        # ── Page header ────────────────────────────────────────────────────
        Div(
            Div(
                Span(country_flag, cls="text-5xl mr-4"),
                Div(
                    H1(
                        country_name,
                        cls="text-3xl sm:text-4xl font-bold text-foreground",
                    ),
                    P(
                        (
                            f"Creator count temporarily unavailable for {country_name}"
                            if degraded
                            else f"About {format_number(total_count)} creators from {country_name}"
                        ),
                        cls="text-muted-foreground mt-1",
                    ),
                    cls="flex-1",
                ),
                cls="flex items-center gap-2 mb-6",
            ),
            # Back button
            A(
                "← Back to Lists",
                href="/lists?tab=by-country",
                cls="inline-block text-sm text-primary hover:underline",
            ),
            A(
                "Check sponsor rates",
                href="/sponsor-rates",
                cls="inline-block ml-4 text-sm text-primary hover:underline",
            ),
            cls="pt-6 pb-4 border-b border-border",
        ),
        # ── Country methodology note ───────────────────────────────────────
        Div(
            H2(
                "How to read this list",
                cls="text-base font-semibold text-foreground mb-2",
            ),
            P(
                '"Country" means the country associated with a channel in YouTube\'s '
                "channel data. YouTube's Studio setting is labeled ‘Country of residence.’ ",
                A(
                    "See YouTube's channel data",
                    href="https://developers.google.com/youtube/data/reference/rest/v3/channels",
                    target="_blank",
                    rel="noopener noreferrer",
                    cls="underline underline-offset-2",
                ),
                " and ",
                A(
                    "channel settings",
                    href="https://support.google.com/youtube/answer/2976814?hl=en",
                    target="_blank",
                    rel="noopener noreferrer",
                    cls="underline underline-offset-2",
                ),
                ".",
                cls="mb-3",
            ),
            P(
                "This list groups channels by that channel field, not by where their "
                "viewers live. YouTube reports audience geographies separately in ",
                A(
                    "YouTube Analytics",
                    href="https://support.google.com/youtube/answer/9314416?hl=en",
                    target="_blank",
                    rel="noopener noreferrer",
                    cls="underline underline-offset-2",
                ),
                ".",
                cls="mb-3",
            ),
            P(
                "Channels without a country value aren't included. This list is ranked "
                "by subscriber count among channels with a reported country. Channel "
                "statistics reflect our latest data sync and may be out of date."
            ),
            cls="mt-5 rounded-lg border border-border bg-muted/30 p-4 sm:p-5 "
            "text-sm leading-relaxed text-muted-foreground",
        ),
        # ── Creator list ───────────────────────────────────────────────────
        creator_list_content,
        # ── Load-more pagination ───────────────────────────────────────────
        (
            Div(
                Button(
                    "Load More Creators",
                    hx_get=f"/lists/country/{country_code.lower()}/more?page={page + 1}",
                    hx_target="#country-creators-list",
                    hx_swap="beforeend",
                    cls="w-full px-4 py-2 rounded-lg border border-border bg-background hover:bg-accent transition-colors",
                ),
                id="country-load-more-btn",
                cls="mt-8 text-center",
            )
            if page < total_pages
            else None
        ),
        cls="max-w-4xl mx-auto px-4 pb-16",
    )


def render_country_creators_rows(
    country_code: str,
    creators: list[dict],
    page: int = 1,
    total_pages: int = 1,
    total_count: int = 0,
    page_size: int = 20,
    degraded: bool = False,
) -> tuple:
    """
    Render just the creator rows for the HTMX load-more endpoint.

    This is used by the /lists/country/{country_code}/more endpoint
    to return new creator rows without page headers/footers.

    Args:
        country_code: ISO 3166-1 alpha-2 country code
        creators: List of creator dicts for this page
        page: Current page number (1-based)
        total_pages: Total number of pages
        total_count: Total creator count (unused here, for signature consistency)
        page_size: Number of creators per page (must match the route limit)

    Returns:
        Tuple of creator row components and load-more button
    """
    start_rank = (page - 1) * page_size + 1
    rows = [_creator_row(creator, rank=start_rank + i) for i, creator in enumerate(creators)]
    if degraded and creators:
        button_update = _page_based_load_more_button(
            endpoint_url=f"/lists/country/{country_code.lower()}/more",
            section_type="country",
            page=page,
            total_pages=total_pages,
        )
        return (*rows, button_update)
    if degraded:
        return (_country_load_error_state(country_code, page),)
    next_btn = _page_based_load_more_button(
        endpoint_url=f"/lists/country/{country_code}/more",
        section_type="country",
        page=page,
        total_pages=total_pages,
    )
    return (*rows, next_btn)


# ─────────────────────────────────────────────────────────────────────────────
# Category Detail Page View
# ─────────────────────────────────────────────────────────────────────────────


def render_category_detail_page(
    category_slug: str,
    creators: list[dict],
    page: int = 1,
    total_pages: int = 1,
    total_count: int = 0,
    page_size: int = 20,
    category_name: str | None = None,
) -> Div:
    """
    Render the detailed category-wise creator rankings page.

    Shows all creators in a specific topic category with pagination support.

    Args:
        category_slug: URL slug derived from the category display name
        category_name: Canonical topic category label (resolved from slug)
        creators: List of creator dicts for this page
        page: Current page number (1-based)
        total_pages: Total number of pages
        total_count: Total creator count for this category
        page_size: Number of creators per page (must match the route limit)

    Returns:
        Div component with full detail page
    """
    display_name = category_name or _unslugify(category_slug).title()
    emoji = get_topic_category_emoji(display_name)

    start_rank = (page - 1) * page_size + 1
    end_rank = min(page * page_size, total_count)

    return Div(
        # ── Page header ────────────────────────────────────────────────────
        Div(
            Div(
                Span(emoji, cls="text-5xl mr-4"),
                Div(
                    H1(
                        display_name,
                        cls="text-3xl sm:text-4xl font-bold text-foreground",
                    ),
                    P(
                        f"{format_number(total_count)} creators in {display_name}",
                        cls="text-muted-foreground mt-1",
                    ),
                    cls="flex-1",
                ),
                cls="flex items-center gap-2 mb-6",
            ),
            # Back button
            A(
                "← Back to Lists",
                href="/lists?tab=by-category",
                cls="inline-block text-sm text-primary hover:underline",
            ),
            A(
                "Check sponsor rates",
                href="/sponsor-rates",
                cls="inline-block ml-4 text-sm text-primary hover:underline",
            ),
            cls="pt-6 pb-4 border-b border-border",
        ),
        # ── Creator list ───────────────────────────────────────────────────
        (
            _empty_detail_state(f"No creators in {display_name} yet.")
            if not total_count
            else Div(
                P(
                    f"Showing {format_number(start_rank)}\u2013{format_number(end_rank)} of {format_number(total_count)} creators",
                    cls="text-sm text-muted-foreground mb-6",
                ),
                Div(
                    *[
                        _creator_row(creator, rank=start_rank + i)
                        for i, creator in enumerate(creators)
                    ],
                    id="category-creators-list",
                    cls="space-y-3",
                ),
                cls="mt-6",
            )
        ),
        # ── Load-more pagination ───────────────────────────────────────────
        (
            Div(
                Button(
                    "Load More Creators",
                    hx_get=f"/lists/category/{category_slug}/more?page={page + 1}",
                    hx_target="#category-creators-list",
                    hx_swap="beforeend",
                    cls="w-full px-4 py-2 rounded-lg border border-border bg-background hover:bg-accent transition-colors",
                ),
                id="category-load-more-btn",
                cls="mt-8 text-center",
            )
            if page < total_pages
            else None
        ),
        cls="max-w-4xl mx-auto px-4 pb-16",
    )


def render_category_creators_rows(
    category_slug: str,
    creators: list[dict],
    page: int = 1,
    total_pages: int = 1,
    total_count: int = 0,
    page_size: int = 20,
    category_name: str | None = None,
) -> tuple:
    """
    Render just the creator rows for the HTMX load-more endpoint.

    Used by /lists/category/{category_slug}/more to return creator rows
    without page headers/footers.

    Args:
        category_slug: URL slug for the category
        creators: List of creator dicts for this page
        page: Current page number (1-based)
        total_pages: Total number of pages
        total_count: Total creator count (unused here, for signature consistency)
        page_size: Number of creators per page (must match the route limit)

    Returns:
        Tuple of creator row components and load-more button
    """
    start_rank = (page - 1) * page_size + 1
    rows = [_creator_row(creator, rank=start_rank + i) for i, creator in enumerate(creators)]
    next_btn = _page_based_load_more_button(
        endpoint_url=f"/lists/category/{category_slug}/more",
        section_type="category",
        page=page,
        total_pages=total_pages,
    )
    return (*rows, next_btn)


# ─────────────────────────────────────────────────────────────────────────────
# Programmatic Ranking Detail Page View
# ─────────────────────────────────────────────────────────────────────────────


def render_ranking_detail_page(
    category_slug: str,
    country_slug: str,
    creators: list[dict],
    page: int = 1,
    has_more: bool = False,
    page_size: int = 20,
    category_name: str | None = None,
    country_code: str | None = None,
) -> Div:
    """Render a public category/country creator ranking landing page."""
    display_name = category_name or _unslugify(category_slug).title()
    country_name = (
        get_country_name(country_code) if country_code else _unslugify(country_slug).title()
    )
    emoji = get_topic_category_emoji(display_name)
    flag = get_country_flag(country_code) if country_code else ""

    start_rank = (page - 1) * page_size + 1
    end_rank = start_rank + len(creators) - 1

    return Div(
        Div(
            Div(
                Span(emoji, cls="text-5xl mr-3"),
                Span(flag or "", cls="text-5xl mr-4"),
                Div(
                    H1(
                        f"Top {display_name} YouTube Creators in {country_name}",
                        cls="text-3xl sm:text-4xl font-bold text-foreground",
                    ),
                    P(
                        f"{display_name} YouTube creators in {country_name}, ranked by subscriber count.",
                        cls="text-muted-foreground mt-1",
                    ),
                    cls="flex-1 min-w-0",
                ),
                cls="flex items-center gap-2 mb-6",
            ),
            Div(
                A(
                    "Browse category",
                    href=f"/lists/category/{category_slug}",
                    cls="text-sm text-primary hover:underline",
                ),
                Span("·", cls="text-muted-foreground"),
                A(
                    "Browse country",
                    href=f"/lists/country/{country_code.lower()}" if country_code else "/lists",
                    cls="text-sm text-primary hover:underline",
                ),
                cls="flex items-center gap-2",
            ),
            cls="pt-6 pb-4 border-b border-border",
        ),
        (
            _empty_detail_state(
                f"No {display_name} creators found on this page."
                if page > 1
                else f"No {display_name} creators in {country_name} yet."
            )
            if not creators
            else Div(
                P(
                    f"Showing creators {format_number(start_rank)}-{format_number(end_rank)}",
                    cls="text-sm text-muted-foreground mb-6",
                ),
                Div(
                    *[
                        _creator_row(creator, rank=start_rank + i)
                        for i, creator in enumerate(creators)
                    ],
                    id="ranking-creators-list",
                    cls="space-y-3",
                ),
                cls="mt-6",
            )
        ),
        (
            Div(
                Button(
                    "Load More Creators",
                    hx_get=f"/rankings/{category_slug}/{country_slug}/more?page={page + 1}",
                    hx_target="#ranking-creators-list",
                    hx_swap="beforeend",
                    cls="w-full px-4 py-2 rounded-lg border border-border bg-background hover:bg-accent transition-colors",
                ),
                id="ranking-load-more-btn",
                cls="mt-8 text-center",
            )
            if has_more
            else None
        ),
        cls="max-w-4xl mx-auto px-4 pb-16",
    )


def render_ranking_creators_rows(
    category_slug: str,
    country_slug: str,
    creators: list[dict],
    page: int = 1,
    has_more: bool = False,
    page_size: int = 20,
    category_name: str | None = None,
    country_code: str | None = None,
) -> tuple:
    """Render just creator rows for /rankings/{category}/{country}/more."""
    start_rank = (page - 1) * page_size + 1
    rows = [_creator_row(creator, rank=start_rank + i) for i, creator in enumerate(creators)]
    next_btn = _page_based_load_more_button(
        endpoint_url=f"/rankings/{category_slug}/{country_slug}/more",
        section_type="ranking",
        page=page,
        has_more=has_more,
    )
    return (*rows, next_btn)


# ─────────────────────────────────────────────────────────────────────────────
# Language Detail Page View
# ─────────────────────────────────────────────────────────────────────────────


def render_language_detail_page(
    language_code: str,
    creators: list[dict],
    page: int = 1,
    total_pages: int = 1,
    total_count: int = 0,
    page_size: int = 20,
) -> Div:
    """
    Render the detailed language-wise creator rankings page.

    Shows all creators whose primary content language matches *language_code*,
    with pagination support mirroring the country and category detail pages.

    Args:
        language_code: ISO 639-1 two-letter language code (e.g. ``"en"``, ``"ja"``).
        creators: List of creator dicts for this page.
        page: Current page number (1-based).
        total_pages: Total number of pages.
        total_count: Total creator count for this language.
        page_size: Number of creators per page (must match the route limit).

    Returns:
        Div component with full detail page.
    """
    language_name = get_language_name(language_code)
    emoji = get_language_emoji(language_code)

    start_rank = (page - 1) * page_size + 1
    end_rank = min(page * page_size, total_count)

    return Div(
        # ── Page header ──────────────────────────────────────────────────
        Div(
            Div(
                Span(emoji, cls="text-5xl mr-4"),
                Div(
                    H1(
                        language_name,
                        cls="text-3xl sm:text-4xl font-bold text-foreground",
                    ),
                    P(
                        f"{format_number(total_count)} {language_name}-language creators",
                        cls="text-muted-foreground mt-1",
                    ),
                    cls="flex-1",
                ),
                cls="flex items-center gap-2 mb-6",
            ),
            A(
                "← Back to Creators",
                href="/creators",
                cls="inline-block text-sm text-primary hover:underline",
            ),
            cls="pt-6 pb-4 border-b border-border",
        ),
        # ── Creator list ─────────────────────────────────────────────────
        (
            _empty_detail_state(f"No {language_name}-language creators yet.")
            if not total_count
            else Div(
                P(
                    f"Showing {format_number(start_rank)}\u2013{format_number(end_rank)} of {format_number(total_count)} creators",
                    cls="text-sm text-muted-foreground mb-6",
                ),
                Div(
                    *[
                        _creator_row(creator, rank=start_rank + i)
                        for i, creator in enumerate(creators)
                    ],
                    id="language-creators-list",
                    cls="space-y-3",
                ),
                cls="mt-6",
            )
        ),
        # ── Load-more pagination ─────────────────────────────────────────
        (
            Div(
                Button(
                    "Load More Creators",
                    hx_get=f"/lists/language/{language_code}/more?page={page + 1}",
                    hx_target="#language-creators-list",
                    hx_swap="beforeend",
                    cls="w-full px-4 py-2 rounded-lg border border-border bg-background hover:bg-accent transition-colors",
                ),
                id="language-load-more-btn",
                cls="mt-8 text-center",
            )
            if page < total_pages
            else None
        ),
        cls="max-w-4xl mx-auto px-4 pb-16",
    )


def render_language_creators_rows(
    language_code: str,
    creators: list[dict],
    page: int = 1,
    total_pages: int = 1,
    total_count: int = 0,
    page_size: int = 20,
) -> tuple:
    """
    Render just the creator rows for the HTMX load-more endpoint.

    Used by /lists/language/{language_code}/more to return creator rows
    without page headers/footers.

    Args:
        language_code: ISO 639-1 two-letter language code.
        creators: List of creator dicts for this page.
        page: Current page number (1-based).
        total_pages: Total number of pages.
        total_count: Total creator count (unused, for signature consistency).
        page_size: Number of creators per page (must match the route limit).

    Returns:
        Tuple of creator row components and load-more button.
    """
    start_rank = (page - 1) * page_size + 1
    rows = [_creator_row(creator, rank=start_rank + i) for i, creator in enumerate(creators)]
    next_btn = _page_based_load_more_button(
        endpoint_url=f"/lists/language/{language_code}/more",
        section_type="language",
        page=page,
        total_pages=total_pages,
    )
    return (*rows, next_btn)


# ─────────────────────────────────────────────────────────────────────────────
# Category Explorer — /lists/categories
# ─────────────────────────────────────────────────────────────────────────────


def render_categories_explorer_page(
    categories: list[tuple[str, int]],
) -> Div:
    """
    Full-page bar-chart explorer for all categories in the creator database.

    Each row is a clickable horizontal bar proportional to creator count,
    linking to the existing /lists/category/{slug} detail page.
    Client-side JS handles search filtering and sort toggling with no
    extra round-trips.

    Args:
        categories: List of (category_name, creator_count) tuples,
                    sorted by count descending (from get_top_categories_with_counts).
    """
    if not categories:
        return Div(
            P("No categories found.", cls="text-muted-foreground text-center py-16"),
        )

    # Guard against zero max_count to prevent division by zero
    max_count = max((c for _, c in categories), default=1)
    total_creators = sum(c for _, c in categories)

    # ── Header ───────────────────────────────────────────────────────
    header = Div(
        A(
            UkIcon("arrow-left", cls="w-4 h-4 mr-1.5"),
            "Back to Lists",
            href="/lists?tab=by-category",
            cls="inline-flex items-center text-sm font-medium text-muted-foreground hover:text-foreground no-underline transition-colors",
        ),
        Div(
            Div(
                UkIcon("grid", cls="w-5 h-5 text-pink-500 mr-2"),
                H1("Category Explorer", cls="text-2xl font-bold text-foreground"),
                cls="flex items-center",
            ),
            P(
                f"{len(categories)} content categories · {format_number(total_creators)} creator tags across the database",
                cls="text-sm text-muted-foreground mt-1",
            ),
            cls="mt-4 mb-6",
        ),
        cls="mb-2",
    )

    # ── Search + sort controls ─────────────────────────────────────────
    controls = Div(
        Input(
            type="search",
            id="cat-search",
            placeholder="Filter categories…",
            cls="flex-1 px-4 py-2 rounded-lg border border-border bg-background text-sm focus:outline-none focus:ring-2 focus:ring-pink-300",
            oninput="filterCategories()",
            autocomplete="off",
        ),
        Div(
            Button(
                UkIcon("arrow-down-wide-narrow", cls="w-4 h-4 mr-1"),
                "By count",
                id="sort-count-btn",
                type="button",
                onclick="sortCategories('count')",
                cls="sort-btn is-active inline-flex items-center px-3 py-2 rounded-lg text-xs font-semibold border border-border bg-background text-muted-foreground hover:bg-accent transition-colors",
            ),
            Button(
                UkIcon("arrow-down-a-z", cls="w-4 h-4 mr-1"),
                "A → Z",
                id="sort-alpha-btn",
                type="button",
                onclick="sortCategories('alpha')",
                cls="sort-btn inline-flex items-center px-3 py-2 rounded-lg text-xs font-semibold border border-border bg-background text-muted-foreground hover:bg-accent transition-colors",
            ),
            cls="flex gap-2 shrink-0",
        ),
        cls="flex gap-3 items-center mb-6",
    )

    # ── Bar rows ──────────────────────────────────────────────────────────
    # Palette cycles through 5 accent colours
    bar_colours = [
        "bg-pink-400 dark:bg-pink-500",
        "bg-violet-400 dark:bg-violet-500",
        "bg-blue-400 dark:bg-blue-500",
        "bg-emerald-400 dark:bg-emerald-500",
        "bg-amber-400 dark:bg-amber-500",
    ]

    bar_rows = []
    for i, (cat_name, count) in enumerate(categories):
        pct = round(count / max_count * 100)
        emoji = get_topic_category_emoji(cat_name)
        slug = slugify(cat_name)
        search_names = ranking_category_search_terms(cat_name)
        bar_cls = bar_colours[i % len(bar_colours)]

        bar_rows.append(
            A(
                # Label column
                Div(
                    Span(emoji, cls="text-base w-6 shrink-0 text-center"),
                    Span(
                        cat_name,
                        cls="text-sm font-medium text-foreground truncate cat-name",
                    ),
                    cls="flex items-center gap-2 w-44 sm:w-56 shrink-0",
                ),
                # Bar
                Div(
                    Div(
                        cls=f"h-full {bar_cls} rounded-r-full transition-all duration-300",
                        style=f"width:{pct}%",
                    ),
                    cls="flex-1 h-5 bg-accent rounded-full overflow-hidden",
                ),
                # Count
                Span(
                    format_number(count),
                    cls="text-xs font-semibold text-muted-foreground w-14 text-right shrink-0",
                ),
                href=f"/lists/category/{slug}",
                # data-name for JS search, data-count for JS sort
                data_name=" ".join(search_names),
                data_count=str(count),
                cls="cat-row flex items-center gap-3 px-3 py-2 rounded-lg hover:bg-accent transition-colors no-underline group",
            )
        )

    chart = Div(
        *bar_rows,
        id="cat-chart",
        cls="space-y-1",
    )

    # ── Client-side search + sort (no round-trip) ─────────────────────────
    js = Script(
        """
    function filterCategories() {
        const q = document.getElementById('cat-search').value.toLowerCase();
        document.querySelectorAll('.cat-row').forEach(row => {
            row.style.display = row.dataset.name.includes(q) ? '' : 'none';
        });
    }
    function sortCategories(mode) {
        const chart = document.getElementById('cat-chart');
        const rows  = Array.from(chart.querySelectorAll('.cat-row'));
        rows.sort((a, b) =>
            mode === 'alpha'
                ? a.dataset.name.localeCompare(b.dataset.name)
                : parseInt(b.dataset.count) - parseInt(a.dataset.count)
        );
        rows.forEach(r => chart.appendChild(r));
        document.querySelectorAll('.sort-btn').forEach(btn => btn.classList.remove('is-active'));
        document.getElementById(mode === 'alpha' ? 'sort-alpha-btn' : 'sort-count-btn')
                .classList.add('is-active');
    }
    """
    )

    style_tag = Style(
        """
.sort-btn.is-active {
    background: rgb(252 231 243);
    color: rgb(190 24 93);
    border-color: rgb(249 168 212);
}
.dark .sort-btn.is-active {
    background: rgba(131, 24, 67, 0.4);
    color: rgb(249 168 212);
    border-color: rgb(249 168 212);
}
"""
    )

    return Div(
        style_tag,
        header,
        controls,
        Card(chart, body_cls="p-4"),
        js,
        cls="max-w-3xl mx-auto px-4 py-8",
    )


def render_countries_explorer_page(
    countries: list[tuple[str, int]],
) -> Div:
    """
    Full-page bar-chart explorer for all countries in the creator database.

    Each row is a clickable horizontal bar proportional to creator count,
    with country flag emoji and 2-letter code,
    linking to the existing /lists/country/{code} detail page.
    Client-side JS handles search filtering and sort toggling with no
    extra round-trips.

    Args:
        countries: List of (country_code, creator_count) tuples,
                   sorted by count descending (from get_top_countries_with_counts).
    """
    if not countries:
        return Div(
            P("No countries found.", cls="text-muted-foreground text-center py-16"),
        )

    # Guard against zero max_count to prevent division by zero
    max_count = max((c for _, c in countries), default=1)
    total_creators = sum(c for _, c in countries)

    # ── Header ───────────────────────────────────────────────────────
    header = Div(
        A(
            UkIcon("arrow-left", cls="w-4 h-4 mr-1.5"),
            "Back to Lists",
            href="/lists?tab=by-country",
            cls="inline-flex items-center text-sm font-medium text-muted-foreground hover:text-foreground no-underline transition-colors",
        ),
        Div(
            Div(
                UkIcon("globe", cls="w-5 h-5 text-blue-500 mr-2"),
                H1("Country Explorer", cls="text-2xl font-bold text-foreground"),
                cls="flex items-center",
            ),
            P(
                f"{len(countries)} countries · {format_number(total_creators)} creators across the world",
                cls="text-sm text-muted-foreground mt-1",
            ),
            cls="mt-4 mb-6",
        ),
        cls="mb-2",
    )

    # ── Search + sort controls ─────────────────────────────────────────
    controls = Div(
        Input(
            type="search",
            id="country-search",
            placeholder="Filter countries…",
            cls="flex-1 px-4 py-2 rounded-lg border border-border bg-background text-sm focus:outline-none focus:ring-2 focus:ring-blue-300",
            oninput="filterCountries()",
            autocomplete="off",
        ),
        Div(
            Button(
                UkIcon("arrow-down-wide-narrow", cls="w-4 h-4 mr-1"),
                "By count",
                id="sort-count-btn",
                type="button",
                onclick="sortCountries('count')",
                cls="sort-btn is-active inline-flex items-center px-3 py-2 rounded-lg text-xs font-semibold border border-border bg-background text-muted-foreground hover:bg-accent transition-colors",
            ),
            Button(
                UkIcon("arrow-down-a-z", cls="w-4 h-4 mr-1"),
                "A → Z",
                id="sort-alpha-btn",
                type="button",
                onclick="sortCountries('alpha')",
                cls="sort-btn inline-flex items-center px-3 py-2 rounded-lg text-xs font-semibold border border-border bg-background text-muted-foreground hover:bg-accent transition-colors",
            ),
            cls="flex gap-2 shrink-0",
        ),
        cls="flex gap-3 items-center mb-6",
    )

    # ── Bar rows ──────────────────────────────────────────────────────────
    # Palette cycles through 5 accent colours
    bar_colours = [
        "bg-blue-400 dark:bg-blue-500",
        "bg-emerald-400 dark:bg-emerald-500",
        "bg-violet-400 dark:bg-violet-500",
        "bg-amber-400 dark:bg-amber-500",
        "bg-pink-400 dark:bg-pink-500",
    ]

    bar_rows = []
    for i, (country_code, count) in enumerate(countries):
        pct = round(count / max_count * 100)
        flag = get_country_flag_emoji(country_code)
        country_name = get_country_name(country_code)
        bar_cls = bar_colours[i % len(bar_colours)]

        bar_rows.append(
            A(
                # Label column
                Div(
                    Span(flag, cls="text-base w-6 shrink-0 text-center"),
                    Span(
                        country_code.upper(),
                        cls="text-xs font-mono font-semibold text-muted-foreground w-8 shrink-0",
                    ),
                    Span(
                        country_name,
                        cls="text-sm font-medium text-foreground truncate country-name",
                    ),
                    cls="flex items-center gap-2 w-56 sm:w-64 shrink-0",
                ),
                # Bar
                Div(
                    Div(
                        cls=f"h-full {bar_cls} rounded-r-full transition-all duration-300",
                        style=f"width:{pct}%",
                    ),
                    cls="flex-1 h-5 bg-accent rounded-full overflow-hidden",
                ),
                # Count
                Span(
                    format_number(count),
                    cls="text-xs font-semibold text-muted-foreground w-14 text-right shrink-0",
                ),
                href=f"/lists/country/{country_code.lower()}",
                # data-name for JS search, data-count for JS sort
                data_name=f"{country_code.lower()} {country_name.lower()}",
                data_count=str(count),
                cls="country-row flex items-center gap-3 px-3 py-2 rounded-lg hover:bg-accent transition-colors no-underline group",
            )
        )

    chart = Div(
        *bar_rows,
        id="country-chart",
        cls="space-y-1",
    )

    # ── Client-side search + sort (no round-trip) ─────────────────────────
    js = Script(
        """
    function filterCountries() {
        const q = document.getElementById('country-search').value.toLowerCase();
        document.querySelectorAll('.country-row').forEach(row => {
            row.style.display = row.dataset.name.includes(q) ? '' : 'none';
        });
    }
    function sortCountries(mode) {
        const chart = document.getElementById('country-chart');
        const rows  = Array.from(chart.querySelectorAll('.country-row'));
        rows.sort((a, b) =>
            mode === 'alpha'
                ? a.dataset.name.localeCompare(b.dataset.name)
                : parseInt(b.dataset.count) - parseInt(a.dataset.count)
        );
        rows.forEach(r => chart.appendChild(r));
        document.querySelectorAll('.sort-btn').forEach(btn => btn.classList.remove('is-active'));
        document.getElementById(mode === 'alpha' ? 'sort-alpha-btn' : 'sort-count-btn')
                .classList.add('is-active');
    }
    """
    )

    style_tag = Style(
        """
.sort-btn.is-active {
    background: rgb(219 234 254);
    color: rgb(29 78 216);
    border-color: rgb(147 197 253);
}
.dark .sort-btn.is-active {
    background: rgba(30, 58, 138, 0.4);
    color: rgb(147 197 253);
    border-color: rgb(147 197 253);
}
"""
    )

    return Div(
        style_tag,
        header,
        controls,
        Card(chart, body_cls="p-4"),
        js,
        cls="max-w-3xl mx-auto px-4 py-8",
    )


def render_languages_explorer_page(
    languages: list[tuple[str, int]],
) -> Div:
    """
    Full-page bar-chart explorer for all content languages in the creator database.

    Each row is a clickable horizontal bar proportional to creator count,
    with language emoji and two-letter code,
    linking to the existing /lists/language/{code} detail page.
    Client-side JS handles search filtering and sort toggling with no
    extra round-trips.

    Args:
        languages: List of (language_code, creator_count) tuples,
                   sorted by count descending (from get_top_languages_with_counts).
    """
    if not languages:
        return Div(
            P("No languages found.", cls="text-muted-foreground text-center py-16"),
        )

    max_count = max(1, max((c for _, c in languages), default=0))
    total_creators = sum(c for _, c in languages)

    # ── Header ───────────────────────────────────────────────────────
    header = Div(
        A(
            UkIcon("arrow-left", cls="w-4 h-4 mr-1.5"),
            "Back to Lists",
            href="/lists?tab=by-language",
            cls="inline-flex items-center text-sm font-medium text-muted-foreground hover:text-foreground no-underline transition-colors",
        ),
        Div(
            Div(
                UkIcon("languages", cls="w-5 h-5 text-emerald-500 mr-2"),
                H1("Language Explorer", cls="text-2xl font-bold text-foreground"),
                cls="flex items-center",
            ),
            P(
                f"{len(languages)} languages · {format_number(total_creators)} creators across the database",
                cls="text-sm text-muted-foreground mt-1",
            ),
            cls="mt-4 mb-6",
        ),
        cls="mb-2",
    )

    # ── Search + sort controls ─────────────────────────────────────────
    controls = Div(
        Input(
            type="search",
            id="lang-search",
            placeholder="Filter languages…",
            cls="flex-1 px-4 py-2 rounded-lg border border-border bg-background text-sm focus:outline-none focus:ring-2 focus:ring-emerald-300",
            oninput="filterLanguages()",
            autocomplete="off",
        ),
        Div(
            Button(
                UkIcon("arrow-down-wide-narrow", cls="w-4 h-4 mr-1"),
                "By count",
                id="sort-count-btn",
                type="button",
                onclick="sortLanguages('count')",
                cls="sort-btn is-active inline-flex items-center px-3 py-2 rounded-lg text-xs font-semibold border border-border bg-background text-muted-foreground hover:bg-accent transition-colors",
            ),
            Button(
                UkIcon("arrow-down-a-z", cls="w-4 h-4 mr-1"),
                "A → Z",
                id="sort-alpha-btn",
                type="button",
                onclick="sortLanguages('alpha')",
                cls="sort-btn inline-flex items-center px-3 py-2 rounded-lg text-xs font-semibold border border-border bg-background text-muted-foreground hover:bg-accent transition-colors",
            ),
            cls="flex gap-2 shrink-0",
        ),
        cls="flex gap-3 items-center mb-6",
    )

    bar_colours = [
        "bg-emerald-400 dark:bg-emerald-500",
        "bg-teal-400 dark:bg-teal-500",
        "bg-cyan-400 dark:bg-cyan-500",
        "bg-green-400 dark:bg-green-500",
        "bg-lime-400 dark:bg-lime-500",
    ]

    bar_rows = []
    for i, (language_code, count) in enumerate(languages):
        pct = round(count / max_count * 100)
        emoji = get_language_emoji(language_code)
        language_name = get_language_name(language_code)
        bar_cls = bar_colours[i % len(bar_colours)]

        bar_rows.append(
            A(
                # Label column
                Div(
                    Span(emoji, cls="text-base w-6 shrink-0 text-center"),
                    Span(
                        language_code.upper(),
                        cls="text-xs font-mono font-semibold text-muted-foreground w-8 shrink-0",
                    ),
                    Span(
                        language_name,
                        cls="text-sm font-medium text-foreground truncate lang-name",
                    ),
                    cls="flex items-center gap-2 w-56 sm:w-64 shrink-0",
                ),
                # Bar
                Div(
                    Div(
                        cls=f"h-full {bar_cls} rounded-r-full transition-all duration-300",
                        style=f"width:{pct}%",
                    ),
                    cls="flex-1 h-5 bg-accent rounded-full overflow-hidden",
                ),
                # Count
                Span(
                    format_number(count),
                    cls="text-xs font-semibold text-muted-foreground w-14 text-right shrink-0",
                ),
                href=f"/lists/language/{language_code.lower()}",
                data_name=f"{language_code.lower()} {(language_name or language_code).lower()}",
                data_count=str(count),
                cls="lang-row flex items-center gap-3 px-3 py-2 rounded-lg hover:bg-accent transition-colors no-underline group",
            )
        )

    chart = Div(
        *bar_rows,
        id="lang-chart",
        cls="space-y-1",
    )

    js = Script(
        """
    function filterLanguages() {
        const q = document.getElementById('lang-search').value.toLowerCase();
        document.querySelectorAll('.lang-row').forEach(row => {
            row.style.display = row.dataset.name.includes(q) ? '' : 'none';
        });
    }
    function sortLanguages(mode) {
        const chart = document.getElementById('lang-chart');
        const rows  = Array.from(chart.querySelectorAll('.lang-row'));
        rows.sort((a, b) =>
            mode === 'alpha'
                ? a.dataset.name.localeCompare(b.dataset.name)
                : parseInt(b.dataset.count) - parseInt(a.dataset.count)
        );
        rows.forEach(r => chart.appendChild(r));
        document.querySelectorAll('.sort-btn').forEach(btn => btn.classList.remove('is-active'));
        document.getElementById(mode === 'alpha' ? 'sort-alpha-btn' : 'sort-count-btn')
                .classList.add('is-active');
    }
    """
    )

    style_tag = Style(
        """
.sort-btn.is-active {
    background: rgb(209 250 229);
    color: rgb(6 95 70);
    border-color: rgb(110 231 183);
}
.dark .sort-btn.is-active {
    background: rgba(6, 78, 59, 0.4);
    color: rgb(110 231 183);
    border-color: rgb(110 231 183);
}
"""
    )

    return Div(
        style_tag,
        header,
        controls,
        Card(chart, body_cls="p-4"),
        js,
        cls="max-w-3xl mx-auto px-4 py-8",
    )


# ─────────────────────────────────────────────────────────────────────────────
# Niche Heat Map
# ─────────────────────────────────────────────────────────────────────────────

# Momentum colour bands:  (min_threshold, label, emoji, tile_css, swatch_css)
# threshold=None entries are terminal: "Flat" catches any remaining numeric value;
# "No data" is reserved for avg_growth_pct is None (handled explicitly in _heat_band).
_HEAT_BANDS = [
    (25.0, "Surging", "🚀", "bg-emerald-500  border-emerald-400  text-white", "bg-emerald-500"),
    (12.0, "Building", "📈", "bg-blue-500     border-blue-400     text-white", "bg-blue-500"),
    (4.0, "Stable", "📊", "bg-amber-400    border-amber-300    text-foreground", "bg-amber-400"),
    (0.001, "Cooling", "📉", "bg-orange-400   border-orange-300   text-white", "bg-orange-400"),
    (None, "Flat", "⏸", "bg-muted        border-border       text-muted-foreground", "bg-muted"),
    (None, "No data", "—", "bg-muted        border-border       text-muted-foreground", "bg-muted"),
]

# Category → emoji (best-effort; falls back to 📺)
_CATEGORY_EMOJI: dict[str, str] = {
    "gaming": "🎮",
    "education": "🎓",
    "finance": "💰",
    "tech": "💻",
    "music": "🎵",
    "sports": "⚽",
    "travel": "✈️",
    "food": "🍳",
    "fitness": "🏋️",
    "comedy": "😄",
    "science": "🔬",
    "news": "📰",
    "fashion": "👗",
    "beauty": "💄",
    "business": "💼",
    "animals": "🐾",
    "art": "🎨",
    "health": "🏥",
    "politics": "🏛️",
    "religion": "✝️",
    "nature": "🌿",
    "diy": "🔧",
    "parenting": "👶",
    "automotive": "🚗",
    "real estate": "🏠",
    "crypto": "₿",
    "movies": "🎬",
    "books": "📚",
    "photography": "📷",
    "dance": "💃",
    "lifestyle": "✨",
}


def _heat_band(avg_growth_pct: float | None) -> tuple[str, str, str]:
    """Return (label, emoji, tile_css) for a given avg_growth_pct."""
    if avg_growth_pct is None:
        return _HEAT_BANDS[-1][1], _HEAT_BANDS[-1][2], _HEAT_BANDS[-1][3]  # "No data"
    for threshold, label, emoji, css, _ in _HEAT_BANDS:
        if threshold is not None and avg_growth_pct >= threshold:
            return label, emoji, css
    return _HEAT_BANDS[-2][1], _HEAT_BANDS[-2][2], _HEAT_BANDS[-2][3]  # "Flat"


def _heatmap_tile(item: dict, max_count: int) -> FT:
    """Render a single treemap tile. Tile area is proportional to creator count."""
    cat = item["category"]
    count = item["creator_count"]
    avg_growth = item.get("avg_growth_pct")
    avg_eng = item.get("avg_engagement")
    premium_ratio = item.get("premium_ratio", 0)

    band_label, band_emoji, tile_css = _heat_band(avg_growth)
    emoji = _CATEGORY_EMOJI.get(cat.lower(), "📺")
    flex_pct = max(10, min(40, round(count / max_count * 100)))
    growth_str = f"{avg_growth:+.1f}%" if avg_growth is not None else "—"
    engagement_str = f"{avg_eng:.1f}" if avg_eng is not None else "—"
    premium_str = f"{premium_ratio * 100:.0f}%"
    tooltip = (
        f"{cat} · {format_number(count)} creators · "
        f"avg growth {growth_str} · engagement {engagement_str} · "
        f"A/A+ {premium_str}"
    )
    href = f"/lists/category/{slugify(cat)}"

    return A(
        Div(
            Div(
                Span(emoji, cls="text-lg leading-none"),
                Span(cat.title(), cls="font-bold text-sm leading-tight line-clamp-1"),
                cls="flex items-start gap-1.5",
            ),
            Div(
                Span(band_emoji, cls="text-xs"),
                Span(growth_str, cls="text-xs font-semibold"),
                cls="flex items-center gap-1 mt-1.5",
            ),
            Div(
                Span(format_number(count), cls="text-xs opacity-80"),
                Span(f"A: {premium_str}", cls="text-xs opacity-70 ml-auto"),
                cls="flex items-center mt-auto pt-2",
            ),
            cls="flex flex-col h-full",
        ),
        href=href,
        title=tooltip,
        style=f"flex: {flex_pct} {flex_pct} 0%; min-width: 110px; min-height: 90px;",
        cls=(
            f"p-3 rounded-xl border-2 cursor-pointer transition-all "
            f"hover:scale-[1.03] hover:shadow-lg hover:z-10 relative "
            f"{tile_css}"
        ),
    )


def _heatmap_spotlight_bar(item: dict, rank: int) -> FT:
    """Single row in the Spotlight ranked list."""
    cat = item["category"]
    count = item["creator_count"]
    avg_growth = item.get("avg_growth_pct")
    _, band_emoji, _ = _heat_band(avg_growth)
    growth_str = f"{avg_growth:+.1f}%" if avg_growth is not None else "—"
    medals = {1: "🥇", 2: "🥈", 3: "🥉"}
    rank_badge = medals.get(rank, f"#{rank}")
    href = f"/lists/category/{slugify(cat)}"
    bar_pct = max(0, min(100, round((avg_growth or 0) / 35 * 100)))
    emoji = _CATEGORY_EMOJI.get(cat.lower(), "📺")

    return Div(
        Span(rank_badge, cls="text-base w-8 shrink-0 text-center"),
        A(
            f"{emoji} {cat.title()}",
            href=href,
            cls="text-sm font-semibold text-foreground hover:underline w-32 shrink-0",
        ),
        Div(
            Div(cls="h-2 rounded-full bg-emerald-500", style=f"width: {bar_pct}%"),
            cls="flex-1 bg-muted rounded-full overflow-hidden h-2",
        ),
        Span(f"{band_emoji} {growth_str}", cls="text-sm font-bold w-20 shrink-0 text-right"),
        Span(
            format_number(count),
            cls="text-xs text-muted-foreground w-16 shrink-0 text-right hidden sm:inline",
        ),
        cls="flex items-center gap-3 py-2",
    )


def _heatmap_cooling_bar(item: dict) -> FT:
    """Single row for a cooling niche."""
    cat = item["category"]
    avg_growth = item.get("avg_growth_pct")
    growth_str = f"{avg_growth:+.1f}%" if avg_growth is not None else "—"
    emoji = _CATEGORY_EMOJI.get(cat.lower(), "📺")
    href = f"/lists/category/{slugify(cat)}"

    return Div(
        Span("📉", cls="shrink-0"),
        A(
            f"{emoji} {cat.title()}",
            href=href,
            cls="text-sm font-medium text-foreground hover:underline flex-1",
        ),
        Span(growth_str, cls="text-sm font-semibold text-orange-500"),
        cls="flex items-center gap-3 py-1.5 border-b border-border last:border-0",
    )


def render_niche_heatmap_tab(heatmap_data: list[dict]) -> FT:
    """
    Render the full Niche Heat Map tab panel.

    Treemap tiles: area ∝ creator count, colour = momentum temperature.
    Below: Spotlight (top 5 surging) + Cooling (bottom 5 momentum) ranked bars.
    """
    if not heatmap_data:
        return Div(
            P(
                "Not enough data to render the heat map yet.",
                cls="text-muted-foreground text-sm text-center py-12",
            )
        )

    max_count = max((d["creator_count"] for d in heatmap_data), default=1)
    total_creators = sum(d["creator_count"] for d in heatmap_data)
    total_cats = len(heatmap_data)

    with_growth = [d for d in heatmap_data if d.get("avg_growth_pct") is not None]
    spotlight = sorted(with_growth, key=lambda x: x["avg_growth_pct"], reverse=True)[:5]
    cooling = sorted(with_growth, key=lambda x: x["avg_growth_pct"])[:5]

    legend = Div(
        *[
            Div(
                Div(cls=f"w-3 h-3 rounded-sm {swatch_css}"),
                Span(label, cls="text-xs text-muted-foreground"),
                cls="flex items-center gap-1.5",
            )
            for _, label, _, _, swatch_css in _HEAT_BANDS
        ],
        cls="flex flex-wrap gap-4 mb-4",
    )

    header = Div(
        Div(
            H2("🌡 Niche Heat Map", cls="text-xl font-bold text-foreground"),
            P(
                f"Aggregate momentum across {format_number(total_creators)} creators "
                f"· {total_cats} categories",
                cls="text-sm text-muted-foreground mt-0.5",
            ),
            cls="flex-1",
        ),
        legend,
        cls="flex flex-col sm:flex-row sm:items-start gap-4 mb-5",
    )

    size_note = P(
        "Tile size = creator count  ·  Tile colour = avg 30-day subscriber growth",
        cls="text-xs text-muted-foreground mb-3 italic",
    )

    treemap = Div(
        *[_heatmap_tile(item, max_count) for item in heatmap_data],
        cls="flex flex-wrap gap-2 w-full",
    )

    spotlight_section = (
        Div(
            H3("🏆 Fastest Growing Niches", cls="text-base font-bold text-foreground mb-3"),
            Div(
                *[_heatmap_spotlight_bar(item, rank=i + 1) for i, item in enumerate(spotlight)],
                cls="divide-y divide-border",
            ),
            cls="p-4 rounded-xl border border-border bg-background",
        )
        if spotlight
        else None
    )

    cooling_section = (
        Div(
            H3("🧊 Cooling Niches", cls="text-base font-bold text-foreground mb-3"),
            Div(*[_heatmap_cooling_bar(item) for item in cooling]),
            cls="p-4 rounded-xl border border-border bg-background",
        )
        if cooling
        else None
    )

    bottom_panels = Div(
        *[s for s in [spotlight_section, cooling_section] if s is not None],
        cls="grid grid-cols-1 sm:grid-cols-2 gap-4 mt-6",
    )

    return Div(
        header,
        size_note,
        Card(treemap, body_cls="p-4"),
        bottom_panels,
        cls="max-w-5xl mx-auto px-4 py-6",
    )
