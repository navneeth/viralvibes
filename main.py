"""
Main entry point for the ViralVibes web app.
Modernized with Tailwind-inspired design and MonsterUI components.
Includes Google OAuth with token revocation support.
"""

import asyncio
import csv
import io
import json
import logging
import mimetypes
import os
import re
import time as _time_module
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional
from urllib.parse import quote_plus

from dotenv import load_dotenv

# ============================================================================
# STEP 1: Load environment variables FIRST
# ============================================================================
load_dotenv()

from fasthtml.common import *
from fasthtml.common import RedirectResponse, Response
from fasthtml.core import HtmxHeaders
from monsterui.all import *
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.responses import FileResponse, HTMLResponse, StreamingResponse
from starlette.responses import Response as StarletteResponse

from auth.auth_service import (
    AUTH_SKIP_ROUTE_PATTERNS,
    ViralVibesAuth,
    init_google_oauth,
)
from auth.token_revocation import clear_auth_session, revoke_google_token
from components import (
    AnalyticsDashboardSection,
    BenefitsCard,
    BottomCTASection,
    CoreValuePropsSection,
    ExploreGridSection,
    FeaturesCard,
    HeaderCard,
    HomepageAccordion,
    ListsFeatureShowcase,
    NavComponent,
    NewsletterCard,
    SectionDivider,
    StepProgress,
    TopAlertBar,
    engagement_slider_section,
    faq_section,
    features_section,
    footer,
    hero_section,
    how_it_works_section,
    known_creator_similarity_section,
    trust_strip,
)
from components.modals import ExportModal, ShareModal
from components.seo import Canonical, JsonLd, MetaDescription, OgTags, page_seo_tags
from constants import (
    CONTACT_EMAIL,
    PLAYLIST_STATS_TABLE,
    PLAYLIST_STEPS_CONFIG,
    SOCIALS,
    SECTION_BASE,
    SIGNUPS_TABLE,
    SITE_BASE_URL,
    JobStatus,
)
from controllers.auth_routes import (
    build_auth_redirect_page,
    build_login_page,
    build_logout_response,
    build_onetap_login_page,
    login_subheadline_for_return_url,
    normalize_intended_url,
    require_auth,
    safe_local_return_url,
)
from controllers.job_progress import job_progress_controller
from controllers.preview import preview_playlist_controller
from db import (
    _db_execute,
    _db_execute_readonly,
    add_creator_by_handle,
    add_favourite_list,
    find_creator_by_handle,
    find_creator_by_channel_id,
    find_creator_by_id,
    get_cached_playlist_stats,
    get_creator_add_request_status,
    get_creator_search_suggestions,
    get_creator_sync_job_status,
    get_creator_stats,
    get_estimated_stats,
    get_favourite_creators_with_stats,
    get_job_progress,
    get_latest_canceled_subscription,
    get_playlist_job_status,
    get_playlist_preview_info,
    get_user_dashboards,
    get_user_favourite_creators,
    get_user_favourite_list_keys,
    get_user_favourite_lists,
    get_user_plan,
    init_supabase,
    queue_creator_add_request,
    queue_creator_sync,
    remove_favourite_list,
    resolve_playlist_url_from_dashboard_id,
    setup_logging,
    submit_playlist_job,
    supabase_client,
    upsert_playlist_stats,
)
from db_lists import CategorySlugLookupUnavailable, resolve_category_slug, topic_category_slug
from routes.about import about_page_content
from routes.admin import (
    admin_get,
    admin_jobs_fragment,
    admin_outreach_export_route,
    admin_rescue_quota_jobs,
)
from routes.analysis import analysis_page_content
from routes.blog import (
    blog_coming_soon_content,
    blog_index_content,
    blog_post_content,
    build_rss_feed,
)
from routes.contact import contact_page_content, post_contact
from routes.creator_history import import_creator_metric_history_route
from routes.creators import (
    creators_search_suggest_route,
    CreatorProfileResult,
    CreatorsLikeResult,
    CreatorsTopResult,
    blueprint_route,
    compare_creators_route,
    creator_add_status_route,
    creator_profile_route,
    creator_request_route,
    creators_like_export_route,
    creators_like_route,
    creators_route,
    creators_suggest_route,
    creators_top_route,
    toggle_favourite_route,
)
from routes.legal import privacy_page_content, terms_page_content
from routes.lists import (
    categories_explorer_route,
    category_detail_more_route,
    category_detail_route,
    countries_explorer_route,
    country_detail_more_route,
    country_detail_route,
    language_detail_more_route,
    language_detail_route,
    languages_explorer_route,
    lists_more_categories_route,
    lists_more_countries_route,
    lists_more_languages_route,
    global_top_route,
    lists_route,
    ListsRouteResult,
    rising_stars_route,
    ranking_detail_more_route,
    ranking_detail_route,
)
from routes.mentions import mentions_route
from routes.outreach import outreach_export_route, outreach_import_list_route, outreach_route
from routes.press import press_page_content
from routes.pricing import pricing_page_content
from routes.stripe_checkout import (
    billing_checkout,
    billing_checkout_begin,
    billing_portal,
    billing_success_content,
)
from routes.stripe_webhooks import stripe_webhook
from services.creator_topics import TOPIC_EXPORT_HEADERS, creator_topic_export_fields
from services.plan_gate import gate_plan
from services.playlist_loader import load_cached_or_stub, load_dashboard_by_id
from services.rankings import ranking_path, resolve_country_slug, resolve_ranking_category_slug
from services.sitemap import build_sitemap_xml
from utils import (
    compute_dashboard_id,
    get_columns,
    get_country_name,
    get_language_name,
    sort_dataframe,
)
from utils.blog import COMPARISON_SLUGS, from_md, get_comparison_page, get_post, get_posts
from validators import YoutubePlaylist, YoutubePlaylistValidator
from views.creators import (
    creator_profile_head,
    creator_profile_page_title,
    creators_like_head,
    creators_like_page_title,
    creators_top_head,
    creators_top_page_title,
)
from views.dashboard import render_full_dashboard
from views.favourites import render_favourites_page
from views.lists import _list_heart_btn
from views.methodology import methodology_page_content
from views.monetization_checker import (
    monetization_checker_page,
    monetization_failed,
    monetization_pending,
    monetization_result,
)
from views.sponsor_rates import sponsor_rates_content
from services.monetization_checker import (
    MonetizationLookupError,
    StudioMetrics,
    YPPTargetComparison,
    build_creator_signals_from_cache,
    compare_ypp_targets,
    parse_channel_input,
)
from views.my_dashboards import (
    render_dashboard_page_partial,
    render_my_dashboards_page,
)
from views.table import DISPLAY_HEADERS, get_sort_col, render_playlist_table

# Get logger instance
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Page rendering helper for routes that return HTMLResponse, such as cached
# pages. It assembles the full document because this path bypasses FastHTML's
# normal response pipeline. app.hdrs contains configured headers and framework
# defaults; page-specific head nodes and fast_app(head=...) links are added
# separately below.
#
# FastHTML elements are factory functions, NOT classes — use .tag string,
# never isinstance(x, Title).
# ---------------------------------------------------------------------------
_HEAD_TAG_NAMES = frozenset({"title", "meta", "link", "script", "style"})

# Meta tags and head elements that fast_app() injects via _resp() but that
# _render_page() must include manually because it bypasses that pipeline.
# Keep in sync with the fast_app(..., meta=[...], head=Head(...)) call below.
_APP_META = (
    Meta(charset="UTF-8"),
    Meta(name="viewport", content="width=device-width, initial-scale=1.0"),
)
_APP_HEAD_LINKS = (
    Link(rel="icon", href="/favicon.ico"),
    Link(rel="icon", type="image/png", href="/static/ViralVibes_Logo.png"),
    Link(rel="apple-touch-icon", href="/static/ViralVibes_Logo.png"),
    Script(
        src="https://cdn.jsdelivr.net/npm/htmx.org@2.0.7/dist/htmx.js",
        integrity="sha384-yWakaGAFicqusuwOYEmoRjLNOC+6OFsdmwC2lbGQaRELtuVEqNzt11c2J711DeCZ",
        crossorigin="anonymous",
        defer=True,
    ),
    Link(
        rel="stylesheet",
        href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600&family=Poppins:wght@600;700&display=swap",
    ),
)


def _is_head_elem(x) -> bool:
    return hasattr(x, "tag") and isinstance(x.tag, str) and x.tag.lower() in _HEAD_TAG_NAMES


def _render_page(ft_response, *, include_landing_script: bool = True) -> str:
    """Convert a Titled() result to a complete, standalone HTML page string.

    Replicates what FastHTML's response pipeline does internally so that
    HTMLResponse objects produced for CDN caching are structurally identical
    to responses served through the normal FastHTML path.

    Includes the meta/head elements that fast_app() normally injects via
    _resp() — in particular the viewport meta tag required for correct mobile
    rendering.
    """
    if not isinstance(ft_response, tuple):
        ft_response = (ft_response,)
    head_items = [x for x in ft_response if _is_head_elem(x)]
    body_items = [x for x in ft_response if not _is_head_elem(x)]
    page_headers = (
        hdrs
        if include_landing_script
        else tuple(
            header
            for header in hdrs
            if not (
                getattr(header, "tag", None) == "script"
                and header.attrs.get("src") == "/js/index.js"
            )
        )
    )
    return "<!DOCTYPE html>" + to_xml(
        Html(
            Head(*_APP_META, *_APP_HEAD_LINKS, *page_headers, *head_items),
            Body(*body_items),
        )
    )


# ---------------------------------------------------------------------------
# CDN edge-cache helpers
# ---------------------------------------------------------------------------
# TTL policies introduced for caching public (logged-out) pages at Vercel's edge.
# s-maxage: how long the CDN serves without revalidating.
# stale-while-revalidate: how long the CDN may serve stale content while
# refreshing in the background, avoiding a wait when a stale copy exists.
# A cold cache miss still needs an origin response.
# These are requested cache lifetimes, not proof of an edge hit: Vercel currently
# does not cache responses with Vary: Cookie. Preserve cookie variation until a
# separate session-isolation design makes public HTML safely cacheable there.
_CC_STD = "public, s-maxage=300, stale-while-revalidate=3600"  # creator profiles, lists, blueprints
_CC_BLOG = "public, s-maxage=3600, stale-while-revalidate=86400"  # blog pages — rarely change
_CC_MONETIZATION = "public, s-maxage=60, stale-while-revalidate=30"
_CC_RSS = "public, s-maxage=900, stale-while-revalidate=3600"  # RSS feed


def _is_authenticated(sess) -> bool:
    """True when the session carries a valid auth token.

    Guards against ``sess`` being ``None`` (no session middleware) and against
    the auth key being absent or falsy.
    """
    return bool(sess and sess.get("auth"))


def _public_cached_response(sess, page, cache_control: str):
    """Return complete HTML with a public or authenticated-private cache policy.

    FastHTML's normal pipeline renders both public and authenticated pages,
    preserving request context and default scripts (including HTMX). Callers
    render navigation from the session; HttpHeader objects attach the matching
    cache policy without bypassing framework rendering.

    The original isolation goal remains: a logged-in menu, avatar, or sign-out
    link must not enter a public cache. Authenticated pages are private and
    not stored. Vary: Cookie distinguishes session variants in HTTP caches
    that support it; Vercel currently declines to cache those responses rather
    than storing separate cookie variants. This preserves privacy, but does
    not establish Vercel edge hits without a separate session-isolation design.
    """
    content = page if isinstance(page, tuple) else (page,)
    policy = "private, no-store" if _is_authenticated(sess) else cache_control
    return (
        *content,
        HttpHeader("Cache-Control", policy),
        HttpHeader("Vary", "Cookie"),
    )


def _creator_not_found_response(req, sess, message: str) -> HTMLResponse:
    """Return a 404 HTMLResponse for the creator profile route.

    Shared by the JS-sentinel guard and the handle-lookup-failed path so
    both render identically without duplicating the page structure.
    """
    page = Titled(
        "Creator Not Found - ViralVibes",
        Container(
            NavComponent(oauth, req, sess),
            Div(
                UkIcon("user-x", cls="w-12 h-12 text-muted-foreground mx-auto mb-4"),
                H2("Creator not found", cls="text-2xl font-bold text-foreground mb-2"),
                P(message, cls="text-muted-foreground"),
                A(
                    "← Browse Creators",
                    href="/creators",
                    cls="mt-4 inline-flex items-center text-sm font-medium text-primary hover:underline",
                ),
                cls="max-w-2xl mx-auto px-4 py-24 text-center",
            ),
        ),
    )
    return HTMLResponse(_render_page(page), status_code=404)


def _branded_not_found_response(req, sess) -> HTMLResponse:
    page = (
        Title("Page Not Found - ViralVibes"),
        Container(
            NavComponent(oauth, req, sess),
            Main(
                Div(
                    Div(
                        Div(
                            Img(
                                src="/static/ViralVibes_Logo.png",
                                alt="ViralVibes",
                                cls="size-14 rounded-lg object-cover ring-1 ring-border",
                            ),
                            Div(
                                P("ViralVibes", cls="font-semibold text-foreground"),
                                P("Creator discovery", cls="text-xs text-muted-foreground"),
                                cls="min-w-0",
                            ),
                            cls="flex items-center gap-3 mb-10",
                        ),
                        P(
                            "404 / NOT FOUND",
                            cls="font-mono text-sm font-semibold tracking-widest text-primary mb-3",
                        ),
                        H1(
                            "This page isn't here.",
                            cls="text-4xl sm:text-5xl font-bold text-foreground leading-tight mb-4",
                        ),
                        P(
                            "The address may be off, or this page may have moved. Let's get you back to creators.",
                            cls="max-w-lg text-base leading-relaxed text-muted-foreground mb-7",
                        ),
                        Div(
                            A(
                                UkIcon("users", cls="size-4"),
                                "Explore creators",
                                href="/creators",
                                cls="inline-flex items-center gap-2 rounded-lg bg-primary px-4 py-2.5 "
                                "text-sm font-semibold text-primary-foreground no-underline hover:opacity-90",
                            ),
                            A(
                                UkIcon("house", cls="size-4"),
                                "Go home",
                                href="/",
                                cls="inline-flex items-center gap-2 rounded-lg border border-border px-4 py-2.5 "
                                "text-sm font-semibold text-foreground no-underline hover:bg-accent",
                            ),
                            cls="flex flex-wrap gap-3",
                        ),
                        cls="min-w-0",
                    ),
                    Div(
                        Img(
                            src="/assets/waves.svg",
                            alt="",
                            aria_hidden="true",
                            cls="block h-auto w-full max-w-xl",
                        ),
                        Div(
                            UkIcon("compass", cls="size-4 shrink-0 text-primary"),
                            P(
                                "No signal at this address",
                                cls="text-sm font-medium text-foreground",
                            ),
                            cls="flex items-center justify-center gap-2 text-center",
                        ),
                        cls="flex flex-col items-center gap-2",
                    ),
                    cls="grid min-h-[65vh] grid-cols-1 items-center gap-10 py-12 md:grid-cols-2 md:gap-14",
                ),
                cls=ContainerT.xl,
            ),
            footer(responsive=True),
        ),
    )
    return HTMLResponse(
        _render_page(page),
        status_code=404,
        headers={"Cache-Control": "no-store"},
    )


def _category_lookup_unavailable_response() -> HTMLResponse:
    return HTMLResponse(
        "Category data is temporarily unavailable.",
        status_code=503,
        headers={"Cache-Control": "no-store"},
    )


def _resolve_strict_category_slug(category_slug: str) -> tuple[str | None, bool]:
    try:
        return resolve_category_slug(category_slug, allow_fallback=False), False
    except CategorySlugLookupUnavailable:
        return None, True


async def _not_found_exception_handler(req, exc: StarletteHTTPException) -> HTMLResponse:
    return _branded_not_found_response(req, req.scope.get("session", {}))


# ============================================================================
# Safety Constants
# ============================================================================
# Allow only simple, safe identifiers for user_id used in storage paths
# Prevents path traversal and other injection attacks
SAFE_USER_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")

# Supported image formats for avatars
# Only these extensions are tried to prevent arbitrary file access
AVATAR_FORMATS = [".jpg", ".jpeg", ".png", ".webp"]

# Whether the app is running under the test suite (set by GitHub Actions / pytest)
IS_TESTING = os.getenv("TESTING") == "1"


# Initialize application components
def init_app_services(app):
    """Initialize application services.

    This function should be called at application startup.
    It sets up logging and initializes the Supabase client.

    Returns:
        {
            'supabase_client': client,
            'oauth': oauth,
            'google_client': google_client
        }
    """
    # 1. Configure logging
    setup_logging()

    # Check if TESTING env var is set (GitHub Actions will set this)
    is_testing = os.getenv("TESTING") == "1"
    if is_testing:
        logger.info("🧪 Test mode detected - Supabase & OAuth disabled")
        return {
            "supabase_client": None,
            "oauth": None,
            "google_client": None,
        }

    # 2. Initialize Supabase client ONCE
    try:
        client = init_supabase()
        if client is not None:
            # Update the global supabase_client variable
            global supabase_client
            supabase_client = client
            logger.info("✅ Supabase integration enabled successfully")
        else:
            logger.warning("⚠️  Running without Supabase integration")
    except Exception as e:
        logger.error(f"❌ Unexpected error during Supabase initialization: {str(e)}")
        # Continue running without Supabase
        supabase_client = None

    # 3. Initialize OAuth
    google_client, oauth = init_google_oauth(app, supabase_client)

    return {
        "supabase_client": supabase_client,
        "oauth": oauth,
        "google_client": google_client,
    }


# ============================================================================
# STEP 3: Create FastHTML app instance with headers
# ============================================================================
# --- App Initialization ---
# Get frankenui and tailwind headers via CDN using Theme.blue.headers()
# Choose a theme color (blue, green, red, etc)
hdrs = Theme.red.headers(apex_charts=True)

# Add custom CSS and JS to headers
hdrs += (
    # Bump this value when main.css changes; Vercel previously cached older URLs as immutable.
    Link(rel="stylesheet", href="/css/main.css?v=5"),
    Script(src="/js/index.js", defer=True),
    Script(src="/js/reveal.js", defer=True),
    Script(src="/js/creator_search.js?v=1", defer=True),
)

if os.getenv("VERCEL") == "1" or os.getenv("ENABLE_VERCEL_INSIGHTS") == "1":
    # Add Vercel Web Analytics
    # Script initializes the analytics queue before the main script loads.
    hdrs += (
        Script(
            "window.va = window.va || function () { (window.vaq = window.vaq || []).push(arguments); };"
        ),
        Script(src="https://cdn.vercel-insights.com/v1/script.js", defer=True),
    )

    # Add Vercel Speed Insights
    # Using ES module to inject Speed Insights tracking.
    hdrs += (
        Script(
            """
            import { injectSpeedInsights } from 'https://cdn.jsdelivr.net/npm/@vercel/speed-insights@1/+esm';
            injectSpeedInsights();
            """,
            type="module",
        ),
    )

# Auth beforeware — canonical FastHTML pattern (adv_app.py, quickstart docs).
# skip uses re.fullmatch(), so directory exemptions need patterns like r'/static/.*'.
# The shared AUTH_SKIP_ROUTE_PATTERNS list keeps this beforeware and OAuth consistent;
# a directory prefix without its suffix pattern does not exempt child pages.
_login_redir = RedirectResponse("/login", status_code=303)


def _auth_before(req, sess):
    req.scope["auth"] = sess.get("auth", None)


_bware = Beforeware(
    _auth_before,
    skip=AUTH_SKIP_ROUTE_PATTERNS,
)

_app, rt = fast_app(
    hdrs=hdrs,
    before=_bware,
    title="ViralVibes - YouTube Trends, Decoded",
    static_dir="static",
    favicon="/favicon.ico",
    apple_touch_icon="/static/ViralVibes_Logo.png",
    meta=[
        {"charset": "UTF-8"},
        {"name": "viewport", "content": "width=device-width, initial-scale=1.0"},
        {
            "name": "description",
            "content": "Analyze YouTube playlists instantly – discover engagement, reach, and controversy.",
        },
    ],
    head=Head(
        # ✅ Add Google Fonts
        Link(
            rel="stylesheet",
            href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600&family=Poppins:wght@600;700&display=swap",
        )
    ),
)
app = _app  # Vercel will now find 'app' as a FastHTML object, not a tuple


# Set the favicon
app.favicon = "/favicon.ico"

# ============================================================================
# STEP 4: Initialize OAuth with the app instance
# ============================================================================
# Initialize the application before any DB usage

services = init_app_services(app)
supabase_client = services["supabase_client"]
oauth = services["oauth"]
app.add_exception_handler(404, _not_found_exception_handler)

# =============================================================================
# Routes
# =============================================================================


@rt
def index(req, sess):
    """Homepage - public route"""

    def _Section(*c, **kwargs):
        return Section(*c, cls=f"{SECTION_BASE} space-y-3 my-16", **kwargs)

    # Ensure all components are wrapped safely
    sections = [
        hero_section() or Div(),  # Full-screen hero (wraps HeaderCard)
        trust_strip(),
        known_creator_similarity_section(),
        engagement_slider_section() or Div(),
        CoreValuePropsSection(),  # 4-box value props section
        ListsFeatureShowcase(),  # NEW: Lists feature showcase with screenshot
        SectionDivider(),
        _Section(features_section() or Div(), id="features-section"),
        _Section(how_it_works_section() or Div(), id="how-it-works-section"),
        SectionDivider(),
        _Section(faq_section() or Div(), id="faq-section"),
        BottomCTASection(),
    ]

    # Filter out any None/False values
    sections = [s for s in sections if s is not None and s is not False]

    _homepage_title = "YouTube Creator Intelligence for Brands & Agencies | ViralVibes"
    _homepage_desc = (
        "Discover and vet YouTube creators at scale. Filter by engagement rate, niche, "
        "country and audience quality. Built for brands and agencies."
    )
    response = (
        Title(_homepage_title),
        Canonical("/"),
        MetaDescription(_homepage_desc),
        *OgTags(title=_homepage_title, description=_homepage_desc, path="/"),
        JsonLd(
            {
                "@context": "https://schema.org",
                "@type": "WebSite",
                "name": "ViralVibes",
                "url": f"{SITE_BASE_URL}/",
            }
        ),
        JsonLd(
            {
                "@context": "https://schema.org",
                "@type": "Organization",
                "name": "ViralVibes",
                "url": SITE_BASE_URL,
                "sameAs": list(SOCIALS.values()),
                "logo": {
                    "@type": "ImageObject",
                    "url": f"{SITE_BASE_URL}/static/ViralVibes_Logo.png",
                },
                "description": (
                    "YouTube creator intelligence platform — discover, analyse and rank "
                    "creators by engagement, growth and audience quality."
                ),
                "contactPoint": {
                    "@type": "ContactPoint",
                    "email": CONTACT_EMAIL,
                    "contactType": "customer support",
                },
            }
        ),
        Main(
            Container(
                TopAlertBar(),
                NavComponent(oauth, req, sess),
                Container(
                    *sections,
                    cls=f"{ContainerT.xl} uk-container-expand",
                ),
            ),
            footer(),
            cls="container mx-auto",
        ),
    )

    # Cache at the CDN edge for anonymous visitors only.
    # The homepage makes zero DB calls and renders identically for every
    # logged-out user, so a longer TTL is safe.
    # Authenticated users get a fresh response (different nav state).
    # Vary: Cookie keeps logged-in and logged-out entries separate.
    if not sess.get("auth"):
        return HTMLResponse(
            _render_page(response),
            headers={
                "Cache-Control": "public, s-maxage=300, stale-while-revalidate=3600",
                "Vary": "Cookie",
            },
        )

    return HTMLResponse(
        _render_page(response),
        headers={"Cache-Control": "private, no-store"},
    )


_BOT_UA_KEYWORDS = (
    "bot",
    "crawl",
    "spider",
    "scrape",
    "slurp",
    "ia_archiver",
    "python-requests",
    "python-urllib",
    "go-http-client",
    "curl/",
    "wget/",
    "libwww",
    "java/",
    "ruby/",
    "perl/",
    "scrapy",
)


def _is_bot_request(req) -> bool:
    """Return True for non-human User-Agents that have no business hitting /login."""
    ua = req.headers.get("user-agent", "").lower()
    return any(kw in ua for kw in _BOT_UA_KEYWORDS)


@rt("/login")
def login(req, sess):
    """
    PRIMARY LOGIN ENDPOINT - UNIFIED AUTH UI

    This now uses build_auth_redirect_page() which handles:
    ✅ Navbar display
    ✅ Switches between old/new UI via USE_NEW_LOGIN_UI env var
    ✅ Single source of truth for login page

    Default: Modern One-Tap Material Design UI
    Fallback: Simple button (set USE_NEW_LOGIN_UI=false)
    """
    # Reject non-human UAs immediately — before any session work or rendering.
    # Bots that reach this route despite robots.txt + rel=nofollow get a 410
    # (Gone) so they de-prioritise future requests rather than retrying (403).
    if _is_bot_request(req):
        return Response(status_code=410)

    # Preserve pre-auth intent on manual visits unless a valid explicit URL takes precedence.
    explicit_return_url = req.query_params.get("return_url") or req.query_params.get("return_to")
    normalize_intended_url(sess, explicit_return_url)
    return_url = safe_local_return_url(explicit_return_url, default="/")

    # Consume any contextual message set by a pre-auth redirect (e.g. checkout)
    subheadline = sess.pop("login_context", None) or login_subheadline_for_return_url(return_url)

    page = build_auth_redirect_page(
        oauth, req, sess, return_url=return_url, subheadline=subheadline
    )

    # /login is 97% of measured Vercel visitors (>9K/week, most spoofed-UA
    # bots that pass the _is_bot_request check).  Every render is Python
    # compute we pay for on Fluid.  For the "bare" case — no query params,
    # no session context, unauthenticated — the rendered page is identical
    # for every visitor, so serve it from the CDN.  Requests with return_url
    # or a stashed login_context stay dynamic so contextual messages
    # (checkout, favourites, etc.) still render per-user.
    is_bare_visit = not req.query_params and not (sess and sess.get("login_context"))
    if is_bare_visit:
        return _public_cached_response(
            sess, page, "public, s-maxage=300, stale-while-revalidate=60"
        )
    return page


@rt("/signup")
def signup(req, sess):
    """Create-account entry point; Google OAuth also signs in existing users."""
    if _is_bot_request(req):
        return Response(status_code=410)

    explicit_return_url = req.query_params.get("return_url") or req.query_params.get("return_to")
    normalize_intended_url(sess, explicit_return_url)
    return_url = safe_local_return_url(explicit_return_url, default="/")
    subheadline = sess.pop("login_context", None) if sess else None
    return build_auth_redirect_page(
        oauth,
        req,
        sess,
        return_url=return_url,
        subheadline=subheadline,
        signup=True,
    )


@rt("/login/onetap")
def login_onetap_test(req, sess):
    """
    DEPRECATED TEST ROUTE - Use /login/new instead

    Legacy parallel test route. Now handled by the unified helper.
    Kept for backward compatibility during migration.

    Redirects to /login with new UI enabled.
    """
    explicit_return_url = req.query_params.get("return_url") or req.query_params.get("return_to")
    normalize_intended_url(sess, explicit_return_url)
    return_url = safe_local_return_url(explicit_return_url, default="/")
    subheadline = sess.pop("login_context", None) or login_subheadline_for_return_url(return_url)

    # Use unified builder with force new UI (respects sess['intended_url'])
    return build_auth_redirect_page(
        oauth, req, sess, return_url=return_url, use_new_ui=True, subheadline=subheadline
    )


@rt("/login/new")
def login_new_ui(req, sess):
    """
    STEP 3: A/B TEST ROUTE - FORCE NEW ONE-TAP UI

    This explicitly forces the new Material Design 3 UI regardless
    of the USE_NEW_LOGIN_UI env var. Useful for A/B testing or
    demonstrating the new UI.

    After Step 2 testing, this route can be deprecated as /login
    will use the new UI by default.

    Access: http://localhost:5001/login/new
    """
    explicit_return_url = req.query_params.get("return_url") or req.query_params.get("return_to")
    normalize_intended_url(sess, explicit_return_url)
    return_url = safe_local_return_url(explicit_return_url, default="/")
    subheadline = sess.pop("login_context", None) or login_subheadline_for_return_url(return_url)

    # Use unified builder but FORCE new UI (respects sess['intended_url'])
    return build_auth_redirect_page(
        oauth, req, sess, return_url=return_url, use_new_ui=True, subheadline=subheadline
    )


@rt("/logout")
def logout(sess):
    """Standard logout - clears session and redirects"""
    clear_auth_session(sess)
    return build_logout_response()


@rt("/revoke")
def revoke(req, sess):
    """
    Revoke Google OAuth token and logout.

    This endpoint:
    1. Revokes the access token at Google (full disconnect)
    2. Clears all session data
    3. Redirects to homepage

    Useful for testing OAuth flow and full user disconnection.
    """
    user_id = sess.get("user_id")
    user_email = sess.get("user_email", "unknown")

    access_token = None

    # Fetch access_token from secure backend storage
    if user_id and supabase_client:
        try:
            result = _db_execute_readonly(
                lambda: (
                    supabase_client.table("auth_providers")
                    .select("access_token")
                    .eq("user_id", user_id)
                    .eq("provider", "google")
                    .single()
                    .execute()
                )
            )
            if result.data:
                access_token = result.data.get("access_token")
        except Exception as e:
            logger.warning(f"Failed to fetch access_token for revocation: {e}")

    # Attempt token revocation
    if access_token:
        revoke_success = revoke_google_token(access_token)
        logger.info(
            f"Token revocation for {user_email}: {'successful' if revoke_success else 'failed'}"
        )
    else:
        logger.warning(f"No access token found for revocation (user: {user_email})")

    # Clear all session data
    clear_auth_session(sess)

    logger.info(f"User {user_email} revoked access and logged out")

    # Redirect to homepage
    return RedirectResponse("/", status_code=303)


@rt("/avatar/{user_id}")
def get_avatar(user_id: str):
    """
    Serve user avatar from Supabase storage.

    Avatars are stored as blobs in Supabase storage at:
    avatars/{user_id}/avatar.jpg

    Args:
        user_id: User ID from users table

    Returns:
        Image response or 404
    """
    if not supabase_client:
        return Response(status_code=404)

    # Validate user_id to prevent path traversal and injection attacks
    if not SAFE_USER_ID_RE.match(user_id):
        logger.warning(f"Invalid user_id format: {user_id}")
        return Response("Invalid user id", status_code=400)

    try:
        # Try multiple image formats; first successful download wins
        response = None
        media_type = None
        avatar_path = None

        for ext in AVATAR_FORMATS:
            avatar_path = f"avatars/{user_id}/avatar{ext}"
            try:
                response = supabase_client.storage.from_("users").download(avatar_path)
                if response:
                    # Derive MIME type from file extension
                    guessed_type, _ = mimetypes.guess_type(avatar_path)
                    media_type = guessed_type or "application/octet-stream"
                    logger.debug(f"Avatar found: {avatar_path} (type: {media_type})")
                    break
            except Exception:
                # This format doesn't exist, try the next one
                continue

        if response:
            return Response(
                content=response,
                media_type=media_type,
                headers={"Cache-Control": "public, max-age=3600"},  # Cache for 1 hour
            )
        else:
            logger.warning(
                f"No avatar found for user {user_id} (tried: {', '.join(AVATAR_FORMATS)})"
            )
            return Response(status_code=404)

    except Exception as e:
        logger.error(f"Failed to fetch avatar for user {user_id}: {e}")
        return Response(status_code=500)


@rt("/validate/url", methods=["POST"])
def validate_url(playlist: YoutubePlaylist, req, sess):
    """Validate a playlist URL and start its public preview."""

    errors = YoutubePlaylistValidator.validate(playlist)
    if errors:
        return Div(
            Ul(*[Li(e, cls="text-red-600 list-disc") for e in errors]),
            cls="text-red-100 bg-red-50 p-4 border border-red-300 rounded",
        )

    # Return two things at once via HTMX OOB:
    #   1. A loading skeleton swapped into #preview-box immediately (OOB innerHTML)
    #   2. A Script that fires the actual /validate/preview HTMX request
    # This eliminates the blank gap between form submit and the preview card
    # appearing.  json.dumps() safely escapes the URL for JS (XSS guard).
    safe_url = json.dumps(playlist.playlist_url)
    return (
        Div(
            Div(
                Loading(cls=(LoadingT.ring, LoadingT.sm, "text-primary")),
                Span("Loading playlist…", cls="text-sm text-muted-foreground ml-2"),
                cls="flex items-center justify-center py-10",
            ),
            id="preview-box",
            hx_swap_oob="innerHTML",
        ),
        Script(
            f"htmx.ajax('POST', '/validate/preview', "
            f"{{target: '#preview-box', values: {{playlist_url: {safe_url}}}}});"
        ),
    )


@rt("/validate/preview", methods=["POST"])
def preview_playlist(playlist_url: str, req, sess):
    """Preview playlist - No auth check allow public previews"""

    return preview_playlist_controller(
        playlist_url,
        authenticated=bool(sess and sess.get("auth")),
        user_id=(sess.get("user_id") if sess and sess.get("auth") else None),
    )


def update_meter(meter_id: str, value: int = None, max_value: int = None):
    """Emit a <script> tag to update the progress meter."""
    if max_value is not None:
        yield f"<script>var el=document.getElementById('{meter_id}'); if(el){{ el.max={max_value}; }}</script>"
    if value is not None:
        yield f"<script>var el=document.getElementById('{meter_id}'); if(el) el.value={value};</script>"


@rt("/d/{dashboard_id}", methods=["GET"])
def dashboard_page(dashboard_id: str, req, sess, sort_by: str = "Views", order: str = "desc"):
    """View saved dashboard - PROTECTED route"""

    # Store intended URL before redirecting to login
    # Extract user_id from session FIRST
    user_id = sess.get("user_id") if sess else None
    auth = sess.get("auth") if sess else None

    if not IS_TESTING and not auth:
        sess["intended_url"] = str(req.url.path)
        return RedirectResponse("/login", status_code=303)

    # 1. Load dashboard via service layer (handles all data deserialization)
    #    Resolve dashboard_id → playlist data
    data = load_dashboard_by_id(dashboard_id, user_id=user_id)

    if not data:
        return Alert(
            P("Dashboard not found."),
            cls=AlertT.error,
        )

    # 2. Extract clean data from service response
    df = data["df"]
    playlist_url = data["playlist_url"]
    playlist_name = data["playlist_name"]
    channel_name = data["channel_name"]
    channel_thumbnail = data["channel_thumbnail"]
    summary_stats = data["summary_stats"]
    cached_stats = data["cached_stats"]

    # 3. Sorting (identical to validate/full)
    df_columns = get_columns(df)
    sortable_map = {h: get_sort_col(h) for h in DISPLAY_HEADERS if get_sort_col(h) in df_columns}

    # Validate sort parameter
    if sort_by not in sortable_map:
        logger.warning(f"Invalid sort column '{sort_by}', defaulting to 'Views'")
        sort_by = "Views"

    valid_sort = sort_by
    valid_order = order if order in ("asc", "desc") else "desc"

    if valid_sort in sortable_map:
        sort_col = sortable_map[valid_sort]
        df = sort_dataframe(df, sort_col, descending=(valid_order == "desc"))

    def next_order(col):
        return "asc" if (col == valid_sort and valid_order == "desc") else "desc"

    # 4. Render dashboard (persistent mode)
    return Titled(
        f"{playlist_name} - ViralVibes",
        Container(
            NavComponent(oauth, req, sess),
            render_full_dashboard(
                df=df,
                summary_stats=summary_stats,
                playlist_name=playlist_name,
                channel_name=channel_name,
                channel_thumbnail=channel_thumbnail,
                playlist_url=playlist_url,
                valid_sort=valid_sort,
                valid_order=valid_order,
                next_order=next_order,
                cached_stats=cached_stats,
                mode="persistent",
                dashboard_id=dashboard_id,
            ),
        ),
    )


@rt("/validate/full", methods=["POST", "GET"])
def validate_full(
    htmx: HtmxHeaders,
    playlist_url: str,
    req,
    sess,
    meter_id: str = "fetch-progress-meter",
    meter_max: Optional[int] = None,
    sort_by: str = "Views",
    order: str = "desc",
):
    """Full playlist analysis - PROTECTED route"""

    playlist = YoutubePlaylist(playlist_url)
    errors = YoutubePlaylistValidator.validate(playlist)
    if errors:
        return Div(
            Ul(*[Li(e, cls="text-red-600 list-disc") for e in errors]),
            cls="text-red-100 bg-red-50 p-4 border border-red-300 rounded",
        )
    playlist_url = playlist.playlist_url

    # Extract user_id from session
    user_id = sess.get("user_id") if sess else None

    # Check auth
    if not (sess and sess.get("auth")):
        if sess is not None:
            # OAuth redirects to /analysis when this is set; that route submits
            # the latest requested playlist and redirects to its dashboard.
            sess["intended_playlist_url"] = playlist_url
        from components.modals import SignInNudge

        return SignInNudge(
            context_label="Create a free account to run the full playlist analysis",
            return_url="/analysis",
        )

    # A new authenticated analysis supersedes any deferred request left by an
    # earlier failed submission in this browser session.
    if sess is not None:
        sess.pop("intended_playlist_url", None)

    # --- Check if this is an HTMX sort request BEFORE streaming ---
    if htmx.target == "playlist-table-container":
        # For sort requests, just load data and return the table
        data = load_cached_or_stub(playlist_url, meter_max or 1)
        df = data["df"]
        summary_stats = data["summary_stats"]

        # --- Normalize sort_by ---
        df_columns = get_columns(df)
        sortable_map = {
            h: get_sort_col(h) for h in DISPLAY_HEADERS if get_sort_col(h) in df_columns
        }
        valid_sort = sort_by if sort_by in sortable_map else "Views"
        valid_order = order.lower() if order.lower() in ("asc", "desc") else "desc"

        # --- Apply sorting ---
        if valid_sort in sortable_map:
            sort_col = sortable_map[valid_sort]
            df = sort_dataframe(df, sort_col, descending=(valid_order == "desc"))

        # --- Build next_order function ---
        def next_order(col):
            return "asc" if (col == valid_sort and valid_order == "desc") else "desc"

        # Return only the table, no streaming
        table_html = render_playlist_table(
            df=df,
            summary_stats=summary_stats,
            playlist_url=playlist_url,
            valid_sort=valid_sort,
            valid_order=valid_order,
            next_order=next_order,
        )
        return table_html

    # --- For initial full page load, use streaming ---
    def stream():
        try:
            # --- 1) INIT: set the meter max (from preview) and reset value ---
            initial_max = meter_max or 1
            yield f"<script>var el=document.getElementById('{meter_id}'); if(el){{ el.max={initial_max}; el.value=0; }}</script>"

            # --- 2) Try cache first ---
            # ---       Use helper to load cached or stub stats ---
            data = load_cached_or_stub(playlist_url, initial_max, user_id=user_id)

            df = data["df"]
            playlist_name = data["playlist_name"]
            channel_name = data["channel_name"]
            channel_thumbnail = data["channel_thumbnail"]
            summary_stats = data["summary_stats"]
            total = data["total"]
            cached_stats = data["cached_stats"]

            # Update meter to correct max
            yield from update_meter(meter_id, max_value=max(total, 1))

            # If cached, tick meter quickly to completion
            if data["cached"]:
                for i in range(1, (total or 1) + 1):
                    yield from update_meter(meter_id, value=i)

            # --- 4) Sorting ---
            # ---    Ensure raw numeric columns exist for reliable sorting ---

            # --- 5) Build header-to-df column mapping (robust to differences like 'Views' vs 'View Count') ---
            # Use yt_service display headers, but map them to the actual df columns used in table
            svc_headers = (
                # yt_service.get_display_headers()
                DISPLAY_HEADERS  # e.g., ["Rank","Title","Views","Likes",...]
            )
            # Map display header → actual column in DF (raw for sorting, formatted for display)

            # Build sortable_map: header → raw numeric column
            df_columns = get_columns(df)
            sortable_map = {
                h: get_sort_col(h) for h in DISPLAY_HEADERS if get_sort_col(h) in df_columns
            }

            # --- 6) Normalize sort_by ---
            valid_sort = sort_by if sort_by in sortable_map else "Views"
            valid_order = order.lower() if order.lower() in ("asc", "desc") else "desc"

            # --- 7) Apply sorting ---
            if valid_sort in sortable_map:
                sort_col = sortable_map[valid_sort]
                df = sort_dataframe(df, sort_col, descending=(valid_order == "desc"))

            # --- 8) Build THEAD with working arrows ---
            def next_order(col):
                return "asc" if (col == valid_sort and valid_order == "desc") else "desc"

            # --- 9) Final render: steps + header side-by-side, then table, then plots ---
            # --- inside a target container for HTMX swaps ---

            # --- 9.5) Redirect to persistent dashboard (canonical URL) ---
            dashboard_id = compute_dashboard_id(playlist_url)
            final_html = str(
                render_full_dashboard(
                    df=df,
                    summary_stats=summary_stats,
                    playlist_name=playlist_name,
                    channel_name=channel_name,
                    channel_thumbnail=channel_thumbnail,
                    playlist_url=playlist_url,
                    valid_sort=valid_sort,
                    valid_order=valid_order,
                    next_order=next_order,
                    cached_stats=cached_stats,
                    mode="embedded",
                    dashboard_id=dashboard_id,
                )
            )

            yield final_html

            # # Optional escape hatch for debugging
            # skip_redirect = htmx and htmx.boosted is False and False
            # # (you can later wire ?session=1 if you want)

            # # 🔁 Instead of rendering, redirect

            # yield f"""
            # <script>
            #     window.location.href = "/d/{dashboard_id}";
            # </script>
            # """
            # return

        except Exception as e:
            logger.exception("Deep analysis failed")
            yield str(
                Alert(
                    P("Failed to fetch playlist data."),
                    A("Try again", href="/analysis", cls=ButtonT.primary),
                    cls=AlertT.error,
                )
            )

    return StreamingResponse(stream(), media_type="text/html")


# Alternative approach: Progressive step updates
@rt("/update-steps/<int:step>")
def update_steps_progressive(step: int):
    """Progressively update steps to show completion"""
    response = StepProgress(step)

    # If not the last step, trigger the next update
    if step < len(PLAYLIST_STEPS_CONFIG) - 1:
        response = Div(
            response,
            Script(
                f"""
                setTimeout(() => {{
                    htmx.ajax('GET', '/update-steps/{step + 1}', {{target: '#playlist-steps'}});
                }}, 800);
            """
            ),
        )

    return response


@rt("/newsletter", methods=["POST"])
def newsletter(email: str, req, sess):  # ✅ Add sess (public route)
    """Newsletter signup - PUBLIC route"""
    # No auth check - allow public signups
    # Normalize email input by trimming whitespace and lowercasing
    email = email.strip().lower()

    # Comprehensive email validation using regex
    email_regex = r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"
    if not re.match(email_regex, email):
        return Div(
            P("Please enter a valid email address."),
            cls="text-red-600 bg-red-50 p-4 border border-red-300 rounded",
        )

    # Check if Supabase client is available
    if supabase_client is None:
        logger.warning("Supabase client not available for newsletter signup")
        return Div(
            "Newsletter signup is temporarily unavailable. Please try again later.",
            style="color: orange",
        )

    # Send to Supabase
    payload = {"email": email, "created_at": datetime.utcnow().isoformat()}
    try:
        logger.info(f"Attempting to insert newsletter signup for: {email}")

        # Insert data using Supabase client

        data = _db_execute(lambda: supabase_client.table(SIGNUPS_TABLE).insert(payload).execute())

        # Check if we have data in the response
        if data.data:
            logger.info(f"Successfully added newsletter signup for: {email}")
            return Div("Thanks for signing up! 🎉", style="color: green")
        else:
            logger.warning(f"No data returned from Supabase for: {email}")
            return Div(
                "Unable to process your signup. Please try again later.",
                style="color: orange",
            )

    except Exception as e:
        logger.exception(f"Newsletter signup failed for {email}")
        return Div(
            "We're having trouble processing your signup. Please try again later.",
            style="color: orange",
        )


@rt("/submit-job", methods=["POST"])
def submit_job(playlist_url: str, req, sess):
    """Submit job - PROTECTED route"""

    # Extract user_id from session
    user_id = sess.get("user_id") if sess else None
    auth = sess.get("auth") if sess else None

    # Use existing require_auth - it will skip in tests
    auth_error = require_auth(auth)
    if auth_error:
        sess["intended_url"] = str(req.url.path)
        return auth_error  # Returns the Alert

    # Pass user_id to submit_playlist_job
    logger.info(f"Submitting job for {playlist_url} (user_id={user_id})")
    submit_playlist_job(playlist_url, user_id=user_id)

    # Return HTMX polling instruction
    # return Div(
    #     P("Analyzing playlist... This might take a moment."),
    #     Div(
    #         Loading(
    #             id="loading-bar",
    #             cls=(LoadingT.bars, LoadingT.lg),
    #             style="margin-top:1rem; color:#393e6e;",
    #         ),
    #     ),
    #     hx_get=f"/check-job-status?playlist_url={quote_plus(playlist_url)}",
    #     hx_trigger="every 3s",
    #     hx_swap="outerHTML",
    # )
    # Fire the first /job-progress poll immediately on load.
    # Subsequent polling is managed by the progress UI itself (every 3s),
    # so we only need the initial "load" trigger here.
    return Div(
        hx_get=f"/job-progress?playlist_url={quote_plus(playlist_url)}",
        hx_trigger="load",
        hx_swap="outerHTML",
        id="preview-box",
        children=[
            Div(
                Loading(cls=(LoadingT.ring, LoadingT.sm, "text-primary")),
                Span("Queuing analysis…", cls="text-sm text-muted-foreground ml-2"),
                cls="flex items-center justify-center py-10",
            ),
        ],
    )


@rt("/check-job-status", methods=["GET"])
def check_job_status(playlist_url: str, req, sess):
    """Protected route
    Checks the status of a playlist analysis job and updates the UI accordingly.
    This endpoint is designed to be polled by HTMX.
    """
    auth = sess.get("auth") if sess else None

    # Use existing require_auth
    auth_error = require_auth(auth, return_url="/analysis")
    if auth_error:
        return auth_error

    job_status = get_playlist_job_status(playlist_url)

    # Check for both "complete" and "done" status
    if job_status in JobStatus.SUCCESS:
        logger.info(f"Job for {playlist_url} is complete. Loading full analysis.")
        return Script(
            "htmx.ajax('POST', '/validate/full', "
            "{target: '#preview-box', values: {playlist_url: '%s'}});" % playlist_url
        )

    elif job_status == "failed":
        logger.error(f"Job for {playlist_url} failed.")
        return Div(
            Alert(
                P("Playlist analysis failed. Please try again or check the URL."),
                cls=AlertT.error,
            )
        )

    elif job_status == "blocked":
        logger.warning(f"Job for {playlist_url} was blocked by YouTube.")
        return Div(
            Alert(
                P(
                    "YouTube blocked this analysis due to bot protection. "
                    "Try again later or provide authentication."
                ),
                cls=AlertT.warning,
            )
        )

    else:  # 'pending', 'processing', or None (if job somehow disappeared)
        logger.info(
            f"Job for {playlist_url} status: {job_status or 'Not found'}. Continuing to poll."
        )
        return Div(
            P("Analysis in progress... Please wait."),
            Div(
                Span(
                    cls=f"{LoadingT.bars} {LoadingT.lg}",
                    id="loading-bar",
                    style="margin-top:1rem; color:#393e6e;",
                ),
            ),
            # Continue polling this endpoint
            hx_get=f"/check-job-status?playlist_url={quote_plus(playlist_url)}",
            hx_trigger="every 15s",
            hx_swap="outerHTML",  # Replace the entire div with the new response
        )


@rt("/job-progress", methods=["GET"])
def get_job_progress_data(playlist_url: str, req, sess):
    """Protected route - gets job progress"""
    auth = sess.get("auth") if sess else None

    # Use existing require_auth
    auth_error = require_auth(auth)
    if auth_error:
        sess["intended_url"] = str(req.url.path)
        return auth_error

    return job_progress_controller(playlist_url)


@rt("/modal/share/{dashboard_id}")
def get_share_modal(dashboard_id: str, req, sess):
    """Show share modal for dashboard."""

    # Resolve dashboard info
    playlist_url = resolve_playlist_url_from_dashboard_id(dashboard_id)

    if not playlist_url:
        return Alert(P("Dashboard not found."), cls=AlertT.error)

    # Get playlist name from cache
    cached = get_cached_playlist_stats(playlist_url)
    playlist_name = cached.get("title", "YouTube Playlist") if cached else "YouTube Playlist"
    dashboard_url = f"{req.base_url}d/{dashboard_id}"

    return ShareModal(
        dashboard_url=str(dashboard_url),
        playlist_name=playlist_name,
        modal_id="share-modal",
    )


def _get_pro_export_dashboard(dashboard_id: str, sess, format_name: str):
    """Authenticate, authorize and load the saved snapshot for an export."""
    user_id = sess.get("user_id") if sess else None
    if not (sess and sess.get("auth") and user_id):
        return RedirectResponse("/login", status_code=303)

    blocked = gate_plan(
        user_id,
        required="pro",
        redirect_url=f"/export/{dashboard_id}/{format_name}",
    )
    if blocked:
        return blocked

    data = load_dashboard_by_id(dashboard_id, user_id=user_id)
    if not data:
        return Response("Dashboard not found", status_code=404)
    return data


@rt("/modal/export/{dashboard_id}")
def get_export_modal(dashboard_id: str, req, sess):
    """Show export modal for dashboard."""
    user_id = sess.get("user_id") if sess else None
    if not (sess and sess.get("auth") and user_id):
        return RedirectResponse("/login", status_code=303)

    data = load_dashboard_by_id(dashboard_id, user_id=user_id)
    if not data:
        return Alert(P("Dashboard not found."), cls=AlertT.error)

    blocked = gate_plan(user_id, required="pro", redirect_url=f"/d/{dashboard_id}")

    return ExportModal(
        dashboard_id=dashboard_id,
        playlist_name=data["playlist_name"],
        can_export=blocked is None,
        modal_id="export-modal",
    )


@rt("/export/{dashboard_id}/csv")
def export_csv(dashboard_id: str, req, sess):
    """Export dashboard data as CSV — requires Pro plan."""
    data = _get_pro_export_dashboard(dashboard_id, sess, "csv")
    if isinstance(data, Response):
        return data

    rows = data["df"]
    fieldnames = list(dict.fromkeys(key for row in rows for key in row))
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=fieldnames, extrasaction="ignore")
    if fieldnames:
        writer.writeheader()
        writer.writerows(rows)

    return Response(
        content=output.getvalue(),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename=viralvibes-{dashboard_id}.csv"},
    )


@rt("/export/{dashboard_id}/json")
def export_json(dashboard_id: str, req, sess):
    """Export dashboard data as JSON — requires Pro plan."""
    data = _get_pro_export_dashboard(dashboard_id, sess, "json")
    if isinstance(data, Response):
        return data

    export_data = {
        "dashboard_id": dashboard_id,
        "playlist_name": data["playlist_name"],
        "channel_name": data["channel_name"],
        "summary_stats": data["summary_stats"],
        "videos": data["df"],
    }

    json_content = json.dumps(export_data, indent=2)

    # Return as download
    return Response(
        content=json_content,
        media_type="application/json",
        headers={"Content-Disposition": f"attachment; filename=viralvibes-{dashboard_id}.json"},
    )


def _submit_deferred_playlist(sess, user_id):
    """Submit a deferred playlist and consume its intent only on success."""
    playlist_url = sess.get("intended_playlist_url") if sess else None
    if not playlist_url or not user_id:
        return None

    if submit_playlist_job(playlist_url, user_id=user_id):
        sess.pop("intended_playlist_url", None)
        dashboard_id = compute_dashboard_id(playlist_url)
        return RedirectResponse(f"/d/{dashboard_id}", status_code=303)

    logger.warning(f"Deferred job submission failed for {playlist_url}; keeping it for retry")
    return None


@rt("/analysis")
def analysis(req, sess):
    """Playlist analysis page — PUBLIC route"""
    user_id = sess.get("user_id") if sess else None

    # Post-login: user submitted a playlist URL before authenticating.
    # Submit the job now that we have a user_id and redirect straight to the result.
    redirect = _submit_deferred_playlist(sess, user_id)
    if redirect is not None:
        return redirect
    _analysis_title = "YouTube Playlist Analysis | ViralVibes"
    _analysis_desc = (
        "Analyze public YouTube playlists. Compare video views, likes, comments, "
        "duration, and calculated engagement rates. Preview without an account; create a free "
        "account to run the full analysis."
    )
    return (
        Title(_analysis_title),
        Main(
            Container(
                NavComponent(oauth, req, sess),
                analysis_page_content(user_id=user_id),
                cls=ContainerT.xl,
            ),
        ),
        *page_seo_tags(_analysis_title, _analysis_desc, "/analysis"),
    )


@rt("/creators")
def creators(req, sess):
    """Creators discovery page - PUBLIC route with filtering and sorting"""

    # Call the route handler
    page_content = creators_route(
        req,
        is_authenticated=bool(sess.get("auth")),
        user_id=sess.get("user_id") if sess else None,
    )

    # Pass through redirects (e.g. out-of-range page) without wrapping in the page template
    if isinstance(page_content, RedirectResponse):
        return page_content

    _creators_title = "Find YouTube Creators by Engagement Rate, Niche & Country | ViralVibes"
    _creators_desc = (
        "Browse 700,000+ verified YouTube creators. Filter by engagement rate, category, "
        "country and language. Export contacts and build outreach lists in minutes."
    )
    # Render with navigation
    response = Titled(
        _creators_title,
        Container(
            NavComponent(oauth, req, sess),
            page_content,
        ),
        *page_seo_tags(_creators_title, _creators_desc, "/creators"),
    )

    # Cache at the CDN edge for logged-out visitors (no search query) only.
    # Vary: Cookie keeps logged-in responses separate.
    is_filtered = bool(
        req.query_params.get("search")
        or req.query_params.get("category")
        or req.query_params.get("country")
        or req.query_params.get("language")
    )
    if is_filtered:
        return response
    return _public_cached_response(sess, response, _CC_STD)


@rt("/creators/request")
async def creators_request(req, sess):
    """POST /creators/request — HTMX endpoint to queue a creator add request."""
    return await creator_request_route(req, sess)


@rt("/creators/add-status")
async def creators_add_status(req, sess):
    """GET /creators/add-status — HTMX polling endpoint for creator add job status."""
    return await creator_add_status_route(req, sess)


@rt("/creators/suggest")
def creators_suggest(req):
    """GET /creators/suggest — HTMX typeahead for country/language/category filters."""
    return creators_suggest_route(req)


@rt("/creators/search-suggest")
def creators_search_suggest(req):
    """GET /creators/search-suggest — bounded HTMX creator typeahead."""
    return creators_search_suggest_route(req)


# ---------------------------------------------------------------------------
# Top creators SEO landing pages
# ---------------------------------------------------------------------------
# `/creators/top` and `/creators/top/{slug}` render high-engagement creator
# subsets. SEO surface only — application filtering lives on /creators.


def _render_creators_top(req, sess, category_slug: str | None):
    """Shared body for the global and category-scoped top-creators landing pages."""
    result = creators_top_route(req, category_slug=category_slug)
    if isinstance(result, StarletteResponse):
        return result  # 404 for unknown slug or 302 redirect for out-of-range page
    if not isinstance(result, CreatorsTopResult):
        # Defensive: any future redirect/response shape passes through.
        return result

    head_tags = creators_top_head(
        category_slug=result.category_slug,
        category_label=result.category_label,
        total_count=result.total_count,
        creators=result.creators,
        made_for_kids_only=result.made_for_kids_only,
    )

    page_title = creators_top_page_title(
        result.category_label, made_for_kids_only=result.made_for_kids_only
    )
    page = (
        Title(page_title),
        *head_tags,
        Main(
            Container(
                NavComponent(oauth, req, sess),
                result.body,
                cls=ContainerT.xl,
            )
        ),
    )
    return _public_cached_response(sess, page, _CC_STD)


@rt("/creators/top")
def creators_top(req, sess):
    """GET /creators/top — A+ creators across every niche (public, indexed)."""
    return _render_creators_top(req, sess, category_slug=None)


@rt("/creators/top/{slug}")
def creators_top_category(req, sess, slug: str):
    """GET /creators/top/{slug} — A+ creators in a single category (public, indexed)."""
    return _render_creators_top(req, sess, category_slug=slug)


# ---------------------------------------------------------------------------
# /creators/like/{handle} — Lookalike (embedding-peer) landing pages
# ---------------------------------------------------------------------------
# Programmatic SEO surface. One indexable page per creator with peers,
# anonymous-friendly, with a free CSV export of any extracted contacts.
# Slug = creator handle (custom_url). Extensionless /export to dodge
# FastHTML's static-route precedence (same bug we hit on /admin/outreach).


@rt("/creators/like/{handle}")
def creators_like(req, sess, handle: str):
    """GET /creators/like/{handle} — 20 most-similar creators + contacts."""
    result = creators_like_route(req, handle=handle)
    if isinstance(result, StarletteResponse):
        return result  # 404 for unknown handle or missing peer list
    if not isinstance(result, CreatorsLikeResult):
        return result  # defensive passthrough for future redirect shapes

    head_tags = creators_like_head(
        seed=result.seed,
        peer_count=result.peer_count,
        contact_count=result.contact_count,
    )
    page = Titled(
        creators_like_page_title(result.seed),
        Container(
            NavComponent(oauth, req, sess),
            result.body,
            cls=ContainerT.xl,
        ),
        *head_tags,
    )

    # Apply HTTP cache headers from the route result to the response.
    # This enables CDN/browser caching (1 hour) and ETag-based revalidation.
    # _render_page() is required here — StarletteResponse bypasses FastHTML's
    # response pipeline, so str(page) would produce a bare fragment with no
    # CSS or JS.  _render_page() replicates the <html><head><body> assembly.
    response = StarletteResponse(_render_page(page), media_type="text/html")
    if _is_authenticated(sess):
        # Authenticated nav is personalised (profile pic, sign-out link).
        # result.headers carries Cache-Control: public with no Vary: Cookie,
        # so the CDN could serve the logged-in nav to anonymous users.
        response.headers["Cache-Control"] = "private, no-store"
    elif result.headers:
        for header_name, header_value in result.headers.items():
            response.headers[header_name] = header_value
    return response


@rt("/creators/like/{handle}/export")
def creators_like_export(req, sess, handle: str):
    """GET /creators/like/{handle}/export — CSV download. Extensionless on
    purpose; Content-Disposition supplies the .csv filename."""
    return creators_like_export_route(req, handle=handle)


@rt("/lists")
def lists(req, sess):
    """Creator Lists page - curated, pre-filtered creator rankings"""

    # Call the route handler
    lists_result = lists_route(req)
    lists_degraded = isinstance(lists_result, ListsRouteResult) and lists_result.degraded
    page_content = lists_result.body if isinstance(lists_result, ListsRouteResult) else lists_result

    _lists_title = "Top YouTube Creator Lists by Subscribers, Country & Category | ViralVibes"
    _lists_desc = (
        "Browse YouTube creators ranked by subscribers, activity, country, category and language. "
        "Find the right creators for your campaign with one click."
    )
    # Render with navigation
    response = Titled(
        _lists_title,
        Container(
            NavComponent(oauth, req, sess),
            page_content,
            Section(
                H2("Creator campaign research", cls="text-xl font-semibold text-foreground mb-2"),
                P(
                    "Review creator asking-rate data or compare creator-research platforms.",
                    cls="text-sm text-muted-foreground mb-4",
                ),
                Div(
                    A("Sponsor rates", href="/sponsor-rates", cls="text-primary underline"),
                    A("ViralVibes vs Modash", href="/vs/modash", cls="text-primary underline"),
                    A(
                        "ViralVibes vs ChannelCrawler",
                        href="/vs/channel-crawler",
                        cls="text-primary underline",
                    ),
                    cls="flex flex-wrap gap-x-5 gap-y-2",
                ),
                cls="max-w-5xl mx-auto px-4 py-8 border-t border-border",
            ),
        ),
        *page_seo_tags(_lists_title, _lists_desc, "/lists"),
        footer(),
    )

    # Cache policy was introduced for anonymous lists without sharing logged-in nav.
    # The helper preserves that boundary with private, no-store for authenticated
    # pages and Cookie variation for session-dependent content. Vercel currently
    # bypasses such responses rather than storing separate cookie-based entries.
    return _public_cached_response(sess, response, "no-store" if lists_degraded else _CC_STD)


@rt("/lists/global")
def lists_global(req, sess):
    """Canonical, standalone Global Top page."""
    result = global_top_route(req)
    degraded = isinstance(result, ListsRouteResult) and result.degraded
    body = result.body if isinstance(result, ListsRouteResult) else result
    title = "Global Top YouTube Channels by Subscribers | ViralVibes"
    description = "Browse the top 50, 100, or 500 YouTube channels ranked by subscriber count."
    page = (
        Title(title),
        *page_seo_tags(title, description, "/lists/global"),
        Container(NavComponent(oauth, req, sess), body),
        footer(),
    )
    return _public_cached_response(sess, page, "no-store" if degraded else _CC_STD)


@rt("/lists/rising-stars")
def lists_rising_stars(req, sess):
    """Canonical, standalone Rising Stars page."""
    result = rising_stars_route(req)
    degraded = isinstance(result, ListsRouteResult) and result.degraded
    body = result.body if isinstance(result, ListsRouteResult) else result
    title = "Fastest-Growing YouTube Channels | ViralVibes Rising Stars"
    description = (
        "Discover YouTube channels ranked by uncapped 30-day-equivalent subscriber growth "
        "from a measured baseline at least 30 days old. Eligible channels have at least "
        "50,000 subscribers."
    )
    page = (
        Title(title),
        *page_seo_tags(title, description, "/lists/rising-stars"),
        Container(NavComponent(oauth, req, sess), body),
        footer(),
    )
    return _public_cached_response(sess, page, "no-store" if degraded else _CC_STD)


@rt("/lists/more-countries")
def lists_more_countries(req, sess):
    """HTMX partial — next batch of country group cards for the By Country tab."""
    return lists_more_countries_route(req)


@rt("/lists/more-categories")
def lists_more_categories(req, sess):
    """HTMX partial — next batch of category group cards for the By Category tab."""
    return lists_more_categories_route(req)


@rt("/lists/more-languages")
def lists_more_languages(req, sess):
    """HTMX partial — next batch of language group cards for the By Language tab."""
    return lists_more_languages_route(req)


@rt("/lists/country/{country_code}")
def lists_country_detail(req, sess, country_code: str):
    """Detailed creator rankings for a specific country."""
    requested_code = country_code
    resolved_code = resolve_country_slug(country_code)
    if not resolved_code:
        return _branded_not_found_response(req, sess)

    canonical_code = resolved_code.lower()
    if requested_code != canonical_code:
        query = getattr(getattr(req, "url", None), "query", "")
        suffix = f"?{query}" if query else ""
        return RedirectResponse(
            f"/lists/country/{canonical_code}{suffix}",
            status_code=301,
        )

    country_code = canonical_code
    country_name = get_country_name(country_code)
    page_content, total_count, degraded = country_detail_route(req, country_code)
    _count_suffix = f" (about {total_count:,} channels)" if total_count and not degraded else ""
    _title = f"Top YouTube Creators from {country_name}{_count_suffix} | ViralVibes"
    _desc = (
        f"Browse the top YouTube creators from {country_name}, ranked by subscriber count. "
        "Discover channels, engagement rates and contact info."
    )
    page = Titled(
        _title,
        Container(
            NavComponent(oauth, req, sess),
            page_content,
        ),
        *page_seo_tags(_title, _desc, f"/lists/country/{country_code.lower()}"),
    )
    if degraded:
        return _public_cached_response(sess, page, "no-store")
    return _public_cached_response(sess, page, _CC_STD)


@rt("/lists/country/{country_code}/more")
def lists_country_more(req, sess, country_code: str):
    """HTMX partial — load more creators for a specific country."""
    resolved_code = resolve_country_slug(country_code)
    if not resolved_code:
        return _branded_not_found_response(req, sess)
    req.country_code = resolved_code
    return country_detail_more_route(req)


@rt("/lists/categories")
def lists_categories_explorer(req, sess):
    """Visual bar-chart explorer of all content categories."""
    _title = "YouTube Creators by Category | ViralVibes"
    _desc = (
        "Explore YouTube creators across every content category. "
        "Find top channels by niche, ranked by subscriber count."
    )
    page_content = categories_explorer_route()
    page = Titled(
        _title,
        Container(
            NavComponent(oauth, req, sess),
            page_content,
        ),
        *page_seo_tags(_title, _desc, "/lists/categories"),
    )
    return _public_cached_response(sess, page, _CC_STD)


@rt("/lists/countries")
def lists_countries_explorer(req, sess):
    """Visual bar-chart explorer of all countries with creator statistics."""
    _title = "YouTube Creators by Country | ViralVibes"
    _desc = (
        "Explore YouTube creators from every country, ranked by audience size. "
        "Find the top channels from any region."
    )
    page_content = countries_explorer_route()
    page = Titled(
        _title,
        Container(
            NavComponent(oauth, req, sess),
            page_content,
        ),
        *page_seo_tags(_title, _desc, "/lists/countries"),
    )
    return _public_cached_response(sess, page, _CC_STD)


@rt("/lists/languages")
def lists_languages_explorer(req, sess):
    """Visual bar-chart explorer of all content languages."""
    _title = "YouTube Creators by Language | ViralVibes"
    _desc = (
        "Explore YouTube creators who make content in any language. "
        "Find top channels by language, ranked by subscriber count."
    )
    page_content = languages_explorer_route()
    page = Titled(
        _title,
        Container(
            NavComponent(oauth, req, sess),
            page_content,
        ),
        *page_seo_tags(_title, _desc, "/lists/languages"),
    )
    return _public_cached_response(sess, page, _CC_STD)


@rt("/lists/category/{category_slug}")
def lists_category_detail(req, sess, category_slug: str):
    """Detailed creator rankings for a specific topic category."""
    display_name, lookup_failed = _resolve_strict_category_slug(category_slug)
    if lookup_failed:
        return _category_lookup_unavailable_response()
    if not display_name:
        return _branded_not_found_response(req, sess)

    alias_category = resolve_ranking_category_slug(category_slug)
    if alias_category:
        canonical_slug = topic_category_slug(alias_category)
        if category_slug.lower() != canonical_slug:
            return _qs_redirect(f"/lists/category/{canonical_slug}", req)

    page_content, total_count = category_detail_route(req, category_slug)
    _count_suffix = f" ({total_count:,} channels)" if total_count else ""
    _title = f"Top {display_name} YouTube Channels{_count_suffix} | ViralVibes"
    _desc = (
        f"Browse the top {display_name} YouTube creators, ranked by subscriber count. "
        "Discover channels, engagement rates and contact info."
    )
    page = (
        Title(_title),
        *page_seo_tags(_title, _desc, f"/lists/category/{category_slug}"),
        Container(
            NavComponent(oauth, req, sess),
            page_content,
        ),
        footer(),
    )
    return _public_cached_response(sess, page, _CC_STD)


@rt("/lists/category/{category_slug}/more")
def lists_category_more(req, sess, category_slug: str):
    """HTMX partial — load more creators for a specific category."""
    display_name, lookup_failed = _resolve_strict_category_slug(category_slug)
    if lookup_failed:
        return _category_lookup_unavailable_response()
    if not display_name:
        return _branded_not_found_response(req, sess)
    req.category_slug = category_slug.lower()
    return category_detail_more_route(req)


@rt("/rankings/{category_slug}/{country_slug}")
def rankings_category_country(req, sess, category_slug: str, country_slug: str):
    """Public SEO landing page for a category/country creator ranking."""
    display_name, lookup_failed = _resolve_strict_category_slug(category_slug)
    if lookup_failed:
        return _category_lookup_unavailable_response()
    country_code = resolve_country_slug(country_slug)
    if not display_name or not country_code:
        return _branded_not_found_response(req, sess)

    country_name = get_country_name(country_code)
    canonical_path = ranking_path(display_name, country_code)
    _title = f"Top {display_name} YouTube Creators in {country_name} | ViralVibes"
    _desc = (
        f"Find top {display_name} YouTube creators in {country_name}, ranked by subscriber count. "
        "Compare channels, engagement signals and creator stats for outreach."
    )
    page_content = ranking_detail_route(req, category_slug, country_slug)
    page = Titled(
        _title,
        Container(
            NavComponent(oauth, req, sess),
            page_content,
        ),
        *page_seo_tags(_title, _desc, canonical_path),
    )
    return _public_cached_response(sess, page, _CC_STD)


@rt("/rankings/{category_slug}/{country_slug}/more")
def rankings_category_country_more(req, sess, category_slug: str, country_slug: str):
    """HTMX partial — load more creators for a category/country ranking."""
    display_name, lookup_failed = _resolve_strict_category_slug(category_slug)
    if lookup_failed:
        return _category_lookup_unavailable_response()
    if not display_name or not resolve_country_slug(country_slug):
        return _branded_not_found_response(req, sess)
    req.category_slug = category_slug.lower()
    req.country_slug = country_slug.lower()
    return ranking_detail_more_route(req)


@rt("/lists/language/{language_code}")
def lists_language_detail(req, sess, language_code: str):
    """Detailed creator rankings for a specific content language."""
    language_name = get_language_name(language_code.lower())
    _title = f"Top {language_name}-Language YouTube Creators | ViralVibes"
    _desc = (
        f"Browse the top {language_name}-language YouTube creators, ranked by subscriber count. "
        "Discover channels, engagement rates and contact info."
    )
    page_content = language_detail_route(req, language_code)
    page = Titled(
        _title,
        Container(
            NavComponent(oauth, req, sess),
            page_content,
        ),
        *page_seo_tags(_title, _desc, f"/lists/language/{language_code.lower()}"),
    )
    return _public_cached_response(sess, page, _CC_STD)


# Wire mentions route (must come before generic /creator/{creator_id} for path resolution)
rt("/creator/{creator_id}/mentions")(mentions_route)

# Matches the standard UUID hyphenated format (8-4-4-4-12 hex chars).
# Used to distinguish UUID-based profile requests from handle-based ones.
_CREATOR_UUID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
    re.IGNORECASE,
)

# Strings that are never valid YouTube handles but frequently appear in URLs
# when JavaScript/template rendering emits an un-set variable (e.g. a JS `null`
# serialised into a URL template before the value has loaded).
_INVALID_HANDLE_SENTINELS: frozenset[str] = frozenset(
    {
        "null",
        "undefined",
        "none",
        "nan",
        "false",
        "true",
        "0",
    }
)


def _qs_redirect(target: str, req, status_code: int = 301) -> RedirectResponse:
    """Redirect to *target*, preserving any query params from the incoming request."""
    qs = req.url.query  # raw, already URL-encoded
    url = f"{target}?{qs}" if qs else target
    return RedirectResponse(url, status_code=status_code)


def _slug_redirect(handle: str, req, status_code: int = 301) -> RedirectResponse:
    """Redirect to the canonical /creators/@{handle} URL, preserving query params."""
    return _qs_redirect(f"/creators/@{handle}", req, status_code=status_code)


# ── Canonical creator profile route ──────────────────────────────────────────
#
# /creators/@{handle} is the SEO-canonical form.  The bare /creator/{...}
# routes below redirect here; this route renders the profile directly so
# Google indexes the handle URL rather than an opaque UUID.


@rt("/creators/@{handle}")
def creator_profile_by_handle(req, sess, handle: str):
    """Canonical creator profile page — /creators/@{handle}

    The leading ``@`` is a literal path character that discriminates this route
    from other /creators/* paths (top, like, suggest, …).  Starlette captures
    the text *after* the ``@`` as ``handle``.

    Call chain:
        main.py  @rt("/creators/@{handle}")
          └─ find_creator_by_handle(handle)               ← db.py
          └─ creator_profile_route(req, uuid, user_id)    ← routes/creators.py
               ├─ get_creator_stats(uuid)                  ← db.py
               ├─ render_creator_profile_page(creator)     ← views/creators.py
               └─ creator_profile_head(creator)            ← views/creators.py
    """
    normalized = handle.strip().lower()
    if normalized in _INVALID_HANDLE_SENTINELS:
        return _creator_not_found_response(req, sess, "That handle is not valid.")

    creator = find_creator_by_handle(handle)
    if not creator:
        display_handle = f"@{handle}"
        return _creator_not_found_response(
            req, sess, f"No creator with handle {display_handle!r} could be found."
        )

    creator_id = creator["id"]
    result = creator_profile_route(req, creator_id, user_id=sess.get("user_id") if sess else None)

    if isinstance(result, CreatorProfileResult):
        head_tags = creator_profile_head(result.creator)
        page = Titled(
            creator_profile_page_title(result.creator),
            Container(
                NavComponent(oauth, req, sess),
                result.body,
            ),
            *head_tags,
        )
        return _public_cached_response(sess, page, _CC_STD)

    return Titled(
        "Creator Profile - ViralVibes",
        Container(
            NavComponent(oauth, req, sess),
            result,
        ),
    )


@rt("/creator/{creator_id}")
def creator_profile(req, sess, creator_id: str):
    """Legacy /creator/{creator_id} path — issues 301 to the canonical handle URL.

    When ``creator_id`` is a UUID and the creator has a ``custom_url``, the
    request is permanently redirected to ``/creators/@{handle}``.  This makes
    the handle form the URL that Google indexes.

    When ``creator_id`` is a handle (with or without ``@``), it is resolved and
    redirected to ``/creators/@{handle}`` directly.

    Fallback: creators with no stored ``custom_url`` are still rendered at their
    UUID URL so no profiles become inaccessible during migration.

    Call chain (UUID with handle):
        main.py  @rt("/creator/{creator_id}")
          └─ get_creator_stats(creator_id)               ← db.py
               └─ 301 RedirectResponse → /creators/@{handle}

    Call chain (handle):
        main.py  @rt("/creator/{creator_id}")
          └─ find_creator_by_handle(creator_id)          ← db.py
               └─ 301 RedirectResponse → /creators/@{handle}

    Call chain (UUID without handle — fallback):
        main.py  @rt("/creator/{creator_id}")
          └─ creator_profile_route(req, creator_id, ...)  ← routes/creators.py
    """
    # Handle-based access: any path segment that doesn't look like a UUID is
    # treated as a creator handle.  Both "@mrbeast" and "mrbeast" are accepted;
    # _normalize_creator_handle (inside find_creator_by_handle) strips "@" and
    # lower-cases before the DB lookup.
    if not _CREATOR_UUID_RE.match(creator_id):
        # Handle path: resolve, then redirect to canonical /creators/@{handle}.
        # Both "@mrbeast" and "mrbeast" are accepted.
        normalized_creator_id = creator_id.strip().lower().lstrip("@")
        if normalized_creator_id in _INVALID_HANDLE_SENTINELS:
            return _creator_not_found_response(req, sess, "That handle is not valid.")
        creator = find_creator_by_handle(creator_id)
        if not creator:
            display_handle = f"@{creator_id.lstrip('@')}"
            return _creator_not_found_response(
                req, sess, f"No creator with handle {display_handle!r} could be found."
            )
        handle = (creator.get("custom_url") or "").lstrip("@").lower()
        if handle:
            return _slug_redirect(handle, req)
        # No handle stored yet — fall back to UUID URL.
        return RedirectResponse(f"/creator/{creator['id']}", status_code=301)

    # UUID path: redirect to canonical handle URL when one exists.
    # get_creator_stats is a lightweight primary-key lookup that also gives us
    # custom_url, avoiding a double-query on the rendering path for UUID→handle.
    creator_row = get_creator_stats(creator_id)
    if creator_row:
        handle = (creator_row.get("custom_url") or "").lstrip("@").lower()
        if handle:
            return _slug_redirect(handle, req)

    # Fallback: creator has no handle (or not found) — render at UUID URL.
    result = creator_profile_route(req, creator_id, user_id=sess.get("user_id") if sess else None)

    if isinstance(result, CreatorProfileResult):
        head_tags = creator_profile_head(result.creator)
        page = Titled(
            creator_profile_page_title(result.creator),
            Container(
                NavComponent(oauth, req, sess),
                result.body,
            ),
            *head_tags,
        )
        return _public_cached_response(sess, page, _CC_STD)

    return Titled(
        "Creator Profile - ViralVibes",
        Container(
            NavComponent(oauth, req, sess),
            result,
        ),
    )


@rt("/creator/{creator_id}/videos/request", methods=["POST"])
def creator_video_snapshot_request(req, sess, creator_id: str):
    from routes.creators import request_creator_video_snapshot_route

    return request_creator_video_snapshot_route(req, sess, creator_id)


@rt("/creator/{creator_id}/favourite", methods=["POST"])
def creator_favourite(req, sess, creator_id: str):
    """
    HTMX endpoint — toggle favourite state for a creator.

    POST /creator/{uuid}/favourite

    Call chain:
        main.py  @rt("/creator/{creator_id}/favourite")
          └─ toggle_favourite_route(req, sess, creator_id)  ← routes/creators.py
               ├─ is_creator_favourited(user_id, creator_id) ← db.py
               ├─ add_favourite_creator / remove_favourite_creator ← db.py
               └─ render_favourite_button(creator_id, is_favourited) ← views/creators.py

    Returns an HTMX partial (the updated FavouriteButton) for in-place swap.
    Requires authentication — returns 401 if not logged in.
    """
    return toggle_favourite_route(req, sess, creator_id)


@rt("/creators/@{handle}/blueprint")
def creator_blueprint_by_handle(req, sess, handle: str):
    """Redirect /creators/@{handle}/blueprint → /creator/{uuid}/blueprint.

    Ensures blueprint URLs using the handle form work while the blueprint
    renderer still operates on UUID paths.  Internal links will be updated
    in PR2 to generate handle-form blueprint URLs directly.
    """
    creator = find_creator_by_handle(handle)
    if not creator:
        return _creator_not_found_response(
            req, sess, f"No creator with handle '@{handle}' could be found."
        )
    creator_id = creator["id"]
    return _qs_redirect(f"/creator/{creator_id}/blueprint", req, status_code=302)


@rt("/creator/{creator_id}/blueprint")
def creator_blueprint(req, sess, creator_id: str):
    """
    GET /creator/{uuid}/blueprint — Growth Blueprint page.

    Call chain:
        main.py  @rt("/creator/{creator_id}/blueprint")
          └─ blueprint_route(req, creator_id, user_id)  ← routes/creators.py
               ├─ get_creator_stats(creator_id)          ← db.py
               ├─ get_category_peer_benchmarks(category) ← db.py
               ├─ signals_from_row(row, ...)             ← utils/blueprint.py
               ├─ score_all_actions(signals)             ← utils/blueprint.py
               └─ render_blueprint_page(...)             ← views/blueprint.py
    """
    auth = sess.get("auth") if sess else None
    channel_name = req.query_params.get("name", "Growth Blueprint")
    page_content = blueprint_route(req, creator_id, auth=auth)
    page = Titled(
        f"{channel_name} — Growth Blueprint — ViralVibes",
        Container(
            NavComponent(oauth, req, sess),
            page_content,
        ),
    )
    return _public_cached_response(sess, page, _CC_STD)


@rt("/compare")
def compare_creators(req, sess):
    """GET /compare?a=<uuid>&b=<uuid> — side-by-side creator comparison."""
    user_id = sess.get("user_id") if sess else None
    page_content = compare_creators_route(req, user_id=user_id)
    return Titled(
        "Creator Comparison — ViralVibes",
        Container(
            NavComponent(oauth, req, sess),
            page_content,
        ),
    )


@rt("/lists/language/{language_code}/more")
def lists_language_more(req, sess, language_code: str):
    """HTMX partial — load more creators for a specific language."""
    req.language_code = language_code.lower()
    return language_detail_more_route(req)


@rt("/creators/add")
async def add_creator(req, sess):
    """POST /creators/add - Add creator by handle to database

    PROTECTED: Requires authentication to prevent abuse/quota spam.
    Authenticated users can submit creators for discovery.
    """

    # Require authentication - prevents unauthenticated spam
    auth = sess.get("auth") if sess else None
    user_id = sess.get("user_id") if sess else None

    if not auth:
        logger.warning("[AddCreator] Unauthorized submission attempt")
        if sess:
            sess["intended_url"] = "/creators"
        return RedirectResponse("/login", status_code=303)

    if not user_id:
        logger.warning("[AddCreator] User auth present but no user_id")
        return Response("User identification failed", status_code=401)

    try:
        # Get form data
        form = await req.form()
        handle = form.get("handle")
        channel_id = form.get("channel_id")
        channel_name = form.get("channel_name")
        custom_url = form.get("custom_url")
        thumbnail = form.get("thumbnail")

        logger.info(f"[AddCreator] User {user_id} adding creator: {handle} (ID: {channel_id})")

        # Add to database and queue for sync
        creator_id = add_creator_by_handle(
            handle=handle,
            channel_id=channel_id,
            channel_name=channel_name,
            custom_url=custom_url,
            channel_thumbnail_url=thumbnail,
        )

        if creator_id:
            logger.info(
                f"[AddCreator] Successfully added creator {handle} (UUID: {creator_id}) by user {user_id}"
            )
            # Redirect to creators page to show the new creator
            # Use search to filter to just this creator
            return RedirectResponse(
                f"/creators?search={quote_plus(handle)}",
                status_code=303,
            )
        else:
            logger.error(f"[AddCreator] Failed to add creator {handle}")
            return RedirectResponse("/creators", status_code=303)

    except Exception as e:
        logger.exception(f"[AddCreator] Error adding creator: {e}")
        return RedirectResponse("/creators", status_code=303)


@rt("/me/dashboards")
def my_dashboards(
    req, sess, htmx: HtmxHeaders, search: str = "", sort: str = "recent", page: int = 1
):
    """User's personal dashboards page - PROTECTED route"""

    _PAGE_SIZE = 12

    # Extract user info
    user_id = sess.get("user_id") if sess else None
    auth = sess.get("auth") if sess else None
    user_name = sess.get("user_name", "User") if sess else "User"

    # Auth check
    if not auth or not user_id:
        sess["intended_url"] = str(req.url.path)
        return RedirectResponse("/login", status_code=303)

    # Also resume after a login flow that returned directly to this page.
    redirect = _submit_deferred_playlist(sess, user_id)
    if redirect is not None:
        return redirect

    # Fetch all matching dashboards (search/sort applied in DB), paginate in Python
    offset = (page - 1) * _PAGE_SIZE
    dashboards_page = get_user_dashboards(
        user_id,
        search=search,
        sort=sort,
        limit=_PAGE_SIZE + 1,
        offset=offset,
    )
    page_items = dashboards_page[:_PAGE_SIZE]
    has_more = len(dashboards_page) > _PAGE_SIZE

    # HTMX load-more: return only new rows + OOB button replacement
    if htmx and page > 1:
        return render_dashboard_page_partial(page_items, has_more, page, search, sort)

    plan_info = get_user_plan(user_id)
    billing_info = plan_info
    if plan_info.get("plan", "free") == "free":
        billing_info = get_latest_canceled_subscription(user_id) or plan_info
    plan = plan_info.get("plan", "free")
    fav_creators = get_favourite_creators_with_stats(user_id) if plan in ("pro", "agency") else []
    fav_lists = get_user_favourite_lists(user_id)

    return Titled(
        f"{user_name}'s Dashboards - YouTube",
        Container(
            NavComponent(oauth, req, sess),
            render_my_dashboards_page(
                dashboards=page_items,
                user_name=user_name,
                search=search,
                sort=sort,
                plan_info=plan_info,
                billing_info=billing_info,
                fav_creators=fav_creators,
                fav_lists=fav_lists,
                has_more=has_more,
                page=page,
            ),
        ),
    )


@rt("/me/favourite-list", methods=["POST"])
def toggle_favourite_list(req, sess, list_key: str = "", list_label: str = "", list_url: str = ""):
    """
    POST /me/favourite-list — toggle a curated list bookmark.

    Returns the replacement _list_heart_btn form so HTMX can swap it in place.
    Requires authentication; redirects to /login if not logged in.
    """
    user_id = sess.get("user_id") if sess else None
    auth = sess.get("auth") if sess else None

    if not auth or not user_id:
        return RedirectResponse("/login", status_code=303)

    # Validate inputs (list_key is further validated inside add_favourite_list)
    if not list_key:
        return Response(status_code=400)
    # Clamp label/url lengths as a safety measure
    list_label = list_label.strip()[:100]
    list_url = list_url.strip()[:200]

    # Determine current state and toggle
    fav_keys = get_user_favourite_list_keys(user_id)
    is_currently_fav = list_key in fav_keys

    if is_currently_fav:
        remove_favourite_list(user_id, list_key)
        new_fav = False
    else:
        ok = add_favourite_list(user_id, list_key, list_label, list_url)
        new_fav = ok  # False if validation failed

    return _list_heart_btn(list_key, list_label, list_url, new_fav, authenticated=True)


@rt("/me/favourites/export.csv")
@rt("/me/favourites/export")
def me_favourites_export(req, sess):
    """Export the user's saved creators as a CSV file."""
    user_id = sess.get("user_id") if sess else None
    if not user_id:
        return RedirectResponse("/login", status_code=303)

    creators = get_user_favourite_creators(user_id)

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(
        [
            "channel_name",
            "channel_id",
            "channel_url",
            "custom_url",
            "current_subscribers",
            "current_view_count",
            "current_video_count",
            "primary_category",
            "country_code",
            "language",
            "quality_grade",
            "engagement_score",
            "sub_growth_30d",
            "view_growth_30d",
            "last_synced_at",
        ]
        + TOPIC_EXPORT_HEADERS
    )
    for c in creators:
        channel_id = c.get("channel_id") or ""
        channel_url = c.get("channel_url") or (
            f"https://www.youtube.com/channel/{channel_id}" if channel_id else ""
        )
        writer.writerow(
            [
                c.get("channel_name") or "",
                channel_id,
                channel_url,
                c.get("custom_url") or "",
                c.get("current_subscribers") or 0,
                c.get("current_view_count") or 0,
                c.get("current_video_count") or 0,
                c.get("primary_category") or "",
                c.get("country_code") or "",
                c.get("language") or "",
                c.get("quality_grade") or "",
                c.get("engagement_score") or "",
                c.get("sub_growth_30d") or "",
                c.get("view_growth_30d") or "",
                c.get("last_synced_at") or "",
            ]
            + list(creator_topic_export_fields(c).values())
        )

    return StarletteResponse(
        content=buf.getvalue(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": 'attachment; filename="saved-creators.csv"'},
    )


@rt("/me/favourites")
def me_favourites(req, sess):
    """User's bookmarked creators page — PROTECTED route.

    Call chain:
        main.py  @rt("/me/favourites")
          └─ get_user_favourite_creators(user_id)  ← db.py
          └─ render_favourites_page(creators, user_name)  ← views/favourites.py
    """
    user_id = sess.get("user_id") if sess else None
    auth = sess.get("auth") if sess else None
    user_name = sess.get("user_name", "User") if sess else "User"

    if not auth or not user_id:
        # In test mode, require_auth is skipped; fall back to a sentinel id
        if IS_TESTING:
            user_id = user_id or "test-user-id"
        else:
            sess["intended_url"] = "/me/favourites"
            return RedirectResponse("/login", status_code=303)

    creators = get_user_favourite_creators(user_id)

    return Titled(
        "Saved Creators - ViralVibes",
        Container(
            NavComponent(oauth, req, sess),
            render_favourites_page(creators=creators, user_name=user_name),
        ),
    )


@rt("/me/outreach/export")
def me_outreach_export(req, sess):
    """Export saved creators with public emails for external outreach tools.

    NOTE: URL deliberately omits the `.csv` extension because FastHTML's
    `fast_app(...)` auto-registers a catch-all static route
    `/{fname:path}.{ext:static}` that captures any path ending in a known
    static extension (including `csv`) BEFORE user routes. The handler still
    sets `Content-Disposition: attachment; filename=...csv`.
    """
    return outreach_export_route(req, sess)


@rt("/me/outreach/import-list", methods=["POST"])
def me_outreach_import_list(req, sess, list_key: str = "", limit: str = "25"):
    """Bulk-save creators from a saved curated list into the outreach pool."""
    return outreach_import_list_route(req, sess, list_key=list_key, limit=limit)


@rt("/me/outreach")
def me_outreach(req, sess):
    """Saved creator outreach workspace."""
    page_content = outreach_route(req, sess)
    if isinstance(page_content, RedirectResponse):
        return page_content
    return Titled(
        "Outreach - ViralVibes",
        Container(
            NavComponent(oauth, req, sess),
            page_content,
        ),
    )


@rt("/billing/checkout", methods=["POST"])
async def checkout(req, sess):
    """Create Stripe Checkout session — redirects to Stripe-hosted page."""
    return await billing_checkout(req, sess)


@rt("/billing/checkout/begin")
async def checkout_begin(req, sess, plan: str = "pro", interval: str = "year"):
    """Resume checkout after login — redirected here via intended_url."""
    return await billing_checkout_begin(req, sess, plan=plan, interval=interval)


@rt("/billing/success")
def billing_success(req, sess, session_id: str = ""):
    """Post-checkout landing page — verifies from DB that subscription is active."""
    content = billing_success_content(req, sess, session_id)
    if isinstance(content, Response):
        return content
    return Titled(
        "Subscription Active — ViralVibes",
        Container(
            NavComponent(oauth, req, sess),
            content,
            cls=ContainerT.xl,
        ),
    )


@rt("/billing/portal")
def portal(req, sess):
    """Open Stripe Customer Portal for self-service billing management."""
    return billing_portal(req, sess)


@rt("/webhook", methods=["POST"])
async def webhook(req):
    """Stripe webhook endpoint — no auth, no session, raw body."""
    return await stripe_webhook(req)


@rt("/pricing")
def pricing(req, sess):
    """Pricing page — public route."""
    error = req.query_params.get("error", "")
    is_authenticated = bool(sess.get("auth"))
    page = Titled(
        "Pricing - ViralVibes",
        Container(
            NavComponent(oauth, req, sess),
            pricing_page_content(error=error, is_authenticated=is_authenticated),
            cls=ContainerT.xl,
        ),
        footer(),
    )
    # Skip cache when the page includes an error param so users see their
    # error message immediately (unrelated visitors still get the cached
    # error-free version).
    if error:
        return page
    return _public_cached_response(sess, page, _CC_STD)


@rt("/sponsor-rates")
def sponsor_rates(req, sess):
    """Static, public sponsor-rate reference page."""
    title = "YouTube Creator Sponsorship Asking Rates | ViralVibes"
    description = (
        "Review November 2026 YouTube creator sponsorship asking-rate medians by size and niche. "
        "Published asks are not closed prices."
    )
    page = (
        Title(title),
        *page_seo_tags(title, description, "/sponsor-rates"),
        Meta(name="robots", content="index, follow"),
        JsonLd(
            {
                "@context": "https://schema.org",
                "@type": "WebPage",
                "name": title,
                "description": description,
                "url": f"{SITE_BASE_URL}/sponsor-rates",
            }
        ),
        JsonLd(
            {
                "@context": "https://schema.org",
                "@type": "Dataset",
                "name": "ViralVibes YouTube creator sponsorship asking-rate benchmark",
                "description": (
                    "510 published YouTube creator sponsorship asking rates from 357 creators, "
                    "captured November 2026. Asking rates are not closed prices; only 6 closed "
                    "deals are in the set."
                ),
                "url": f"{SITE_BASE_URL}/sponsor-rates",
                "temporalCoverage": "2026-11",
                "variableMeasured": [
                    "Asking median in USD by creator size",
                    "Asking rate by niche",
                    "Closed-price observations",
                ],
            }
        ),
        Container(
            NavComponent(oauth, req, sess),
            sponsor_rates_content(),
            cls=ContainerT.xl,
        ),
        footer(responsive=True),
    )
    response = HTMLResponse(_render_page(page, include_landing_script=False))
    response.headers["Cache-Control"] = "private, no-store" if _is_authenticated(sess) else _CC_BLOG
    response.headers["Vary"] = "Cookie"
    return response


@rt("/terms")
def terms(req, sess):
    """Terms of Service — public route."""
    page = Titled(
        "Terms of Service - ViralVibes",
        Container(
            NavComponent(oauth, req, sess),
            terms_page_content(),
            cls=ContainerT.xl,
        ),
    )
    return _public_cached_response(sess, page, _CC_BLOG)


@rt("/privacy")
def privacy(req, sess):
    """Privacy Policy — public route."""
    page = Titled(
        "Privacy Policy - ViralVibes",
        Container(
            NavComponent(oauth, req, sess),
            privacy_page_content(),
            cls=ContainerT.xl,
        ),
    )
    return _public_cached_response(sess, page, _CC_BLOG)


def _find_monetization_creator(channel_input):
    if channel_input.kind == "id":
        return find_creator_by_channel_id(channel_input.value)

    if channel_input.kind == "handle":
        creator = find_creator_by_handle(channel_input.value)
        if creator:
            return creator
    elif channel_input.kind != "name":
        return None

    normalized_name = channel_input.value.strip().casefold()
    exact_matches = [
        candidate
        for candidate in get_creator_search_suggestions(channel_input.value, limit=8)
        if str(candidate.get("channel_name") or "").strip().casefold() == normalized_name
    ]
    if len(exact_matches) != 1:
        return None
    creator_id = exact_matches[0].get("id")
    if not creator_id:
        return exact_matches[0]
    return find_creator_by_id(str(creator_id)) or exact_matches[0]


def _monetization_comparison(result, metrics: StudioMetrics) -> YPPTargetComparison:
    if (
        metrics.qualified_watch_hours_365d is None
        and metrics.qualified_shorts_views_90d is None
        and result.cached_public_thresholds
    ):
        try:
            return YPPTargetComparison(**result.cached_public_thresholds)
        except TypeError:
            pass
    return compare_ypp_targets(result, metrics)


def _lookup_monetization(channel: str):
    """Read cached results, queue a known creator sync, or submit a new creator."""
    channel_input = parse_channel_input(channel)
    creator = _find_monetization_creator(channel_input)

    if creator:
        cached_result = build_creator_signals_from_cache(creator)
        if cached_result:
            return cached_result, False, ""
        creator_id = creator.get("id")
        if creator_id and queue_creator_sync(str(creator_id), source="monetization_checker"):
            return None, True, ""
        return None, False, "The creator sync could not be queued. Please try again shortly."

    if channel_input.kind == "name":
        return (
            None,
            False,
            "No exact channel name match. Select a suggestion or enter a channel URL or @handle.",
        )

    queued, message, creator_id = queue_creator_add_request(
        channel_input.value,
        None,
        source="monetization_checker",
    )
    if creator_id:
        creator = find_creator_by_id(str(creator_id))
        cached_result = build_creator_signals_from_cache(creator) if creator else None
        if cached_result:
            return cached_result, False, ""
        if queue_creator_sync(str(creator_id), source="monetization_checker"):
            return None, True, ""
    if queued:
        return None, True, ""
    return None, False, message


def _lookup_monetization_status(channel: str) -> dict:
    """Read cache and job state for a checker request already submitted."""
    channel_input = parse_channel_input(channel)
    creator = _find_monetization_creator(channel_input)
    request_status = None
    if not creator:
        if channel_input.kind == "name":
            return {"status": "failed"}
        request_status = get_creator_add_request_status(channel_input.value)
        if request_status and request_status.get("status") == "failed":
            return {"status": "failed"}
        creator_id = (request_status or {}).get("creator_id")
        if creator_id:
            creator = find_creator_by_id(str(creator_id))
        if not creator:
            return {
                "status": "processing",
                "created_at": (request_status or {}).get("created_at"),
                "started": bool((request_status or {}).get("started_at")),
            }

    if creator.get("archived_at"):
        return {"status": "failed"}

    cached_result = build_creator_signals_from_cache(creator)
    if cached_result:
        return {"status": "ready", "signals": cached_result}

    creator_id = str(creator.get("id") or "")
    job = get_creator_sync_job_status(creator_id) if creator_id else None
    if job and job.get("status") == "failed":
        return {"status": "failed"}
    if job and job.get("status") == "completed":
        refreshed_creator = find_creator_by_id(creator_id)
        cached_result = (
            build_creator_signals_from_cache(refreshed_creator) if refreshed_creator else None
        )
        if cached_result:
            return {"status": "ready", "signals": cached_result}
        return {"status": "failed"}
    return {
        "status": "processing",
        "created_at": (job or {}).get("created_at") or (request_status or {}).get("created_at"),
        "started": bool((job or {}).get("started_at") or (request_status or {}).get("started_at")),
    }


def _parse_studio_metric(params, key: str, maximum: int) -> int | None:
    raw = str(params.get(key) or "").strip()
    if not raw:
        return None
    if not re.fullmatch(r"[0-9]+", raw):
        raise MonetizationLookupError(
            "Enter whole-number Studio metrics within the displayed limits."
        )
    try:
        value = int(raw)
    except ValueError as exc:
        raise MonetizationLookupError(
            "Enter whole-number Studio metrics within the displayed limits."
        ) from exc
    if value > maximum:
        raise MonetizationLookupError(
            "Enter whole-number Studio metrics within the displayed limits."
        )
    return value


@rt("/tools")
def tools_index(req, sess):
    """Send the tools landing path to the existing public checker."""
    return RedirectResponse("/tools/youtube-monetization-checker", status_code=301)


@rt("/tools/youtube-monetization-checker", methods=["GET", "POST"])
async def youtube_monetization_checker(req, sess):
    """Public YouTube Partner Program signal comparison."""
    studio_submission = False
    form = None
    if req.method == "POST":
        form = await req.form()
        channel = str(form.get("channel") or "").strip()
        studio_submission = "watch_hours" in form or "shorts_views" in form
        if not studio_submission:
            return RedirectResponse(
                f"/tools/youtube-monetization-checker?channel={quote_plus(channel)}",
                status_code=303,
            )
    else:
        channel = str(req.query_params.get("channel") or "").strip()

    params = form if studio_submission else {}
    error = ""
    result = None
    pending = False
    metrics = StudioMetrics()
    comparison = None
    if channel:
        try:
            metrics = StudioMetrics(
                qualified_watch_hours_365d=_parse_studio_metric(params, "watch_hours", 100_000_000),
                qualified_shorts_views_90d=_parse_studio_metric(
                    params, "shorts_views", 1_000_000_000
                ),
            )
            result, pending, error = await asyncio.to_thread(_lookup_monetization, channel)
            if result:
                comparison = _monetization_comparison(result, metrics)
        except MonetizationLookupError as exc:
            error = str(exc)
        except Exception:
            logger.exception("[MonetizationChecker] Lookup failed")
            error = "The channel lookup failed. Please try again."

    title = "YouTube Monetization Checker | ViralVibes"
    page = Titled(
        title,
        *page_seo_tags(
            title,
            "Compare public YouTube signals and user-entered Studio metrics with published YPP thresholds.",
            "/tools/youtube-monetization-checker",
        ),
        Container(
            NavComponent(oauth, req, sess),
            monetization_checker_page(
                channel,
                error,
                result,
                metrics,
                comparison,
                monetization_pending(channel, metrics=metrics) if pending else None,
            ),
            cls=ContainerT.xl,
        ),
        footer(),
    )
    cache_policy = "no-store" if pending or error or studio_submission else _CC_MONETIZATION
    return _public_cached_response(sess, page, cache_policy)


@rt("/tools/youtube-monetization-checker/status", methods=["GET", "POST"])
async def youtube_monetization_checker_status(req):
    """Read-only HTMX poll for worker-backed public channel signals."""
    form = await req.form() if req.method == "POST" else None
    params = form if form is not None else {}
    channel = str(
        (form.get("channel") if form is not None else req.query_params.get("channel")) or ""
    ).strip()
    try:
        metrics = StudioMetrics(
            qualified_watch_hours_365d=_parse_studio_metric(params, "watch_hours", 100_000_000),
            qualified_shorts_views_90d=_parse_studio_metric(params, "shorts_views", 1_000_000_000),
        )
        state = await asyncio.to_thread(_lookup_monetization_status, channel)
    except MonetizationLookupError:
        return monetization_failed(), HttpHeader("Cache-Control", "no-store")
    if state["status"] == "ready":
        fragment = monetization_result(
            state["signals"],
            channel,
            metrics,
            _monetization_comparison(state["signals"], metrics),
        )
    elif state["status"] == "failed":
        fragment = monetization_failed()
    elif state["status"] == "processing":
        fragment = monetization_pending(
            channel,
            created_at=state.get("created_at"),
            started=state.get("started", False),
            metrics=metrics,
        )
    else:
        fragment = monetization_failed()
    return fragment, HttpHeader("Cache-Control", "no-store")


@rt("/methodology")
def methodology(req, sess):
    """Public explanation of creator ad-revenue estimates."""
    title = "Earnings Methodology | ViralVibes"
    page = Titled(
        title,
        *page_seo_tags(
            title,
            "How ViralVibes estimates monthly YouTube ad-revenue scenarios from public channel data, including the assumptions and limitations.",
            "/methodology",
        ),
        Container(
            NavComponent(oauth, req, sess),
            methodology_page_content(),
            cls=ContainerT.xl,
        ),
        footer(),
    )
    return _public_cached_response(sess, page, _CC_BLOG)


@rt("/about")
def about(req, sess):
    """About page — public route."""
    page = Titled(
        "About ViralVibes",
        Container(
            NavComponent(oauth, req, sess),
            about_page_content(),
            cls=ContainerT.xl,
        ),
        footer(),
    )
    return _public_cached_response(sess, page, _CC_BLOG)


def _comparison_page(slug: str, canonical_path: str, req, sess):
    post = get_comparison_page(slug)
    if post is None:
        return _branded_not_found_response(req, sess)
    title = f"{post.title} | ViralVibes"
    is_published_comparison = slug in {"modash", "channel-crawler"}
    indexable_tags = (
        (
            Meta(name="robots", content="index, follow"),
            JsonLd(
                {
                    "@context": "https://schema.org",
                    "@type": "WebPage",
                    "name": title,
                    "description": post.excerpt,
                    "url": f"{SITE_BASE_URL}{canonical_path}",
                }
            ),
        )
        if is_published_comparison
        else ()
    )
    page = (
        Title(title),
        *page_seo_tags(title, post.excerpt, canonical_path),
        *indexable_tags,
        Main(
            Container(
                NavComponent(oauth, return_url=canonical_path),
                Div(
                    (
                        A(
                            "All alternatives",
                            href="/alternatives",
                            cls="text-sm text-primary hover:underline",
                        )
                        if canonical_path != "/alternatives"
                        else None
                    ),
                    H1(post.title, cls="text-3xl md:text-4xl font-bold text-foreground mt-5 mb-4"),
                    (
                        P(post.excerpt, cls="text-lg text-muted-foreground mb-8")
                        if post.excerpt
                        else None
                    ),
                    Div(from_md(post.content), cls="max-w-full overflow-x-auto"),
                    (
                        A(
                            "View ViralVibes pricing",
                            href="/pricing",
                            cls=(
                                "inline-flex min-h-11 items-center justify-center rounded-md "
                                "bg-red-600 px-5 py-3 text-sm font-semibold text-white "
                                "hover:bg-red-700 focus-visible:outline focus-visible:outline-2 "
                                "focus-visible:outline-offset-2 focus-visible:outline-red-600 mt-5"
                            ),
                        )
                        if is_published_comparison
                        else None
                    ),
                    cls="max-w-3xl mx-auto px-4 py-10",
                ),
                cls=ContainerT.xl,
            ),
            footer(responsive=True),
        ),
    )
    response = HTMLResponse(_render_page(page, include_landing_script=False))
    # This page is rendered identically for every session, but SessionMiddleware
    # may still refresh an authenticated visitor's cookie. Do not let a response
    # carrying that cookie enter a shared cache.
    response.headers["Cache-Control"] = "private, no-store" if _is_authenticated(sess) else _CC_BLOG
    return response


@rt("/alternatives")
def alternatives(req, sess):
    return _comparison_page("alternatives", "/alternatives", req, sess)


@rt("/vs/{slug}")
def comparison_page(req, sess, slug: str):
    if slug not in COMPARISON_SLUGS:
        return _branded_not_found_response(req, sess)
    return _comparison_page(slug, f"/vs/{slug}", req, sess)


@rt("/blog")
def blog(req, sess):
    """Blog index — lists all posts; supports ?tag= filtering."""
    posts = get_posts(published_only=True)
    active_tag = req.query_params.get("tag") or None
    rss_link = Link(
        rel="alternate",
        type="application/rss+xml",
        title="ViralVibes Blog",
        href="/rss.xml",
    )
    page = Titled(
        "Blog — ViralVibes",
        *page_seo_tags(
            "ViralVibes Blog",
            "YouTube creator research, campaign strategy, and audience insights from ViralVibes.",
            "/blog",
        ),
        rss_link,
        Container(
            NavComponent(oauth, req, sess),
            blog_index_content(posts, active_tag=active_tag),
            cls=ContainerT.xl,
        ),
        footer(),
    )
    return _public_cached_response(sess, page, _CC_BLOG)


@rt("/rss.xml")
def rss_feed(req):
    """RSS 2.0 feed for published blog posts (no auth required)."""
    posts = get_posts(published_only=True)
    xml = build_rss_feed(posts, SITE_BASE_URL)
    return Response(
        xml,
        media_type="application/rss+xml; charset=utf-8",
        headers={"Cache-Control": _CC_RSS},
    )


@rt("/blog/{slug}")
def blog_post_route(req, sess, slug: str):
    """Individual blog post.  Placeholder posts render the coming-soon SVG."""
    post = get_post(slug)
    if post is None or (not post.placeholder and not post.is_published):
        page = Titled(
            "Post Not Found — ViralVibes",
            Container(
                NavComponent(oauth, req, sess),
                Div(
                    H1("Post not found", cls="text-2xl font-bold mb-4"),
                    P("That article doesn't exist yet.", cls="text-muted-foreground mb-6"),
                    A("← Back to Blog", href="/blog", cls="text-primary underline"),
                    cls="max-w-2xl mx-auto px-4 py-16",
                ),
                cls=ContainerT.xl,
            ),
            footer(),
        )
        return HTMLResponse(_render_page(page), status_code=404)
    if post.placeholder:
        return Titled(
            f"{post.title} — Coming Soon",
            Meta(name="robots", content="noindex, follow"),
            Container(
                NavComponent(oauth, req, sess),
                blog_coming_soon_content(
                    title=post.title,
                    subtitle=post.excerpt or ("This article is in progress — check back soon."),
                ),
                cls=ContainerT.xl,
            ),
            footer(),
        )
    seo_title = post.meta_title or post.title
    page_title = post.meta_title or f"{post.title} — ViralVibes Blog"
    page = Titled(
        page_title,
        *page_seo_tags(
            seo_title,
            post.meta_description,
            f"/blog/{post.slug}",
        ),
        Container(
            NavComponent(oauth, req, sess),
            blog_post_content(post),
            cls=ContainerT.xl,
        ),
        footer(),
    )
    return _public_cached_response(sess, page, _CC_BLOG)


@rt("/press")
def press(req, sess):
    """Press Kit — public route linked from the footer."""
    page = Titled(
        "Press Kit - ViralVibes",
        Container(
            NavComponent(oauth, req, sess),
            press_page_content(),
            cls=ContainerT.xl,
        ),
    )
    return _public_cached_response(sess, page, _CC_BLOG)


@rt("/contact", methods=["GET", "POST"])
async def contact(req, sess):
    """Contact page — public route with form submission."""
    if req.method == "POST":
        # post_contact returns a Div with id="contact-form-region" so an
        # HTMX outerHTML swap targets it precisely. For a non-JS browser
        # doing a full-page POST (progressive enhancement), wrap the
        # fragment in the standard page chrome so the user lands on a
        # complete page rather than a bare fragment.
        fragment = await post_contact(req, sess)
        if (req.headers.get("hx-request") or "").lower() == "true":
            return fragment
        return Titled(
            "Contact Us - ViralVibes",
            Container(
                NavComponent(oauth, req, sess),
                fragment,
                cls=ContainerT.xl,
            ),
            footer(),
        )
    # GET request — render the form
    page = Titled(
        "Contact Us - ViralVibes",
        Container(
            NavComponent(oauth, req, sess),
            contact_page_content(),
            cls=ContainerT.xl,
        ),
        footer(),
    )
    return _public_cached_response(sess, page, _CC_BLOG)


# ============================================================================
# Admin Dashboard
# ============================================================================


@rt("/admin")
def admin(req, sess):
    """Admin dashboard — protected by OAuth user ID or ADMIN_TOKEN."""
    content = admin_get(req, sess)
    # admin_get returns a Response (401) or FT content — only wrap FT in the layout
    if isinstance(content, Response):
        return content
    return Titled(
        "Admin — ViralVibes",
        Container(
            NavComponent(oauth, req, sess),
            content,
        ),
    )


@rt("/admin/jobs")
def admin_jobs(req, sess):
    """Admin jobs fragment — HTMX endpoint for job table refresh."""
    return admin_jobs_fragment(req, sess)


@rt("/admin/rescue-quota-jobs", methods=["POST"])
def admin_rescue_quota(req, sess):
    """Reset all quota-failed jobs back to pending."""
    return admin_rescue_quota_jobs(req, sess)


@rt("/api/admin/creator-history/import", methods=["POST"])
async def admin_import_creator_history(req, sess):
    """Import licensed historical channel metrics using a dedicated bearer token."""
    return await import_creator_metric_history_route(req)


@rt("/admin/outreach/export")
def admin_outreach_export(req, sess):
    """Admin bulk export: all creators with contact info (email-only for file size).

    NOTE: URL deliberately omits the `.csv` extension because FastHTML's
    `fast_app(...)` auto-registers a catch-all static route
    `/{fname:path}.{ext:static}` that captures any path ending in a known
    static extension (including `csv`) BEFORE user routes. The handler still
    sets `Content-Disposition: attachment; filename=...csv` so the downloaded
    file has the correct extension.
    """
    return admin_outreach_export_route(req, sess)


# ============================================================================
# Sitemap — live route with 24-hour in-process cache
# Static routes are imported from services.sitemap (single source of truth shared
# with scripts/generate_sitemap.py and verified by scripts/verify_sitemap.py).
# ============================================================================


@rt("/favicon.ico")
def favicon_ico():
    return FileResponse("public/favicon.ico", media_type="image/vnd.microsoft.icon")


_favicon_route = next(
    route for route in app.router.routes if getattr(route, "path", None) == "/favicon.ico"
)
app.router.routes.remove(_favicon_route)
app.router.routes.insert(0, _favicon_route)

_SITEMAP_CACHE: dict = {"xml": None, "generated_at": None}
_SITEMAP_CACHE_TTL = 21_600  # 6 hours — aligns with worker cycle


def _build_sitemap_xml() -> str:
    """Build sitemap from public, crawlable routes only."""
    return build_sitemap_xml()


@rt("/sitemap.xml")
def sitemap_xml(req):
    """GET /sitemap.xml — dynamic sitemap, cached in-process for 24 h."""
    now = _time_module.monotonic()
    generated_at = _SITEMAP_CACHE.get("generated_at")
    if (
        _SITEMAP_CACHE["xml"] is None
        or generated_at is None
        or (now - generated_at) > _SITEMAP_CACHE_TTL
    ):
        _SITEMAP_CACHE["xml"] = _build_sitemap_xml()
        _SITEMAP_CACHE["generated_at"] = now

    return Response(
        content=_SITEMAP_CACHE["xml"],
        media_type="application/xml",
        headers={"Cache-Control": "public, max-age=3600"},
    )


_sitemap_route = next(
    route for route in app.router.routes if getattr(route, "path", None) == "/sitemap.xml"
)
app.router.routes.remove(_sitemap_route)
app.router.routes.insert(0, _sitemap_route)


# ============================================================================
# Run the app
# ============================================================================

serve()
