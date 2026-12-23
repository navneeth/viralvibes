"""
Integration tests for main application endpoints.

Test Organization:
1. Public Endpoints (index, newsletter)
2. URL Validation & Preview (/validate/url, /validate/preview)
3. Job Submission (/submit-job)
4. Job Progress (/job-progress)
5. Dashboard (/d/{id})
"""

import json
import re
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Optional
from unittest.mock import MagicMock, patch

import pytest
from starlette.testclient import TestClient

import db
import main
from constants import KNOWN_PLAYLISTS, JobStatus
from db import (
    get_dashboard_event_counts,
    get_job_progress,
    record_dashboard_event,
    set_supabase_client,
)
from utils import compute_dashboard_id

# Use a real playlist URL from constants for testing
TEST_PLAYLIST_URL = KNOWN_PLAYLISTS[0]["url"]


# ============================================================
# Fixtures
# ============================================================


@pytest.fixture
def client():
    """Unauthenticated test client."""
    return TestClient(main.app)


def make_test_preview_data():
    """Create consistent preview data for tests."""
    return {
        "title": "Test Playlist",
        "channel_name": "Test Channel",
        "thumbnail": "/test.jpg",
        "video_count": 100,
        "description": "Test description",
        "source": "cache",
    }


def make_test_job_data(
    status: str = JobStatus.PROCESSING,
    progress: float = 0.25,
    error: str | None = None,
):
    """Create consistent job data for tests."""
    return {
        "id": "test-job-123",
        "status": status,
        "progress": progress,
        "started_at": (datetime.utcnow() - timedelta(seconds=30)).isoformat(),
        "error": error,
    }


# ============================================================
# Test Class 1: Public Endpoints
# ============================================================


class TestPublicEndpoints:
    """Tests for publicly accessible endpoints."""

    def test_index_renders(self, client):
        """Test homepage loads successfully."""
        r = client.get("/")
        assert r.status_code == 200
        assert "ViralVibes" in r.text or "Decode YouTube virality" in r.text

    def test_tools_landing_redirects_to_existing_checker(self, client):
        response = client.get("/tools", follow_redirects=False)

        assert response.status_code == 301
        assert response.headers["location"] == "/tools/youtube-monetization-checker"
        checker = client.get(response.headers["location"])
        assert checker.status_code == 200

    def test_country_and_category_lists_link_to_sponsor_rates(self, client, monkeypatch):
        from views.lists import render_category_detail_page, render_country_detail_page

        monkeypatch.setattr(
            main,
            "country_detail_route",
            lambda *_args: (render_country_detail_page("US", [], total_count=0), 0, False),
        )
        country = client.get("/lists/country/us")
        assert country.status_code == 200
        assert re.search(
            r'<a\b(?=[^>]*href="/sponsor-rates")[^>]*>Check sponsor rates</a>',
            country.text,
        )

        monkeypatch.setattr(main, "_resolve_strict_category_slug", lambda _slug: ("Gaming", False))
        monkeypatch.setattr(
            main,
            "category_detail_route",
            lambda *_args: (
                render_category_detail_page("gaming", [], total_count=0, category_name="Gaming"),
                0,
            ),
        )
        category = client.get("/lists/category/gaming")
        assert category.status_code == 200
        assert re.search(
            r'<a\b(?=[^>]*href="/sponsor-rates")[^>]*>Check sponsor rates</a>',
            category.text,
        )

    def test_root_favicon_serves_branded_ico(self, client):
        response = client.get("/favicon.ico")

        assert response.status_code == 200
        assert response.headers["content-type"].startswith("image/vnd.microsoft.icon")
        assert response.content[:4] == b"\x00\x00\x01\x00"

    def test_index_includes_brand_site_and_organization_json_ld(self, client):
        response = client.get("/")
        head, body = response.text.split("</head>", 1)
        json_ld_blocks = re.findall(
            r'<script[^>]*type="application/ld\+json"[^>]*>(.*?)</script>',
            head,
            re.DOTALL,
        )
        structured_data = [json.loads(block) for block in json_ld_blocks]
        website = next(item for item in structured_data if item.get("@type") == "WebSite")
        organization = next(item for item in structured_data if item.get("@type") == "Organization")

        assert response.text.count("<h1") == 1
        assert 'rel="canonical"' in head
        assert 'name="description"' in head
        assert 'property="og:title"' in head
        assert 'name="twitter:card"' in head
        assert head.count('type="application/ld+json"') == 2
        assert "application/ld+json" not in body
        assert re.search(r'<link\b(?=[^>]*rel="icon")(?=[^>]*href="/favicon\.ico")[^>]*>', head)
        assert re.search(
            r'<link\b(?=[^>]*rel="icon")(?=[^>]*href="/static/ViralVibes_Logo\.png")[^>]*>',
            head,
        )
        assert 'rel="apple-touch-icon"' in head
        assert website["name"] == "ViralVibes"
        assert website["url"] == f"{main.SITE_BASE_URL}/"
        assert organization["logo"]["url"] == (f"{main.SITE_BASE_URL}/static/ViralVibes_Logo.png")
        assert set(organization["sameAs"]) == set(main.SOCIALS.values())

    def test_analysis_page_has_factual_title_and_sign_in_expectation(self, client):
        response = client.get("/analysis")
        assert response.status_code == 200
        assert "YouTube Playlist Analysis | ViralVibes" in response.text
        assert response.text.count("<h1") == 1
        assert response.text.count("<main") == 1
        assert (
            "Preview a playlist without an account. Create a free account to run the full analysis."
            in response.text
        )
        for claim in ("Instant Engagement", "Viral Score", "Instant Results", "watch-time"):
            assert claim not in response.text

    def test_methodology_page_is_public_and_explains_estimates(self, client):
        from utils.revenue_model import DEFAULT_PARAMETERS

        response = client.get("/methodology")

        assert response.status_code == 200
        assert "<title>Earnings Methodology | ViralVibes</title>" in response.text
        assert "brandingSettings.channel.country" in response.text
        assert "not a measure of where viewers live" in response.text
        assert "scenario" in response.text
        assert "not a probability" in response.text
        assert DEFAULT_PARAMETERS.version in response.text
        assert "support.google.com/youtube/answer/72902" in response.text
        assert "support.google.com/youtube/answer/12504220" in response.text
        assert "support.google.com/youtube/answer/9314357" in response.text
        for internal_detail in ("$1.70", "0.55 (tier 2)", "60% weight", "subscriber_exponent"):
            assert internal_detail not in response.text
        assert not re.search(r"<title>[^<]*\$\s?[\d,]+", response.text)

    def test_analysis_restored_sections_render_for_signed_in_user(self, monkeypatch):
        from fasthtml.common import to_xml

        from routes.analysis import analysis_page_content

        monkeypatch.setattr(
            "routes.analysis.get_user_dashboards",
            lambda *args, **kwargs: [{"dashboard_id": "saved", "title": "Saved playlist"}],
        )
        html = to_xml(analysis_page_content(user_id="user-1"))
        assert html.index("What you'll discover") < html.index("Sample playlists")
        assert html.index("Sample playlists") < html.index("Your recent analyses")
        assert "Calculated Engagement" in html
        assert "Duration Analysis" in html
        assert html.count("Sample playlists") == 1
        assert "Create a free account to run the full analysis." not in html

    def test_official_youtube_icon_is_served(self, client):
        from xml.etree import ElementTree

        response = client.get("/assets/icons/youtube-official-red.svg")
        assert response.status_code == 200
        assert "image/svg+xml" in response.headers["content-type"]
        assert ElementTree.fromstring(response.content).tag == "{http://www.w3.org/2000/svg}svg"

    def test_analysis_has_one_page_container(self, client):
        from html.parser import HTMLParser

        class Containers(HTMLParser):
            def __init__(self):
                super().__init__()
                self.count = 0

            def handle_starttag(self, tag, attrs):
                classes = dict(attrs).get("class", "").split()
                if tag == "div" and "uk-container-xl" in classes:
                    self.count += 1

        markup = Containers()
        markup.feed(client.get("/analysis").text)
        assert markup.count == 1

    def test_analysis_sample_is_one_native_button(self):
        from fasthtml.common import to_xml

        from routes.analysis import _sample_row

        html = to_xml(_sample_row({"title": "Sample", "url": TEST_PLAYLIST_URL}))
        assert html.count("<button") == 1
        assert 'type="button"' in html
        assert 'role="button"' not in html
        assert "dispatchEvent" in html
        assert "focus()" in html

    def test_newsletter_signup_success(self, client, monkeypatch):
        """Test successful newsletter signup."""
        # Mock Supabase client
        fake_client = SimpleNamespace()
        fake_client.table = lambda tbl: SimpleNamespace(
            insert=lambda payload: SimpleNamespace(
                execute=lambda: SimpleNamespace(data=[{"id": 1}])
            )
        )
        monkeypatch.setattr(main, "supabase_client", fake_client)

        r = client.post("/newsletter", data={"email": "test@example.com"})
        assert r.status_code == 200
        assert "Thanks for signing up" in r.text or "Thanks" in r.text

    def test_newsletter_signup_invalid_email(self, client):
        """Test newsletter signup with invalid email."""
        r = client.post("/newsletter", data={"email": "not-an-email"})
        # Should return validation error
        assert r.status_code in (200, 422)


# ============================================================
# Test Class: CDN caching paths produce complete HTML pages
# ============================================================


class TestCachingPaths:
    """Guard against the HTMLResponse(to_xml(...)) regression.

    Titled() returns a tuple of FT nodes.  FastHTML's response pipeline
    assembles these into Html(Head(*hdrs, ...), Body(...)) before serialising,
    which is what injects the app-level CSS/JS.  When a route bypasses the
    pipeline by calling HTMLResponse(to_xml(response)) directly it must use
    _render_page() instead of to_xml() — otherwise non-authenticated visitors
    receive a bare HTML fragment with no stylesheets.
    """

    def test_creators_anon_returns_complete_html(self, client):
        """Non-authenticated GET /creators must be a full HTML page, not a fragment."""
        r = client.get("/creators")
        assert r.status_code == 200
        html = r.text.lower()
        assert "<html" in html, "Response missing <html> — to_xml() fragment path active"
        assert "stylesheet" in html, "Response missing CSS link — app hdrs not injected"

    def test_lists_anon_returns_complete_html(self, client):
        """Non-authenticated GET /lists must be a full HTML page, not a fragment."""
        r = client.get("/lists")
        assert r.status_code == 200
        html = r.text.lower()
        assert "<html" in html, "Response missing <html> — to_xml() fragment path active"
        assert "stylesheet" in html, "Response missing CSS link — app hdrs not injected"


# ============================================================
# Test Class: Country/category detail page title count suffix
# ============================================================


class TestListPageTitleCounts:
    """Guard the conditional count-suffix in country and category detail titles.

    The route handlers inject ' (N,NNN channels)' into the <title> when the
    DB returns a non-zero creator count, and omit it entirely when the count
    is zero.  These tests monkeypatch the route functions to control the
    returned count without hitting the database.
    """

    def test_country_title_includes_count_when_nonzero(self, client, monkeypatch):
        """Title must contain the comma-formatted count when route returns > 0."""
        monkeypatch.setattr(main, "country_detail_route", lambda req, code: ("", 233, False))
        r = client.get("/lists/country/LT")
        assert r.status_code == 200
        assert "233" in r.text
        assert "Lithuania" in r.text

    def test_country_title_omits_suffix_when_count_zero(self, client, monkeypatch):
        """Title must NOT include '(0 channels)' when route returns 0."""
        monkeypatch.setattr(main, "country_detail_route", lambda req, code: ("", 0, False))
        r = client.get("/lists/country/LT")
        assert r.status_code == 200
        assert "(0 channels)" not in r.text

    def test_country_title_formats_count_with_commas(self, client, monkeypatch):
        """Thousands separator must be applied — 4821 renders as '4,821'."""
        monkeypatch.setattr(main, "country_detail_route", lambda req, code: ("", 4821, False))
        r = client.get("/lists/country/us")
        assert r.status_code == 200
        assert "4,821" in r.text

    def test_category_title_includes_count_when_nonzero(self, client, monkeypatch):
        """Category title must contain count suffix when route returns > 0."""
        monkeypatch.setattr(main, "category_detail_route", lambda req, slug: ("", 1500))
        r = client.get("/lists/category/video-game-culture")
        assert r.status_code == 200
        assert "1,500" in r.text

    def test_category_page_has_one_visible_heading(self, client, monkeypatch):
        """SEO title belongs in the document head; the page content owns the H1."""
        from fasthtml.common import Div, H1

        monkeypatch.setattr(main, "NavComponent", lambda *_args, **_kwargs: Div())
        monkeypatch.setattr(main, "_resolve_strict_category_slug", lambda _slug: ("Gaming", False))
        monkeypatch.setattr(
            main,
            "category_detail_route",
            lambda req, slug: (Div(H1("Gaming creators")), 120),
        )
        response = client.get("/lists/category/video-game-culture")

        assert response.status_code == 200
        assert response.text.lower().count("<h1") == 1
        assert (
            "<title>Top Gaming YouTube Channels (120 channels) | ViralVibes</title>"
            in response.text
        )

    def test_category_title_omits_suffix_when_count_zero(self, client, monkeypatch):
        """Category title must NOT include '(0 channels)' when route returns 0."""
        monkeypatch.setattr(main, "category_detail_route", lambda req, slug: ("", 0))
        r = client.get("/lists/category/video-game-culture")
        assert r.status_code == 200
        assert "(0 channels)" not in r.text

    @pytest.mark.parametrize("slug", ["comedy", "beauty", "education", "personal-finance"])
    def test_unknown_category_slugs_return_branded_404(self, client, monkeypatch, slug):
        monkeypatch.setattr(main, "_resolve_strict_category_slug", lambda _: (None, False))
        response = client.get(f"/lists/category/{slug}")

        assert response.status_code == 404
        assert "This page isn't here." in response.text

    def test_invalid_country_slug_returns_branded_404(self, client):
        response = client.get("/lists/country/zz")

        assert response.status_code == 404
        assert "This page isn't here." in response.text

    @pytest.mark.parametrize(
        ("path", "resolved_category"),
        [
            ("/rankings/comedy/us", None),
            ("/rankings/gaming/not-a-country", "Video game culture"),
        ],
    )
    def test_invalid_ranking_slugs_return_branded_404(
        self, client, monkeypatch, path, resolved_category
    ):
        monkeypatch.setattr(
            main,
            "_resolve_strict_category_slug",
            lambda _: (resolved_category, False),
        )
        response = client.get(path)

        assert response.status_code == 404
        assert "This page isn't here." in response.text

    def test_country_name_slug_redirects_to_canonical_country_code(self, client):
        response = client.get("/lists/country/united-states", follow_redirects=False)

        assert response.status_code == 301
        assert response.headers["location"] == "/lists/country/us"

    @pytest.mark.parametrize(
        ("path", "resolved_category"),
        [
            ("/lists/country/zz/more", None),
            ("/lists/category/comedy/more", None),
            ("/rankings/comedy/us/more", None),
            ("/rankings/gaming/not-a-country/more", "Video game culture"),
        ],
    )
    def test_invalid_more_slugs_return_branded_404(
        self, client, monkeypatch, path, resolved_category
    ):
        monkeypatch.setattr(
            main,
            "_resolve_strict_category_slug",
            lambda _: (resolved_category, False),
        )
        response = client.get(path)

        assert response.status_code == 404
        assert "This page isn't here." in response.text

    @pytest.mark.parametrize(
        "path",
        [
            "/lists/category/unknown-niche",
            "/rankings/unknown-niche/us",
            "/lists/category/unknown-niche/more",
            "/rankings/unknown-niche/us/more",
        ],
    )
    def test_category_lookup_failure_returns_non_cacheable_503(self, client, monkeypatch, path):
        from db_lists import CategorySlugLookupUnavailable

        def unavailable(*_args, **_kwargs):
            raise CategorySlugLookupUnavailable("unknown-niche")

        monkeypatch.setattr(main, "resolve_category_slug", unavailable)
        response = client.get(path)

        assert response.status_code == 503
        assert response.headers["cache-control"] == "no-store"

    @pytest.mark.parametrize(
        ("slug", "canonical_slug"),
        [
            ("comedy", "humour"),
            ("beauty", "fashion"),
            ("education", "knowledge"),
            ("personal-finance", "business"),
        ],
    )
    def test_category_alias_redirects_to_canonical_url_preserving_query(
        self, client, monkeypatch, slug, canonical_slug
    ):
        category_route = MagicMock(return_value=("", 10))
        monkeypatch.setattr(main, "category_detail_route", category_route)

        response = client.get(
            f"/lists/category/{slug}?page=2&sort=subscribers",
            follow_redirects=False,
        )

        assert response.status_code == 301
        assert response.headers["location"] == (
            f"/lists/category/{canonical_slug}?page=2&sort=subscribers"
        )
        category_route.assert_not_called()

    def test_global_and_rising_pages_are_signed_out_canonical_pages(self, client, monkeypatch):
        from fasthtml.common import Div, H1

        monkeypatch.setattr(main, "NavComponent", lambda *_args, **_kwargs: Div())
        monkeypatch.setattr(main, "global_top_route", lambda _req: Div(H1("Global Top")))
        monkeypatch.setattr(main, "rising_stars_route", lambda _req: Div(H1("Rising Stars")))

        global_response = client.get("/lists/global?size=100&page=2")
        rising_response = client.get("/lists/rising-stars")

        assert global_response.status_code == 200
        assert "Global Top" in global_response.text
        assert global_response.text.lower().count("<h1") == 1
        assert (
            'rel="canonical" href="https://www.viralvibes.fyi/lists/global"' in global_response.text
        )
        assert rising_response.status_code == 200
        assert "Rising Stars" in rising_response.text
        assert rising_response.text.lower().count("<h1") == 1
        assert (
            'rel="canonical" href="https://www.viralvibes.fyi/lists/rising-stars"'
            in rising_response.text
        )

    def test_degraded_rising_stars_page_is_not_cached(self, client, monkeypatch):
        from fasthtml.common import Div, H1

        monkeypatch.setattr(main, "NavComponent", lambda *_args, **_kwargs: Div())
        monkeypatch.setattr(
            main,
            "rising_stars_route",
            lambda _req: main.ListsRouteResult(Div(H1("Rising Stars unavailable")), degraded=True),
        )

        response = client.get("/lists/rising-stars")

        assert response.status_code == 200
        assert "Rising Stars unavailable" in response.text
        assert response.headers["cache-control"] == "no-store"

    def test_rising_stars_route_is_registered_without_database(self, client, monkeypatch):
        from fasthtml.common import Div

        import db_lists
        import routes.lists as lists_routes

        monkeypatch.setattr(main, "NavComponent", lambda *_args, **_kwargs: Div())
        monkeypatch.setattr(lists_routes, "_auth_context", lambda _req: (None, False, frozenset()))
        monkeypatch.setattr(db_lists, "_get_supabase_client", lambda: None)

        response = client.get("/lists/rising-stars")

        assert response.status_code == 200
        assert "Rising Stars is temporarily unavailable" in response.text
        assert response.text.lower().count("<h1") == 1
        assert response.headers["cache-control"] == "no-store"

    def test_degraded_lists_page_is_not_cached(self, client, monkeypatch):
        from fasthtml.common import Div, H1

        monkeypatch.setattr(main, "NavComponent", lambda *_args, **_kwargs: Div())
        monkeypatch.setattr(
            main,
            "lists_route",
            lambda _req: main.ListsRouteResult(Div(H1("Rising Stars unavailable")), degraded=True),
        )

        response = client.get("/lists")

        assert response.status_code == 200
        assert "Rising Stars unavailable" in response.text
        assert response.headers["cache-control"] == "no-store"

    def test_creator_top_page_renders_only_the_template_h1(self, client, monkeypatch):
        from fasthtml.common import Div
        from views.creators import render_creators_top_page

        result = main.CreatorsTopResult(
            body=render_creators_top_page(
                creators=[],
                category_slug="made-for-kids",
                category_label=None,
                total_count=1,
                page=1,
                page_size=50,
                made_for_kids_only=True,
            ),
            category_slug="made-for-kids",
            category_label=None,
            total_count=1,
            page=1,
            creators=[{"id": "creator-1", "channel_name": "Creator"}],
            made_for_kids_only=True,
        )
        monkeypatch.setattr(main, "creators_top_route", lambda *_args, **_kwargs: result)
        monkeypatch.setattr(main, "creators_top_head", lambda **_kwargs: ())
        monkeypatch.setattr(main, "NavComponent", lambda *_args, **_kwargs: Div())

        response = client.get("/creators/top/made-for-kids")

        assert response.status_code == 200
        assert response.text.lower().count("<h1") == 1
        assert "text-transparent" not in response.text

    def test_creator_top_landing_links_to_global_top(self):
        from fasthtml.common import to_xml
        from views.creators import render_creators_top_page

        markup = to_xml(
            render_creators_top_page(
                creators=[],
                category_slug=None,
                category_label=None,
                total_count=0,
                page=1,
                page_size=50,
            )
        )

        assert 'href="/lists/global"' in markup

    def test_global_lists_tab_renders_size_selector_and_pagination(self, monkeypatch):
        from fasthtml.common import Div, to_xml
        import views.lists as lists_views

        monkeypatch.setattr(lists_views, "_render_lists_editors_rail", lambda: Div())
        markup = to_xml(
            lists_views.render_lists_page(
                active_tab="global",
                tab_data={
                    "global_top": [
                        {
                            "id": "creator-1",
                            "channel_name": "Creator One",
                            "current_subscribers": 1000,
                            "current_view_count": 5000,
                        }
                    ],
                    "global_top_size": 100,
                    "global_top_page": 1,
                    "global_top_page_size": 50,
                    "global_top_has_next": True,
                },
            )
        )

        assert 'name="size"' in markup
        assert 'value="100"' in markup
        assert "Most Subscribed" in markup
        assert "page=2" in markup


# ============================================================
# Test Class 2: URL Validation & Preview
# ============================================================


class TestURLValidationAndPreview:
    """Tests for /validate/url and /validate/preview endpoints."""

    def test_validate_url_allows_anonymous_preview(self, client):
        """Guests may preview a valid playlist without being sent to login."""
        r = client.post("/validate/url", data={"playlist_url": TEST_PLAYLIST_URL})

        assert r.status_code == 200
        assert "/validate/preview" in r.text
        assert "login" not in r.text.lower()

    @pytest.mark.skip(reason="Temporarily disabled for debugging")
    def test_validate_url_invalid_format(self, authenticated_client):
        """Test /validate/url rejects invalid URLs."""
        r = authenticated_client.post(
            "/validate/url",
            data={"playlist_url": "not-a-valid-url"},
        )

        assert r.status_code in (200, 422)
        if r.status_code == 200:
            # Should show validation error (case-insensitive check)
            text_lower = r.text.lower()
            assert (
                "invalid" in text_lower
                or "youtube" in text_lower
                or "error" in text_lower
                or "format" in text_lower
            )

    @pytest.mark.skip(reason="Temporarily disabled for debugging")
    def test_validate_url_triggers_preview(self, authenticated_client):
        """Test /validate/url triggers /validate/preview on success."""
        r = authenticated_client.post(
            "/validate/url",
            data={"playlist_url": TEST_PLAYLIST_URL},
        )

        assert r.status_code == 200

        # ✅ First check: auth should have worked (no login prompt)
        assert (
            "log in" not in r.text.lower()
        ), f"Authentication failed - session not injected properly. Response: {r.text[:500]}"

        # ✅ Second check: response should contain EITHER:
        # 1. An HTMX trigger to load preview
        # 2. The preview content itself
        # 3. Some indication the URL was accepted

        has_preview_reference = any(
            [
                "htmx.ajax" in r.text,
                "hx-post" in r.text,
                "/validate/preview" in r.text,
                "hx-get" in r.text,
                TEST_PLAYLIST_URL in r.text,  # URL echoed back
                "playlist-preview" in r.text,  # Preview container
            ]
        )

        assert (
            has_preview_reference
        ), f"Expected preview trigger or content in response. Got: {r.text[:1000]}"

    def test_preview_cache_hit_redirects_to_full_analysis(self, monkeypatch):
        """
        Test: When cached data exists, /validate/preview redirects to full analysis.

        Flow:
        1. User submits URL via /validate/url
        2. HTMX calls /validate/preview
        3. Cache hit detected
        4. Returns HTMX redirect to /validate/full
        """
        monkeypatch.setattr(
            "controllers.preview.get_cached_playlist_stats",
            lambda url, check_date=True: {"title": "Cached Playlist", "df_json": "[]"},
        )

        from fasthtml.common import to_xml

        html = to_xml(
            main.preview_playlist(
                playlist_url=TEST_PLAYLIST_URL,
                req=SimpleNamespace(),
                sess={"auth": True},
            )
        )

        # Should redirect to full analysis
        assert "htmx.ajax('POST', '/validate/full'" in html

    def test_preview_redirects_when_job_complete(self, monkeypatch):
        """Test /validate/preview redirects when job is complete."""
        monkeypatch.setattr(
            "controllers.preview.get_cached_playlist_stats",
            lambda url, check_date=True: None,
        )
        monkeypatch.setattr(
            "controllers.preview.get_playlist_job_status",
            lambda url: JobStatus.COMPLETE,  # ✅ Use constant instead of "done"
        )

        from fasthtml.common import to_xml

        html = to_xml(
            main.preview_playlist(
                playlist_url=TEST_PLAYLIST_URL,
                req=SimpleNamespace(),
                sess={"auth": True},
            )
        )

        assert "htmx.ajax('POST', '/validate/full'" in html

    def test_guest_with_cached_playlist_sees_preview_before_signup(self, client, monkeypatch):
        monkeypatch.setattr(
            "controllers.preview.get_cached_playlist_stats",
            lambda url, check_date=True: {"title": "Cached Playlist", "df_json": "[]"},
        )
        monkeypatch.setattr(
            "controllers.preview.get_playlist_job_status",
            lambda url: JobStatus.COMPLETE,
        )
        monkeypatch.setattr(
            "controllers.preview.get_playlist_preview_info",
            lambda url, **kwargs: make_test_preview_data(),
        )

        response = client.post("/validate/preview", data={"playlist_url": TEST_PLAYLIST_URL})

        assert response.status_code == 200
        assert "Test Playlist" in response.text
        assert "htmx.ajax('POST', '/validate/full'" not in response.text
        assert "Create a free account for full analysis" in response.text
        assert 'hx-post="/validate/full"' in response.text

    def test_guest_with_active_job_can_still_request_full_analysis(self, client, monkeypatch):
        monkeypatch.setattr(
            "controllers.preview.get_cached_playlist_stats",
            lambda url, check_date=True: None,
        )
        monkeypatch.setattr(
            "controllers.preview.get_playlist_job_status",
            lambda url: JobStatus.PROCESSING,
        )
        monkeypatch.setattr(
            "controllers.preview.get_playlist_preview_info",
            lambda url, **kwargs: make_test_preview_data(),
        )

        response = client.post("/validate/preview", data={"playlist_url": TEST_PLAYLIST_URL})

        assert response.status_code == 200
        assert "Create a free account for full analysis" in response.text
        assert 'hx-post="/validate/full"' in response.text

    def test_authenticated_preview_checks_user_scoped_cache(self, monkeypatch):
        cache_lookups = []

        def get_cache(url, user_id=None, check_date=True):
            cache_lookups.append(user_id)
            return {"title": "User Cache", "df_json": "[]"} if user_id else None

        monkeypatch.setattr("controllers.preview.get_cached_playlist_stats", get_cache)

        from fasthtml.common import to_xml

        html = to_xml(
            main.preview_playlist(
                playlist_url=TEST_PLAYLIST_URL,
                req=SimpleNamespace(),
                sess={"auth": True, "user_id": "user-123"},
            )
        )

        assert cache_lookups == ["user-123"]
        assert "htmx.ajax('POST', '/validate/full'" in html

    @pytest.mark.parametrize("user_id", [None, "user-123"])
    def test_preview_info_scopes_rows_and_selects_latest(self, monkeypatch, user_id):
        query = MagicMock()
        query.select.return_value = query
        query.eq.return_value = query
        query.is_.return_value = query
        query.or_.return_value = query
        query.order.return_value = query
        query.limit.return_value = query
        query.execute.return_value = SimpleNamespace(
            data=[
                {
                    "title": "Newest visible playlist",
                    "channel_name": "Visible channel",
                    "channel_thumbnail": None,
                    "summary_stats": {"actual_playlist_count": 4},
                }
            ]
        )
        client = MagicMock()
        client.table.return_value = query
        monkeypatch.setattr(db, "supabase_client", client)

        info = db.get_playlist_preview_info(TEST_PLAYLIST_URL, user_id=user_id, scope_to_user=True)

        if user_id is None:
            query.is_.assert_called_once_with("user_id", None)
        else:
            query.or_.assert_called_once_with("user_id.eq.user-123,user_id.is.null")
        query.order.assert_called_once_with("processed_on", desc=True)
        assert info["title"] == "Newest visible playlist"

    def test_full_analysis_auth_prompt_preserves_playlist_for_after_signup(self):
        replacement_url = "https://www.youtube.com/playlist?list=PLReplacement123"
        session = {"intended_playlist_url": TEST_PLAYLIST_URL}
        nudge = main.validate_full(
            htmx=SimpleNamespace(target=""),
            playlist_url=replacement_url,
            req=SimpleNamespace(url=SimpleNamespace(path="/validate/full")),
            sess=session,
        )

        from fasthtml.common import to_xml

        html = to_xml(nudge)
        assert "Create a free account to run the full playlist analysis" in html
        assert "/signup?return_url=%2Fanalysis" in html
        assert session["intended_playlist_url"] == replacement_url
        assert "intended_url" not in session

    def test_full_analysis_rejects_invalid_url_before_deferring(self):
        session = {}
        response = main.validate_full(
            htmx=SimpleNamespace(target=""),
            playlist_url="not-a-valid-url",
            req=SimpleNamespace(url=SimpleNamespace(path="/validate/full")),
            sess=session,
        )

        from fasthtml.common import to_xml

        assert "Invalid YouTube URL" in to_xml(response)
        assert "intended_playlist_url" not in session

    def test_analysis_submits_deferred_playlist_after_signup(self, monkeypatch):
        session = {
            "user_id": "test-user",
            "intended_playlist_url": TEST_PLAYLIST_URL,
        }
        submitted = []
        monkeypatch.setattr(
            main,
            "submit_playlist_job",
            lambda playlist_url, user_id: submitted.append((playlist_url, user_id)) or True,
        )
        monkeypatch.setattr(main, "compute_dashboard_id", lambda playlist_url: "test-dashboard")

        response = main.analysis(req=SimpleNamespace(), sess=session)

        assert response.status_code == 303
        assert response.headers["location"] == "/d/test-dashboard"
        assert submitted == [(TEST_PLAYLIST_URL, "test-user")]
        assert "intended_playlist_url" not in session

    def test_analysis_keeps_deferred_playlist_when_submission_fails(self, monkeypatch):
        session = {
            "user_id": "test-user",
            "intended_playlist_url": TEST_PLAYLIST_URL,
        }
        monkeypatch.setattr(main, "submit_playlist_job", lambda *args, **kwargs: False)
        monkeypatch.setattr(main, "NavComponent", lambda *args, **kwargs: main.Div())
        monkeypatch.setattr(main, "analysis_page_content", lambda **kwargs: main.Div())
        monkeypatch.setattr(main, "page_seo_tags", lambda *args, **kwargs: [])

        main.analysis(req=SimpleNamespace(), sess=session)

        assert session["intended_playlist_url"] == TEST_PLAYLIST_URL

    def test_dashboards_keeps_deferred_playlist_when_submission_fails(self, monkeypatch):
        session = {
            "auth": True,
            "user_id": "test-user",
            "intended_playlist_url": TEST_PLAYLIST_URL,
        }
        monkeypatch.setattr(main, "submit_playlist_job", lambda *args, **kwargs: False)
        monkeypatch.setattr(main, "get_user_dashboards", lambda *args, **kwargs: [])
        monkeypatch.setattr(main, "get_user_plan", lambda user_id: {"plan": "free"})
        monkeypatch.setattr(main, "get_latest_canceled_subscription", lambda user_id: None)
        monkeypatch.setattr(main, "get_user_favourite_lists", lambda user_id: [])
        monkeypatch.setattr(main, "NavComponent", lambda *args, **kwargs: main.Div())
        monkeypatch.setattr(main, "render_my_dashboards_page", lambda **kwargs: main.Div())

        response = main.my_dashboards(
            req=SimpleNamespace(url=SimpleNamespace(path="/me/dashboards")),
            sess=session,
            htmx=False,
        )

        assert not hasattr(response, "status_code")
        assert session["intended_playlist_url"] == TEST_PLAYLIST_URL

    def test_logout_clears_deferred_playlist_from_both_paths(self):
        session = {"intended_playlist_url": TEST_PLAYLIST_URL}
        main.clear_auth_session(session)
        assert "intended_playlist_url" not in session

        session = {"intended_playlist_url": TEST_PLAYLIST_URL}
        auth = object.__new__(main.ViralVibesAuth)
        auth.logout(session)
        assert "intended_playlist_url" not in session

    def test_existing_active_job_counts_as_accepted_submission(self, monkeypatch):
        query = MagicMock()
        query.select.return_value = query
        query.eq.return_value = query
        query.not_.eq.return_value = query
        query.order.return_value = query
        query.limit.return_value = query
        query.execute.return_value = SimpleNamespace(data=[{"status": JobStatus.PENDING}])
        client = MagicMock()
        client.table.return_value = query
        monkeypatch.setattr(db, "supabase_client", client)
        monkeypatch.setattr(
            db, "upsert_row", lambda *args, **kwargs: pytest.fail("duplicate job was inserted")
        )

        assert db.submit_playlist_job(TEST_PLAYLIST_URL, user_id="test-user") is True

    def test_preview_auto_submit_when_no_job_exists(self, monkeypatch):
        """
        Test: Auto-submit triggers when no active job exists.

        Flow:
        1. No cache exists
        2. No active job found (job_status = None)
        3. Queuing placeholder returned (no preview card flash)
        4. HTMX trigger fires /submit-job on page load
        """
        monkeypatch.setattr(
            "controllers.preview.get_cached_playlist_stats",
            lambda url, check_date=True: None,
        )
        monkeypatch.setattr(
            "controllers.preview.get_playlist_job_status",
            lambda url: None,  # No job exists
        )
        # get_playlist_preview_info is NOT called on the auto-submit path

        from fasthtml.common import to_xml

        html = to_xml(
            main.preview_playlist(
                playlist_url=TEST_PLAYLIST_URL,
                req=SimpleNamespace(),
                sess={"auth": True},
            )
        )

        # Placeholder — no preview card content visible
        assert "Test Playlist" not in html
        assert "Queuing analysis" in html
        # Auto-submit trigger must still be present
        assert 'hx-post="/submit-job"' in html
        assert 'hx-trigger="load"' in html

    def test_preview_auto_submit_when_job_failed(self, monkeypatch):
        """
        Test: Auto-submit triggers retry when previous job failed.

        Flow:
        1. No cache exists
        2. Previous job status = failed
        3. auto_submit=True (retry logic)
        4. HTMX trigger fires /submit-job on page load
        """
        monkeypatch.setattr(
            "controllers.preview.get_cached_playlist_stats",
            lambda url, check_date=True: None,
        )
        monkeypatch.setattr(
            "controllers.preview.get_playlist_job_status",
            lambda url: JobStatus.FAILED,
        )
        monkeypatch.setattr(
            "controllers.preview.get_playlist_preview_info",
            lambda url: make_test_preview_data(),
        )

        from fasthtml.common import to_xml

        html = to_xml(
            main.preview_playlist(
                playlist_url=TEST_PLAYLIST_URL,
                req=SimpleNamespace(),
                sess={"auth": True},
            )
        )

        assert 'hx-post="/submit-job"' in html
        assert 'hx-trigger="load"' in html  # ✅ Fixed: removed "once"

    def test_preview_shows_existing_job_without_auto_submit(self, monkeypatch):
        """
        Test: When job is processing, show status without auto-submit.

        Flow:
        1. No cache exists
        2. Active job found (status = processing)
        3. auto_submit=False
        4. Shows disabled button with "Analysis in Progress"
        """
        monkeypatch.setattr(
            "controllers.preview.get_cached_playlist_stats",
            lambda url, check_date=True: None,
        )
        monkeypatch.setattr(
            "controllers.preview.get_playlist_job_status",
            lambda url: JobStatus.PROCESSING,
        )
        monkeypatch.setattr(
            "controllers.preview.get_playlist_preview_info",
            lambda url, **kwargs: make_test_preview_data(),
        )

        from fasthtml.common import to_xml

        html = to_xml(
            main.preview_playlist(
                playlist_url=TEST_PLAYLIST_URL,
                req=SimpleNamespace(),
                sess={"auth": True},
            )
        )

        # Should NOT have auto-submit trigger with "load"
        # It may have polling trigger with "every 2s" but not load trigger
        assert (
            'hx-trigger="load"' not in html or 'hx-post="/submit-job"' not in html
        )  # ✅ Fixed logic
        # Should show processing state
        assert "Analysis in Progress" in html or "Processing" in html.lower()

    def test_preview_handles_blocked_job(self, client, monkeypatch):
        """Test /validate/preview shows blocked message for YouTube-blocked playlists."""
        monkeypatch.setattr(
            "controllers.preview.get_cached_playlist_stats",
            lambda url, check_date=True: None,
        )
        monkeypatch.setattr(
            "controllers.preview.get_playlist_job_status",
            lambda url: JobStatus.BLOCKED,
        )

        r = client.post("/validate/preview", data={"playlist_url": TEST_PLAYLIST_URL})

        assert r.status_code == 200
        assert "blocked" in r.text.lower() or "YouTube" in r.text

    def test_guest_with_cached_preview_and_blocked_job_sees_preview_without_action(
        self, client, monkeypatch
    ):
        monkeypatch.setattr(
            "controllers.preview.get_cached_playlist_stats",
            lambda url, check_date=True: {"title": "Cached", "df_json": "[]"},
        )
        monkeypatch.setattr(
            "controllers.preview.get_playlist_job_status",
            lambda url: JobStatus.BLOCKED,
        )
        monkeypatch.setattr(
            "controllers.preview.get_playlist_preview_info",
            lambda url, **kwargs: make_test_preview_data(),
        )

        response = client.post("/validate/preview", data={"playlist_url": TEST_PLAYLIST_URL})

        assert response.status_code == 200
        assert "Test Playlist" in response.text
        assert "YouTube Bot Challenge Detected" in response.text
        assert 'hx-post="/validate/full"' not in response.text
        assert 'hx-post="/submit-job"' not in response.text

    def test_preview_public_access_no_auth_required(self, client, monkeypatch):
        """Test /validate/preview is publicly accessible (no auth required)."""
        # Mock preview data
        monkeypatch.setattr(
            "controllers.preview.get_cached_playlist_stats",
            lambda url, check_date=True: None,
        )
        monkeypatch.setattr("controllers.preview.get_playlist_job_status", lambda url: None)
        monkeypatch.setattr(
            "controllers.preview.get_playlist_preview_info",
            lambda url, **kwargs: make_test_preview_data(),
        )

        # No authentication - should still work
        r = client.post("/validate/preview", data={"playlist_url": TEST_PLAYLIST_URL})

        assert r.status_code == 200
        # Should NOT show auth error
        assert "log in" not in r.text.lower()
        assert "Test Playlist" in r.text
        assert "Create a free account for full analysis" in r.text
        assert 'hx-post="/validate/full"' in r.text
        assert 'hx-post="/submit-job"' not in r.text


# ============================================================
# Test Class 3: Job Submission
# ============================================================


class TestJobSubmission:
    """Tests for /submit-job endpoint."""

    @pytest.mark.skip(reason="Temporarily disabled for debugging")
    def test_submit_job_creates_job_and_returns_polling_trigger(
        self, authenticated_client, monkeypatch
    ):
        """
        Test: /submit-job creates job and returns HTMX polling div.

        Flow:
        1. User clicks "Analyze" or auto-submit triggers
        2. POST /submit-job
        3. Job created in database
        4. Returns div with hx-get="/job-progress" + hx-trigger with interval
        """
        called = {}

        def fake_submit(playlist_url: str, user_id: Optional[str] = None) -> bool:
            """Mock submit_playlist_job with updated signature."""
            called["url"] = playlist_url
            called["user_id"] = user_id  # ✅ Track user_id
            return True

        monkeypatch.setattr("main.submit_playlist_job", fake_submit)

        # ✅ Mock require_auth to return None (auth passes)
        monkeypatch.setattr(
            "controllers.auth_routes.require_auth",
            lambda auth: None,  # Return None to indicate auth passes
        )

        r = authenticated_client.post(
            "/submit-job",
            data={"playlist_url": TEST_PLAYLIST_URL},
        )

        # Assertions
        assert r.status_code == 200, f"Expected 200, got {r.status_code}"

        # Verify mock was called
        assert called["url"] == TEST_PLAYLIST_URL, "submit_playlist_job not called with correct URL"
        assert (
            called["user_id"] == "test-user-id"
        ), "user_id not passed to submit_playlist_job"  # ✅ New assertion

        # Response should contain polling trigger
        html = r.text
        assert (
            'hx-get="/job-progress' in html or 'hx-get="/job-progress' in html
        ), "Response missing HTMX polling trigger"
        assert re.search(r'hx-trigger="[^"]*every \d+s', html), "Response missing polling interval"

    @pytest.mark.skip(reason="Temporarily disabled for debugging")
    def test_submit_job_handles_duplicate_submission(self, authenticated_client, monkeypatch):
        """
        Test: Duplicate job submissions are handled gracefully.
        Flow:
        1. Job already exists for URL
        2. submit_playlist_job returns False (duplicate)
        3. Still returns polling div (shows existing job progress)
        """
        # ✅ FIX: Lambda with correct signature
        monkeypatch.setattr("main.submit_playlist_job", lambda playlist_url, user_id=None: False)

        r = authenticated_client.post(
            "/submit-job",
            data={"playlist_url": TEST_PLAYLIST_URL},
        )

        assert r.status_code == 200
        # Should still return polling div
        assert 'hx-get="/job-progress' in r.text

    @pytest.mark.skip(reason="Temporarily disabled for debugging")
    def test_submit_job_passes_user_id_from_session(self, authenticated_client, monkeypatch):
        """Test that submit_job extracts user_id from session and passes it."""
        called = {}

        def fake_submit(playlist_url: str, user_id: Optional[str] = None) -> bool:
            called["playlist_url"] = playlist_url
            called["user_id"] = user_id
            return True

        monkeypatch.setattr("main.submit_playlist_job", fake_submit)

        r = authenticated_client.post(
            "/submit-job",
            data={"playlist_url": TEST_PLAYLIST_URL},
        )

        assert r.status_code == 200
        assert called["playlist_url"] == TEST_PLAYLIST_URL
        # Verify user_id from session is passed
        assert (
            called["user_id"] == "test-user-id"
        ), "user_id from session not passed to submit_playlist_job"

    @pytest.mark.skip(reason="Temporarily disabled for debugging")
    def test_submit_job_requires_auth(self, client, monkeypatch):
        """Test that unauthenticated users cannot submit jobs."""
        called = {}

        def fake_submit(playlist_url: str, user_id: Optional[str] = None) -> bool:
            called["called"] = True
            return True

        monkeypatch.setattr("main.submit_playlist_job", fake_submit)

        r = client.post(
            "/submit-job",
            data={"playlist_url": TEST_PLAYLIST_URL},
        )

        assert r.status_code in [303, 200]
        assert "called" not in called  # Should not be called without auth

        if r.status_code == 200:
            html = r.text.lower()
            assert (
                "login" in html or "sign in" in html or "auth" in html
            ), "Auth error not shown in response"


# ============================================================
# Test Class 4: Job Progress
# ============================================================


class TestJobProgress:
    """Tests for /job-progress endpoint and status polling."""

    def test_job_progress_shows_active_job_with_polling(self, authenticated_client, monkeypatch):
        """
        Test: Active job shows progress UI with continued polling.

        Flow:
        1. GET /job-progress
        2. Job status = processing, progress = 25%
        3. Returns progress UI with stats
        4. Includes hx-trigger with polling interval for continued polling
        """
        monkeypatch.setattr(
            "controllers.job_progress.get_job_progress",
            lambda url: make_test_job_data(status=JobStatus.PROCESSING, progress=25.0),
        )
        monkeypatch.setattr(
            "controllers.job_progress.get_playlist_preview_info",
            lambda url: make_test_preview_data(),
        )

        r = authenticated_client.get(f"/job-progress?playlist_url={TEST_PLAYLIST_URL}")

        assert r.status_code == 200

        # Should show progress
        assert "25%" in r.text or "Complete" in r.text
        assert "Test Playlist" in r.text
        assert "100" in r.text  # video count

        # Should continue polling
        assert 'hx-get="/job-progress' in r.text
        assert re.search(
            r'hx-trigger="[^"]*every \d+s',
            r.text,
        ), "Response missing polling interval for job-progress"

    def test_job_progress_redirects_on_completion(self, authenticated_client, monkeypatch):
        """
        Test: Completed job triggers redirect to dashboard.

        Flow:
        1. GET /job-progress
        2. Job status = complete, progress = 100%
        3. Returns redirect script (window.location.href)
        4. NO polling trigger (job is done)
        """
        monkeypatch.setattr(
            "controllers.job_progress.get_job_progress",
            lambda url: make_test_job_data(status=JobStatus.COMPLETE, progress=100.0),
        )
        monkeypatch.setattr(
            "controllers.job_progress.get_playlist_preview_info",
            lambda url: make_test_preview_data(),
        )

        r = authenticated_client.get(f"/job-progress?playlist_url={TEST_PLAYLIST_URL}")

        assert r.status_code == 200

        # Should contain redirect script
        assert "window.location.href" in r.text or "complete" in r.text.lower()

        # Should NOT have polling trigger
        assert 'hx-trigger="every' not in r.text

    @pytest.mark.skip(reason="Temporarily disabled for debugging")
    def test_job_progress_shows_error_on_failure(self, authenticated_client, monkeypatch):
        """
        Test: Failed job shows error message without polling.

        Flow:
        1. GET /job-progress
        2. Job status = failed, error message present
        3. Shows error alert with message
        4. NO polling (job is terminal)
        """
        monkeypatch.setattr(
            "controllers.job_progress.get_job_progress",
            lambda url: make_test_job_data(
                status=JobStatus.FAILED,
                progress=50.0,
                error="Network timeout while fetching videos",
            ),
        )
        monkeypatch.setattr(
            "controllers.job_progress.get_playlist_preview_info",
            lambda url: make_test_preview_data(),
        )

        r = authenticated_client.get(f"/job-progress?playlist_url={TEST_PLAYLIST_URL}")

        assert r.status_code == 200
        assert "Failed" in r.text or "error" in r.text.lower()
        assert "Network timeout" in r.text

        # Should NOT poll
        assert 'hx-trigger="every' not in r.text

    def test_job_progress_shows_blocked_state(self, authenticated_client, monkeypatch):
        """Test blocked job shows appropriate warning message."""
        monkeypatch.setattr(
            "controllers.job_progress.get_job_progress",
            lambda url: make_test_job_data(status=JobStatus.BLOCKED, progress=0.0),
        )
        monkeypatch.setattr(
            "controllers.job_progress.get_playlist_preview_info",
            lambda url: make_test_preview_data(),
        )

        r = authenticated_client.get(f"/job-progress?playlist_url={TEST_PLAYLIST_URL}")

        assert r.status_code == 200
        assert "Blocked" in r.text or "blocked" in r.text
        assert "YouTube" in r.text

    def test_job_progress_handles_missing_job(self, authenticated_client, monkeypatch):
        """Test /job-progress gracefully handles missing job data."""
        monkeypatch.setattr(
            "controllers.job_progress.get_job_progress",
            lambda url: None,  # No job found
        )

        r = authenticated_client.get(f"/job-progress?playlist_url={TEST_PLAYLIST_URL}")

        assert r.status_code == 200
        assert "No analysis job found" in r.text or "not found" in r.text.lower()

    def test_job_progress_clamps_invalid_progress(self, authenticated_client, monkeypatch):
        """Test progress values outside [0, 100] are clamped correctly."""
        # Test progress > 100
        monkeypatch.setattr(
            "controllers.job_progress.get_job_progress",
            lambda url: make_test_job_data(
                status=JobStatus.PROCESSING,
                progress=150.0,  # Invalid!
            ),
        )
        monkeypatch.setattr(
            "controllers.job_progress.get_playlist_preview_info",
            lambda url: make_test_preview_data(),
        )

        r = authenticated_client.get(f"/job-progress?playlist_url={TEST_PLAYLIST_URL}")

        assert r.status_code == 200
        # Progress bar width should be clamped to 100%
        assert 'style="width: 100%' in r.text or "width: 100.0%" in r.text

    def test_job_progress_handles_none_status(self, authenticated_client, monkeypatch):
        """Test job with None/unknown status shows graceful fallback."""
        monkeypatch.setattr(
            "controllers.job_progress.get_job_progress",
            lambda url: {
                "id": "test-job",
                "status": None,  # Unknown status
                "progress": 10.0,
                "error": None,
            },
        )
        monkeypatch.setattr(
            "controllers.job_progress.get_playlist_preview_info",
            lambda url: make_test_preview_data(),
        )

        r = authenticated_client.get(f"/job-progress?playlist_url={TEST_PLAYLIST_URL}")

        assert r.status_code == 200
        # Should show fallback message (not "Status: None")
        assert "Preparing analysis" in r.text or "Waiting" in r.text
        assert "Status: None" not in r.text

    def test_get_job_progress_validates_type(self, mock_supabase):
        """Test that get_job_progress ensures progress is float 0.0-1.0."""
        set_supabase_client(mock_supabase)

        test_url = "https://youtube.com/playlist?list=PLtest"

        # ✅ Initialize playlist_jobs table if it doesn't exist
        if "playlist_jobs" not in mock_supabase.data:
            mock_supabase.data["playlist_jobs"] = {}

        # ✅ Add test data
        mock_supabase.data["playlist_jobs"][1] = {
            "id": 1,
            "playlist_url": test_url,
            "status": "processing",
            "progress": 50,  # Invalid: integer > 1.0
            "created_at": "2024-01-01T12:00:00Z",
            "started_at": "2024-01-01T12:01:00Z",
            "finished_at": None,
            "error": None,
        }

        result = get_job_progress(test_url)

        assert (
            result is not None
        ), f"get_job_progress returned None. Mock data: {mock_supabase.data['playlist_jobs']}"
        assert isinstance(result["progress"], float), "Progress must be float"
        assert (
            result["progress"] == 1.0
        ), f"Progress=50 should be clamped to 1.0, got {result['progress']}"

    def test_get_job_progress_clamps_values(self, mock_supabase):
        """Test that get_job_progress clamps progress to [0.0, 1.0]."""
        set_supabase_client(mock_supabase)

        test_url = "https://youtube.com/playlist?list=PLtest2"

        # ✅ Initialize table
        if "playlist_jobs" not in mock_supabase.data:
            mock_supabase.data["playlist_jobs"] = {}

        # ✅ Add test data
        mock_supabase.data["playlist_jobs"][2] = {
            "id": 2,
            "playlist_url": test_url,
            "status": "processing",
            "progress": 1.5,  # Invalid: > 1.0
            "created_at": "2024-01-01T12:00:00Z",
            "started_at": "2024-01-01T12:01:00Z",
            "finished_at": None,
            "error": None,
        }

        result = get_job_progress(test_url)

        assert (
            result["progress"] == 1.0
        ), f"Progress=1.5 should be clamped to 1.0, got {result['progress']}"

    def test_get_job_progress_handles_null(self, mock_supabase):
        """Test that get_job_progress handles null/missing progress."""
        set_supabase_client(mock_supabase)

        test_url = "https://youtube.com/playlist?list=PLtest3"

        # ✅ Initialize table
        if "playlist_jobs" not in mock_supabase.data:
            mock_supabase.data["playlist_jobs"] = {}

        # ✅ Add test data
        mock_supabase.data["playlist_jobs"][3] = {
            "id": 3,
            "playlist_url": test_url,
            "status": "pending",
            "progress": None,  # Null progress
            "created_at": "2024-01-01T12:00:00Z",
            "started_at": None,
            "finished_at": None,
            "error": None,
        }

        result = get_job_progress(test_url)

        assert isinstance(result, dict), "get_job_progress must always return dict"
        assert (
            result["progress"] == 0.0
        ), f"Null progress should default to 0.0, got {result['progress']}"
        assert result["job_id"] == 3, "Should have job_id from row"
        assert result["status"] == "pending"

    def test_get_job_progress_no_job_exists(self, mock_supabase):
        """Test get_job_progress returns default dict when no job exists."""
        set_supabase_client(mock_supabase)

        test_url = "https://youtube.com/playlist?list=PLNotFound"

        # ✅ Initialize empty table
        if "playlist_jobs" not in mock_supabase.data:
            mock_supabase.data["playlist_jobs"] = {}

        # Don't add any data - test "not found" case

        result = get_job_progress(test_url)

        # ✅ Should return default values
        assert isinstance(result, dict)
        assert result["job_id"] is None, "No job should have job_id=None"
        assert result["status"] is None
        assert result["progress"] == 0.0
        assert result["started_at"] is None
        assert result["error"] is None

    def test_get_job_progress_database_error(self, mock_supabase, monkeypatch):
        """Test get_job_progress handles database errors gracefully."""
        set_supabase_client(mock_supabase)

        # Mock database error
        def raise_error(*args, **kwargs):
            raise RuntimeError("Database connection lost")

        monkeypatch.setattr(mock_supabase, "table", raise_error)

        result = get_job_progress("https://youtube.com/playlist?list=PL123")

        # ✅ Should return dict with error message
        assert isinstance(result, dict)
        assert result["job_id"] is None
        assert result["progress"] == 0.0
        assert "Database connection lost" in result["error"]
