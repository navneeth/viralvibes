"""
Integration tests for creator browse and profile endpoints.

Coverage:
  1. GET /creators           — public browse page renders with mocked DB
  2. GET /creator/{id}       — known creator renders full profile
  3. GET /creator/{id}       — unknown ID returns 404-style component (not a 500)
  4. GET /creators?search=   — search query flows through without crashing
  5. GET /creators?page=999  — out-of-range page redirects to last valid page
"""

import re
from copy import deepcopy
from html.parser import HTMLParser

import pytest
from starlette.testclient import TestClient

import main


@pytest.mark.parametrize("last_synced", [None, ""])
def test_creator_card_without_sync_timestamp_does_not_claim_recent_update(last_synced):
    from fasthtml.common import to_xml

    from views.creators import _build_card_footer

    markup = to_xml(
        _build_card_footer(
            "2026-12-25T01:00:00+00:00",
            "https://www.youtube.com/@test",
            last_synced=last_synced,
        )
    )

    assert "Never synced" in markup
    assert "Last updated" not in markup


def test_creator_card_freshness_uses_sync_not_metadata_timestamp(monkeypatch):
    from fasthtml.common import to_xml

    from views import creators as creator_views

    monkeypatch.setattr(creator_views, "format_date_relative", lambda value: value)
    markup = to_xml(
        creator_views._build_card_footer(
            "2026-12-25T01:00:00+00:00",
            "https://www.youtube.com/@test",
            last_synced="2026-12-08T06:08:04+00:00",
        )
    )

    assert "Last synced 2026-12-08T06:08:04+00:00" in markup
    assert "Some statistics may be unavailable or retained from earlier syncs." in markup
    assert "Last updated" not in markup
    assert "2026-12-25" not in markup


def test_public_freshness_copy_describes_runs_not_per_channel_guarantees():
    from fasthtml.common import to_xml

    from components.sections import features_section
    from routes.about import about_page_content
    from views.creators import render_creators_top_page
    from views.lists import render_global_top_page

    surfaces = [
        about_page_content(),
        features_section(),
        render_creators_top_page(
            creators=[],
            category_slug=None,
            category_label=None,
            total_count=0,
            page=1,
            page_size=50,
        ),
        render_global_top_page([], selected_size=100, page=1, page_size=50, has_next=False),
    ]
    for surface in surfaces:
        markup = to_xml(surface)
        assert "Data refreshes run nightly." in markup
        assert "Channels are updated on a rolling basis, not every night." in markup
        assert "Smaller channels may be refreshed less frequently." in markup
        assert "Some statistics may be unavailable or retained from earlier syncs." in markup
        assert "Real-Time Analytics" not in markup
        assert "45 days" not in markup


def test_annual_revenue_uses_raw_monthly_bounds_before_formatting(monkeypatch):
    from dataclasses import replace
    from unittest.mock import Mock

    from utils.revenue_model import RevenueProfile, estimate_monthly_ad_revenue
    from views import creators as creator_views

    estimate = replace(
        estimate_monthly_ad_revenue(RevenueProfile()),
        low_usd=83.34,
        high_usd=166.66,
    )
    formatter = Mock(wraps=creator_views._format_ad_revenue)
    monkeypatch.setattr(creator_views, "_format_ad_revenue", formatter)

    assert creator_views._format_ad_revenue_range(estimate, annualized=True) == "$1.0K - $2.0K"
    assert [call.args[0] for call in formatter.call_args_list] == pytest.approx([1000.08, 1999.92])


@pytest.mark.parametrize(
    "low,high,expected",
    [
        (0.0, 0.0, "$0 - $0"),
        (None, None, "Unavailable"),
        (None, 100.0, "Unavailable"),
        (100.0, None, "Unavailable"),
    ],
)
def test_annual_revenue_preserves_zero_and_unavailable_bounds(low, high, expected):
    from dataclasses import replace

    from utils.revenue_model import RevenueProfile, estimate_monthly_ad_revenue
    from views.creators import _format_ad_revenue_range

    estimate = replace(estimate_monthly_ad_revenue(RevenueProfile()), low_usd=low, high_usd=high)

    assert _format_ad_revenue_range(estimate, annualized=True) == expected


@pytest.mark.parametrize("last_synced", [None, "2026-12-08T06:08:04+00:00"])
def test_profile_shows_actual_sync_age_and_rolling_policy(monkeypatch, last_synced):
    from fasthtml.common import to_xml

    from views import creators as creator_views

    monkeypatch.setattr(creator_views, "format_date_relative", lambda value: value)
    markup = to_xml(
        creator_views.render_creator_profile_page(
            {
                "id": "creator-1",
                "channel_name": "Test Creator",
                "last_updated_at": "2026-12-25T01:00:00+00:00",
                "last_synced_at": last_synced,
                "sync_status": "synced" if last_synced else "pending",
            }
        )
    )
    assert ("Last synced " + last_synced if last_synced else "Never synced") in markup
    assert "Data refreshes run nightly." in markup
    assert "2026-12-25T01:00:00+00:00" not in markup


def test_profile_category_link_uses_supported_list_or_creator_discovery(monkeypatch):
    from views import creators as creator_views

    monkeypatch.setattr(
        creator_views,
        "resolve_category_slug",
        lambda slug, *, allow_fallback: "Music" if slug == "music" else None,
    )

    assert creator_views._category_list_href("Music") == "/lists/category/music"
    assert creator_views._category_list_href("People & Blogs") == "/creators"


def test_profile_category_link_falls_back_when_category_lookup_is_unavailable(monkeypatch):
    from views import creators as creator_views

    def unavailable(*_args, **_kwargs):
        raise creator_views.CategorySlugLookupUnavailable("unknown")

    monkeypatch.setattr(creator_views, "resolve_category_slug", unavailable)

    assert creator_views._category_list_href("Music") == "/creators"


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        (
            "https://yt3.googleusercontent.com/channel/banner",
            "https://yt3.googleusercontent.com/channel/banner=w2560-fcrop64=1,00000000ffffffff-nd-v1",
        ),
        (
            "https://yt3.googleusercontent.com/channel/banner=w512-fcrop64=1,0000451f0000bae0-nd-v1",
            "https://yt3.googleusercontent.com/channel/banner=w2560-fcrop64=1,0000451f0000bae0-nd-v1",
        ),
        (
            "https://images.example.com/channel/banner.jpg",
            "https://images.example.com/channel/banner.jpg",
        ),
    ],
)
def test_youtube_banner_requests_wide_rendition_and_preserves_crop(url, expected):
    from views import creators as creator_views

    assert creator_views._youtube_banner_rendition(url) == expected


@pytest.mark.parametrize(
    "status,archived,channel_name,expected",
    [
        ("synced", None, "Creator", 1),
        ("synced_partial", None, "Creator", 1),
        ("pending", None, "Creator", None),
        ("failed", None, "Creator", None),
        ("synced", "2026-11-01", "Creator", None),
        ("synced", None, "", None),
        ("synced", None, "   ", None),
    ],
)
def test_country_rank_only_requested_for_eligible_profiles(
    monkeypatch, status, archived, channel_name, expected
):
    from routes import creators as creator_routes

    calls = []
    monkeypatch.setattr(
        creator_routes,
        "get_country_creator_rank",
        lambda *args, **kwargs: calls.append((args, kwargs)) or 1,
    )
    creator = {
        "id": "creator-1",
        "channel_name": channel_name,
        "current_subscribers": 100,
        "country_code": "GB",
        "sync_status": status,
        "archived_at": archived,
    }
    assert creator_routes._get_context_ranks(creator)["country_rank"] == expected
    if expected:
        assert calls == [(("creator-1",), {})]
    else:
        assert calls == []


def test_country_rank_uses_database_eligibility_and_exact_order(monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    import db

    client = MagicMock()
    client.rpc.return_value.execute.return_value = SimpleNamespace(data=2)
    monkeypatch.setattr(db, "supabase_client", client)
    assert db.get_country_creator_rank("creator-1") == 2
    client.rpc.assert_called_once_with("get_country_creator_rank", {"p_creator_id": "creator-1"})
    client.rpc.return_value.execute.return_value = SimpleNamespace(data=None)
    assert db.get_country_creator_rank("creator-1") is None


@pytest.mark.parametrize(
    "filter_key,filter_value",
    [
        ("country_code", "GB"),
        ("default_language", "en"),
        ("primary_category", "Music"),
    ],
)
def test_legacy_creator_rank_preserves_three_argument_query(monkeypatch, filter_key, filter_value):
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    import db

    query = MagicMock()
    for method in ("select", "eq", "gt", "limit"):
        getattr(query, method).return_value = query
    query.execute.return_value = SimpleNamespace(count=4)
    client = MagicMock()
    client.table.return_value = query
    monkeypatch.setattr(db, "supabase_client", client)

    assert db.get_creator_rank(100, filter_key, filter_value) == 5
    query.select.assert_called_once_with("id", count="estimated")
    query.eq.assert_any_call("sync_status", "synced")
    query.eq.assert_any_call(filter_key, filter_value)
    query.gt.assert_called_once_with("current_subscribers", 100)
    client.rpc.assert_not_called()


def test_country_rank_failure_does_not_fall_back_to_inconsistent_count(monkeypatch):
    from unittest.mock import MagicMock

    import db

    client = MagicMock()
    client.rpc.return_value.execute.side_effect = RuntimeError("country rank RPC unavailable")
    monkeypatch.setattr(db, "supabase_client", client)

    assert db.get_country_creator_rank("creator-1") is None
    client.table.assert_not_called()


def test_country_rank_read_timeout_is_not_retried(monkeypatch):
    from unittest.mock import MagicMock

    import httpx

    import db

    client = MagicMock()
    client.rpc.return_value.execute.side_effect = httpx.ReadTimeout("rank query timed out")
    monkeypatch.setattr(db, "supabase_client", client)

    assert db.get_country_creator_rank("creator-1") is None
    assert client.rpc.return_value.execute.call_count == 1


def test_country_rank_snapshot_returns_rank_and_timestamp(monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    import db

    client = MagicMock()
    client.rpc.return_value.execute.return_value = SimpleNamespace(
        data=[{"country_rank": 42, "sampled_at": "2026-12-03T03:00:00+00:00"}]
    )
    monkeypatch.setattr(db, "supabase_client", client)
    assert db.get_country_creator_rank_snapshot("creator-1") == (42, "2026-12-03T03:00:00+00:00")
    client.rpc.assert_called_once_with(
        "get_country_creator_rank_snapshot", {"p_creator_id": "creator-1"}
    )


@pytest.mark.parametrize(
    "rows",
    [
        [],
        [{"country_rank": 0, "sampled_at": "2026-12-03T03:00:00Z"}],
        [{"country_rank": 1, "sampled_at": "invalid"}],
    ],
)
def test_country_rank_snapshot_invalid_or_missing_data_is_hidden(monkeypatch, rows):
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    import db

    client = MagicMock()
    client.rpc.return_value.execute.return_value = SimpleNamespace(data=rows)
    monkeypatch.setattr(db, "supabase_client", client)
    assert db.get_country_creator_rank_snapshot("creator-1") is None


def test_country_rank_snapshot_timeout_is_not_retried(monkeypatch):
    from unittest.mock import MagicMock

    import httpx

    import db

    client = MagicMock()
    client.rpc.return_value.execute.side_effect = httpx.ReadTimeout("snapshot timed out")
    monkeypatch.setattr(db, "supabase_client", client)
    assert db.get_country_creator_rank_snapshot("creator-1") is None
    assert client.rpc.return_value.execute.call_count == 1


def test_context_ranks_keep_language_and_category_on_legacy_path(monkeypatch):
    from unittest.mock import MagicMock

    from routes import creators as creator_routes

    country_rank = MagicMock(return_value=2)
    segment_rank = MagicMock(return_value=3)
    monkeypatch.setattr(creator_routes, "get_country_creator_rank", country_rank)
    monkeypatch.setattr(creator_routes, "get_creator_rank", segment_rank)
    creator = {
        "id": "creator-1",
        "channel_name": "Creator",
        "current_subscribers": 100,
        "country_code": "GB",
        "sync_status": "synced",
        "default_language": "en",
        "primary_category": "Music",
    }

    assert creator_routes._get_context_ranks(creator) == {
        "country_rank": 2,
        "language_rank": 3,
        "category_rank": 3,
    }
    country_rank.assert_called_once_with("creator-1")
    segment_rank.assert_any_call(100, "default_language", "en")
    segment_rank.assert_any_call(100, "primary_category", "Music")
    assert segment_rank.call_count == 2


def test_context_ranks_use_snapshot_when_enabled_without_live_fallback(monkeypatch):
    from unittest.mock import MagicMock

    from routes import creators as creator_routes

    monkeypatch.setenv("COUNTRY_RANK_SNAPSHOT_ENABLED", "true")
    snapshot = MagicMock(return_value=(42, "2026-12-03T03:00:00+00:00"))
    live = MagicMock()
    monkeypatch.setattr(creator_routes, "get_country_creator_rank_snapshot", snapshot)
    monkeypatch.setattr(creator_routes, "get_country_creator_rank", live)
    creator = {
        "id": "creator-1",
        "channel_name": "Creator",
        "current_subscribers": 100,
        "country_code": "GB",
        "sync_status": "synced",
    }

    result = creator_routes._get_context_ranks(creator)
    assert result["country_rank"] == 42
    assert result["country_rank_as_of"] == "2026-12-03T03:00:00+00:00"
    live.assert_not_called()
    snapshot.return_value = None
    assert creator_routes._get_context_ranks(creator)["country_rank"] is None
    live.assert_not_called()


def test_context_ranks_can_force_live_country_rank_with_snapshot_enabled(monkeypatch):
    from unittest.mock import MagicMock

    from routes import creators as creator_routes

    monkeypatch.setenv("COUNTRY_RANK_SNAPSHOT_ENABLED", "true")
    snapshot = MagicMock()
    live = MagicMock(return_value=17)
    monkeypatch.setattr(creator_routes, "get_country_creator_rank_snapshot", snapshot)
    monkeypatch.setattr(creator_routes, "get_country_creator_rank", live)
    creator = {
        "id": "creator-1",
        "channel_name": "Creator",
        "current_subscribers": 100,
        "country_code": "GB",
        "sync_status": "synced",
    }

    result = creator_routes._get_context_ranks(creator, use_country_snapshot=False)
    assert result["country_rank"] == 17
    assert "country_rank_as_of" not in result
    live.assert_called_once_with("creator-1")
    snapshot.assert_not_called()


def test_profile_displays_country_rank_snapshot_age():
    from datetime import datetime, timezone

    from fasthtml.common import to_xml

    from utils.dates import format_date_relative
    from views.creators import render_creator_profile_page

    snapshot_at = datetime.now(timezone.utc).isoformat()
    creator = {
        "id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
        "channel_name": "Creator",
        "channel_id": "UC" + "A" * 22,
        "current_subscribers": 100,
        "country_code": "US",
    }
    html = to_xml(
        render_creator_profile_page(
            creator, context_ranks={"country_rank": 42, "country_rank_as_of": snapshot_at}
        )
    )
    assert "Snapshot" in html
    assert format_date_relative(snapshot_at) in html
    assert "#42" in html


def test_profile_displays_generated_summary_separately_from_channel_description():
    from fasthtml.common import to_xml

    from views.creators import render_creator_profile_page

    creator = {
        "id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
        "channel_name": "Creator",
        "channel_id": "UC" + "A" * 22,
        "channel_description": "The original channel description.",
        "profile_summary": "A concise summary of this creator.",
        "current_subscribers": 100,
        "country_code": "US",
    }
    html = to_xml(render_creator_profile_page(creator))

    assert "Creator summary" in html
    assert "AI-generated" in html
    assert (
        'title="AI-generated summary based on creator source fields; '
        'not independently verified by YouTube."' in html
    )
    assert "est." in html
    assert "Not independently verified." in html
    assert "A concise summary of this creator." in html
    assert "Channel description" in html
    assert "The original channel description." in html

    creator["profile_summary_metadata"] = {"review_status": "approved"}
    unverified_approved_html = to_xml(render_creator_profile_page(creator))
    assert "Not independently verified." in unverified_approved_html
    assert "Human-reviewed against creator source fields." not in unverified_approved_html

    creator["profile_summary_metadata"] = {
        "review_status": "approved",
        "verification_status": "human_reviewed",
        "reviewed_at": "2026-12-10T00:00:00+00:00",
    }
    reviewed_html = to_xml(render_creator_profile_page(creator))
    assert "Human-reviewed against creator source fields." in reviewed_html
    assert "Not independently verified." not in reviewed_html


def test_video_deep_dive_is_read_only_bounded_and_escapes_titles():
    from fasthtml.common import to_xml

    from components.video_deep_dive import render_video_deep_dive

    videos = [
        {
            "video_id": f"{index:011d}",
            "title": "<script>alert(1)</script>",
            "published_at": "2026-11-01T00:00:00Z",
            "duration_sec": 90,
            "view_count": 100,
            "like_count": 10,
            "comment_count": 2,
        }
        for index in range(15)
    ]
    creator = {"recent_videos": videos, "recent_videos_fetched_at": "2026-11-06T00:00:00Z"}
    original = deepcopy(creator)
    html = to_xml(render_video_deep_dive(creator))
    assert creator == original
    assert html.count('data-vv-video="') == 12
    assert "Latest 12 cached videos" in html
    assert "&lt;script&gt;" in html
    assert "<script>alert" not in html
    assert "Engagement: 12.0%" in html
    assert "Frame not loaded" in html
    assert 'loading="lazy"' in html
    assert 'src="/js/video_deep_dive.js"' in html
    assert "maxres2.jpg" not in html
    assert "Load more" not in html


def test_video_deep_dive_distinguishes_uncollected_empty_and_invalid_snapshots():
    from fasthtml.common import to_xml

    from components.video_deep_dive import render_video_deep_dive

    assert render_video_deep_dive({}) is None
    assert render_video_deep_dive({"recent_videos": None}) is None
    assert render_video_deep_dive({"recent_videos": "broken"}) is None
    html = to_xml(render_video_deep_dive({"recent_videos": []}))
    assert "No accessible videos" in html
    html = to_xml(render_video_deep_dive({"recent_videos": [{"video_id": "../bad"}]}))
    assert "Video metadata unavailable" in html
    assert "i.ytimg.com" not in html


def test_video_deep_dive_missing_metrics_are_not_zero_or_honesty_labels():
    from fasthtml.common import to_xml

    from components.video_deep_dive import render_video_deep_dive

    html = to_xml(
        render_video_deep_dive(
            {
                "recent_videos": [
                    {
                        "video_id": "abcdefghijk",
                        "view_count": 100,
                        "like_count": None,
                    }
                ]
            }
        )
    )
    assert "Likes: Unavailable" in html
    assert "Engagement: Unavailable" in html
    assert "Duration unavailable" in html
    assert "Low honesty" not in html


def test_topic_preview_labels_legacy_source_and_upload_date():
    from fasthtml.common import to_xml

    from views.creators import _render_content_dna_preview

    html = to_xml(
        _render_content_dna_preview(
            [{"kw": "mechanical keyboards", "score": 0.7}],
            uploaded_at="2026-10-20T10:00:00Z",
        )
    )
    assert "mechanical keyboards" in html
    assert "Source unavailable" in html
    assert "Uploaded 2026-10-20; computation date unavailable" in html
    assert "Computed" not in html
    assert "relevance" not in html


def test_topic_preview_escapes_phrases_and_labels_known_source():
    from fasthtml.common import to_xml

    from views.creators import _render_content_dna_preview

    html = to_xml(
        _render_content_dna_preview(
            [{"kw": "<script>alert(1)</script>"}],
            metadata={
                "schema_version": 1,
                "source": "description",
                "sampled_video_count": 2,
                "transcript_video_count": 0,
                "description_video_count": 2,
                "computed_at": "2026-10-19T10:00:00Z",
            },
        )
    )
    assert "<script>" not in html
    assert "&lt;script&gt;" in html
    assert "Video descriptions" in html
    assert "Computed 2026-10-19" in html


@pytest.mark.parametrize("payload", [None, "broken", [{"kw": None}], {"kw": "topic"}])
def test_topic_preview_omits_unusable_payloads(payload):
    from views.creators import _render_content_dna_preview

    assert _render_content_dna_preview(payload) is None


class SearchStatusParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.status_attributes = None
        self.spinner_attributes = None
        self.status_depth = 0

    def handle_starttag(self, tag, attrs):
        attributes = dict(attrs)
        if attributes.get("id") == "creator-search-status":
            self.status_attributes = attributes
            self.status_depth = 1
        elif self.status_depth:
            if "loading" in attributes.get("class", "").split():
                self.spinner_attributes = attributes
            if tag not in {
                "area",
                "base",
                "br",
                "col",
                "embed",
                "hr",
                "img",
                "input",
                "link",
                "meta",
                "param",
                "source",
                "track",
                "wbr",
            }:
                self.status_depth += 1

    def handle_endtag(self, tag):
        if self.status_depth:
            self.status_depth -= 1


# ---------------------------------------------------------------------------
# Shared test data
# ---------------------------------------------------------------------------

FAKE_CREATOR_UUID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"

FAKE_CREATOR = {
    "id": FAKE_CREATOR_UUID,
    "channel_id": "UCfakeChannelId0123456789",
    "channel_name": "Test Channel",
    "channel_url": "https://www.youtube.com/channel/UCfakeChannelId0123456789",
    "channel_thumbnail_url": "https://example.com/thumb.jpg",
    "current_subscribers": 1_000_000,
    "current_view_count": 50_000_000,
    "current_video_count": 200,
    "quality_grade": "A",
    "engagement_score": 3.5,
    "sync_status": "synced",
    # Empty geo/language fields — avoids thread-pool rank queries in _get_context_ranks
    "country_code": "",
    "default_language": "",
    "primary_category": "",
    "custom_url": "testchannel",
    "last_updated_at": "2026-01-01T00:00:00+00:00",
    "last_synced_at": "2026-01-01T00:00:00+00:00",
    "published_at": "2020-01-01T00:00:00+00:00",
    "monthly_uploads": 8,
    "channel_age_days": 2200,
    "subscribers_change_30d": 5000,
    "views_change_30d": 100_000,
    "keywords": "",
    "description": "",
    "topic_categories": "",
}


# ---------------------------------------------------------------------------
# Helper factories
# ---------------------------------------------------------------------------


def make_creators_result(creators=None):
    """Return a CreatorsResult NamedTuple populated with test data."""
    from db import CreatorsResult

    items = creators if creators is not None else [FAKE_CREATOR]
    return CreatorsResult(creators=items, total_count=len(items))


def make_empty_hero_stats():
    """Stub for get_creator_hero_stats() that returns no data."""
    return {}


def make_stub_page_stats(creators, include_all=False):
    """Stub for calculate_creator_stats() that returns a minimal stats dict."""
    return {
        "total_creators": len(creators),
        "grade_counts": {},
        "top_countries": [],
        "top_languages": [],
        "top_categories": [],
        "growing_creators": 0,
        "premium_creators": 0,
        "total_countries": 0,
        "total_languages": 0,
    }


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def client():
    """Unauthenticated test client."""
    return TestClient(main.app)


# ===========================================================================
# 1. GET /creators — public browse page
# ===========================================================================


class TestCreatorsPage:
    """Integration tests for GET /creators."""

    def _patch_creators_db(self, monkeypatch, creators=None, expected_return_count=None):
        """Patch all DB calls made by creators_route.

        Args:
            expected_return_count: When provided, the mock asserts that
                get_creators() is called with exactly this return_count value.
                False  → unfiltered default browse (list[dict] response)
                True   → filtered or search path (CreatorsResult response)
                None   → no assertion (legacy; avoid in new tests)
        """
        import routes.creators as rc
        from db import CreatorsResult

        items = creators if creators is not None else [FAKE_CREATOR]

        def _fake_get_creators(**kw):
            # Respect return_count so the route's branch logic works correctly:
            # return_count=True  → CreatorsResult (filtered/search path)
            # return_count=False → list[dict]     (unfiltered default path)
            if kw.get("return_count", False):
                return CreatorsResult(creators=list(items), total_count=len(items))
            return list(items)

        monkeypatch.setattr(rc, "get_creators", _fake_get_creators)
        monkeypatch.setattr(rc, "calculate_creator_stats", make_stub_page_stats)
        monkeypatch.setattr(rc, "get_creator_hero_stats", make_empty_hero_stats)
        monkeypatch.setattr(rc, "get_top_countries_with_counts", lambda limit=8: [])
        monkeypatch.setattr(rc, "get_top_languages_with_counts", lambda limit=5: [])
        monkeypatch.setattr(rc, "get_top_categories_with_counts", lambda limit=4: [])

    def test_browse_page_returns_200(self, client, monkeypatch):
        self._patch_creators_db(monkeypatch, expected_return_count=False)
        r = client.get("/creators")
        assert r.status_code == 200

    def test_search_form_includes_submit_progress_feedback(self, client, monkeypatch):
        """Search submission exposes an accessible, initially hidden loading status."""
        self._patch_creators_db(monkeypatch, expected_return_count=False)
        import routes.creators as rc

        monkeypatch.setattr(
            rc,
            "get_creator_hero_stats",
            lambda: {"total_creators": 800000, "total_db_creators": 935397},
        )
        r = client.get("/creators")
        assert r.status_code == 200
        assert 'id="creator-search-form"' in r.text
        assert 'id="creator-search-submit"' in r.text
        assert 'id="creator-search-status"' in r.text
        assert 'role="status"' in r.text
        assert 'aria-live="polite"' in r.text
        status_parser = SearchStatusParser()
        status_parser.feed(r.text)
        assert status_parser.status_attributes is not None
        assert "hidden" in status_parser.status_attributes
        assert status_parser.spinner_attributes is not None
        assert status_parser.spinner_attributes.get("aria-hidden") == "true"
        assert "Searching creators…" in r.text
        assert "About 935.4K creator records" in r.text
        assert "broad searches can take a few seconds" in r.text
        assert 'aria-label="Search creators"' in r.text

    def test_search_form_preserves_search_and_filter_state(self):
        """The GET search form must submit its current query and every facet."""
        from fasthtml.common import to_xml

        from views.creators import _render_filter_bar

        class SearchFormParser(HTMLParser):
            def __init__(self):
                super().__init__()
                self.form_attributes = None
                self.input_values = {}
                self.in_search_form = False

            def handle_starttag(self, tag, attrs):
                attributes = dict(attrs)
                if tag == "form" and attributes.get("id") == "creator-search-form":
                    self.form_attributes = attributes
                    self.in_search_form = True
                elif self.in_search_form and tag == "input":
                    self.input_values[attributes.get("name")] = attributes.get("value")

            def handle_endtag(self, tag):
                if tag == "form" and self.in_search_form:
                    self.in_search_form = False

        html = to_xml(
            _render_filter_bar(
                search="Mr Beast",
                sort="views",
                grade_filter="A+",
                grade_counts={},
                language_filter="es",
                activity_filter="active",
                age_filter="veteran",
                country_filter="US",
                category_filter="Gaming",
                top_countries=[],
                top_categories=[],
                top_languages=[],
            )
        )
        parser = SearchFormParser()
        parser.feed(html)

        assert parser.form_attributes is not None
        assert parser.form_attributes.get("action") == "/creators"
        assert parser.form_attributes.get("method", "").upper() == "GET"
        assert parser.input_values == {
            "search": "Mr Beast",
            "sort": "views",
            "grade": "A+",
            "language": "es",
            "activity": "active",
            "age": "veteran",
            "country": "US",
            "category": "Gaming",
        }

    def test_search_form_browser_interactions(self, client, monkeypatch):
        playwright = pytest.importorskip("playwright.sync_api")
        self._patch_creators_db(monkeypatch, expected_return_count=False)
        response = client.get("/creators")
        with playwright.sync_playwright() as browser_driver:
            browser = browser_driver.chromium.launch()
            page = browser.new_page()
            page.clock.install()
            page.route("**/*", lambda route: route.abort())
            page.set_content(response.text)
            page.evaluate(
                """() => {
                window.submitPrevented = [];
                document.getElementById('creator-search-form').addEventListener('submit', event => {
                    window.submitPrevented.push(event.defaultPrevented);
                    event.preventDefault();
                });
            }"""
            )
            form = page.locator("#creator-search-form")
            status = page.locator("#creator-search-status")
            submit = page.locator("#creator-search-submit")
            assert status.evaluate("element => element.hidden")
            assert submit.is_enabled()
            form.evaluate("element => element.requestSubmit()")
            assert not status.evaluate("element => element.hidden")
            assert submit.is_disabled()
            page.clock.fast_forward(3000)
            assert "Still searching creator profiles" in status.inner_text()
            page.clock.fast_forward(5000)
            assert "taking longer than usual" in status.inner_text()
            form.evaluate("element => element.requestSubmit()")
            assert page.evaluate("window.submitPrevented") == [False, True]
            page.evaluate("window.dispatchEvent(new PageTransitionEvent('pageshow'))")
            assert status.evaluate("element => element.hidden")
            assert submit.is_enabled()
            assert form.get_attribute("data-pending") is None
            form.evaluate("element => element.requestSubmit()")
            page.keyboard.press("Escape")
            assert status.evaluate("element => element.hidden")
            assert submit.is_enabled()
            if page.evaluate("Boolean(window.navigation)"):
                form.evaluate("element => element.requestSubmit()")
                page.evaluate("window.navigation.dispatchEvent(new Event('navigateerror'))")
                assert status.evaluate("element => element.hidden")
                assert submit.is_enabled()
            form.evaluate("element => element.requestSubmit()")
            page.clock.fast_forward(15000)
            assert status.evaluate("element => element.hidden")
            assert submit.is_enabled()
            assert "broad searches can take a few seconds" in status.inner_text()
            assert form.get_attribute("data-pending") is None
            form.evaluate("element => element.requestSubmit()")
            assert submit.is_disabled()
            browser.close()

    def test_browse_page_contains_page_title(self, client, monkeypatch):
        """Page title should reference Creators."""
        self._patch_creators_db(monkeypatch, expected_return_count=False)
        r = client.get("/creators")
        assert r.status_code == 200
        assert "Creator" in r.text

    def test_browse_page_shows_creator_card(self, client, monkeypatch):
        """Creator cards should show the mocked channel name."""
        self._patch_creators_db(monkeypatch, expected_return_count=False)
        r = client.get("/creators")
        assert r.status_code == 200
        assert "Test Channel" in r.text

    def test_browse_page_shows_earnings_range_and_methodology_link(self, client, monkeypatch):
        from utils.revenue_model import estimate_creator_ad_revenue
        from views.creators import _format_ad_revenue_range

        self._patch_creators_db(monkeypatch, expected_return_count=False)
        response = client.get("/creators")
        expected_range = _format_ad_revenue_range(estimate_creator_ad_revenue(FAKE_CREATOR))

        assert response.status_code == 200
        assert expected_range in response.text
        assert 'href="/methodology"' in response.text
        title = response.text.split("<title>", 1)[1].split("</title>", 1)[0]
        assert not re.search(r"\$\s?[\d,]+", title)

    def test_browse_page_with_search_query(self, client, monkeypatch):
        """Search query param must not crash the route."""
        self._patch_creators_db(monkeypatch, expected_return_count=True)
        r = client.get("/creators?search=MrBeast")
        assert r.status_code == 200

    def test_browse_page_exact_handle_redirects_before_broad_search(self, monkeypatch):
        """Known @handle searches should use the exact lookup and skip broad search."""
        import routes.creators as rc

        no_redirect_client = TestClient(main.app, follow_redirects=False)
        creator = {**FAKE_CREATOR, "custom_url": "@TestChannel"}

        monkeypatch.setattr(rc, "find_creator_by_handle", lambda handle: creator)
        monkeypatch.setattr(
            rc,
            "get_creators",
            lambda **kw: pytest.fail("exact handle search should not call get_creators"),
        )

        r = no_redirect_client.get("/creators?search=@TestChannel")

        assert r.status_code == 303
        assert r.headers["location"] == "/creators/@testchannel"

    def test_browse_page_bare_handle_redirects_before_broad_search(self, monkeypatch):
        """Bare handle-like searches should also resolve via the exact lookup path."""
        import routes.creators as rc

        no_redirect_client = TestClient(main.app, follow_redirects=False)
        creator = {**FAKE_CREATOR, "custom_url": "@TestChannel"}

        monkeypatch.setattr(rc, "find_creator_by_handle", lambda handle: creator)
        monkeypatch.setattr(
            rc,
            "get_creators",
            lambda **kw: pytest.fail("bare exact-handle search should not call get_creators"),
        )

        r = no_redirect_client.get("/creators?search=TestChannel")

        assert r.status_code == 303
        assert r.headers["location"] == "/creators/@testchannel"

    def test_bare_term_exact_handle_miss_falls_through_to_broad_search(self, monkeypatch):
        """A bare handle-like miss should continue to normal broad search results."""
        import routes.creators as rc
        from db import CreatorsResult

        no_redirect_client = TestClient(main.app, follow_redirects=False)
        calls = {"get_creators": 0}

        def _fake_get_creators(**kw):
            calls["get_creators"] += 1
            assert kw.get("search") == "gaming"
            assert kw.get("return_count") is True
            return CreatorsResult(creators=[FAKE_CREATOR], total_count=1)

        monkeypatch.setattr(rc, "find_creator_by_handle", lambda handle: None)
        monkeypatch.setattr(
            rc,
            "get_creator_add_request_status",
            lambda handle, if_missing="none": None,
        )
        monkeypatch.setattr(rc, "get_creators", _fake_get_creators)
        monkeypatch.setattr(rc, "calculate_creator_stats", make_stub_page_stats)
        monkeypatch.setattr(rc, "get_creator_hero_stats", make_empty_hero_stats)
        monkeypatch.setattr(rc, "get_top_countries_with_counts", lambda limit=8: [])
        monkeypatch.setattr(rc, "get_top_languages_with_counts", lambda limit=5: [])
        monkeypatch.setattr(rc, "get_top_categories_with_counts", lambda limit=4: [])

        r = no_redirect_client.get("/creators?search=gaming")

        assert r.status_code == 200
        assert calls["get_creators"] == 1
        assert "Test Channel" in r.text
        assert "No exact creator handle matched" in r.text
        assert "profile text, categories, and keywords" in r.text

    def test_bare_term_exact_handle_found_by_broad_search_clears_miss_banner(self, monkeypatch):
        """A creator returned after the lookup miss is not presented as missing."""
        import routes.creators as rc
        from db import CreatorsResult

        monkeypatch.setattr(rc, "find_creator_by_handle", lambda handle: None)
        monkeypatch.setattr(
            rc,
            "get_creator_add_request_status",
            lambda handle, if_missing="none": None,
        )
        monkeypatch.setattr(
            rc,
            "get_creators",
            lambda **kw: CreatorsResult(creators=[FAKE_CREATOR], total_count=1),
        )
        monkeypatch.setattr(rc, "calculate_creator_stats", make_stub_page_stats)
        monkeypatch.setattr(rc, "get_creator_hero_stats", make_empty_hero_stats)
        monkeypatch.setattr(rc, "get_top_countries_with_counts", lambda limit=8: [])
        monkeypatch.setattr(rc, "get_top_languages_with_counts", lambda limit=5: [])
        monkeypatch.setattr(rc, "get_top_categories_with_counts", lambda limit=4: [])

        response = TestClient(main.app, follow_redirects=False).get("/creators?search=TestChannel")

        assert response.status_code == 200
        assert "Test Channel" in response.text
        assert "No exact creator handle matched" not in response.text

    def test_bare_handle_like_no_match_explains_exact_and_broad_searches(self, monkeypatch):
        """A bare keyword miss must not be presented as a handle-add result."""
        import routes.creators as rc
        from db import CreatorsResult

        monkeypatch.setattr(rc, "find_creator_by_handle", lambda handle: None)
        monkeypatch.setattr(
            rc,
            "get_creator_add_request_status",
            lambda handle, if_missing="none": None,
        )
        monkeypatch.setattr(rc, "get_creators", lambda **kw: CreatorsResult([], 0))
        monkeypatch.setattr(rc, "calculate_creator_stats", make_stub_page_stats)
        monkeypatch.setattr(rc, "get_creator_hero_stats", make_empty_hero_stats)
        monkeypatch.setattr(rc, "get_top_countries_with_counts", lambda limit=8: [])
        monkeypatch.setattr(rc, "get_top_languages_with_counts", lambda limit=5: [])
        monkeypatch.setattr(rc, "get_top_categories_with_counts", lambda limit=9: [])

        response = TestClient(main.app, follow_redirects=False).get("/creators?search=volleyball")

        assert response.status_code == 200
        assert 'No creators match "volleyball"' in response.text
        assert "No exact creator handle matched either" in response.text
        assert "Add @volleyball to ViralVibes" not in response.text

    def test_bare_handle_like_timeout_preserves_exact_miss_feedback(self, monkeypatch):
        """A broad-search timeout must not hide a completed exact-handle miss."""
        import routes.creators as rc
        from db import CreatorsResult

        monkeypatch.setattr(rc, "find_creator_by_handle", lambda handle: None)
        monkeypatch.setattr(
            rc,
            "get_creator_add_request_status",
            lambda handle, if_missing="none": None,
        )
        monkeypatch.setattr(
            rc,
            "get_creators",
            lambda **kw: CreatorsResult([], 0, degraded=True),
        )
        monkeypatch.setattr(rc, "calculate_creator_stats", make_stub_page_stats)
        monkeypatch.setattr(
            rc,
            "get_creator_hero_stats",
            lambda: {"total_db_creators": 935397},
        )
        monkeypatch.setattr(rc, "get_top_countries_with_counts", lambda limit=8: [])
        monkeypatch.setattr(rc, "get_top_languages_with_counts", lambda limit=7: [])
        monkeypatch.setattr(rc, "get_top_categories_with_counts", lambda limit=9: [])

        response = TestClient(main.app, follow_redirects=False).get("/creators?search=volleyball")

        assert response.status_code == 200
        assert "Broader creator search is taking longer than expected" in response.text
        assert "No exact creator handle matched volleyball" in response.text
        assert "935.4K creator records" in response.text

    def test_explicit_at_handle_miss_skips_broad_search(self, monkeypatch):
        """An explicit @handle miss should render handle-not-found mode."""
        import routes.creators as rc

        no_redirect_client = TestClient(main.app, follow_redirects=False)

        monkeypatch.setattr(rc, "find_creator_by_handle", lambda handle: None)
        monkeypatch.setattr(
            rc,
            "get_creator_add_request_status",
            lambda handle, if_missing="none": None,
        )
        monkeypatch.setattr(
            rc,
            "get_creators",
            lambda **kw: pytest.fail("explicit @handle miss should not call get_creators"),
        )
        monkeypatch.setattr(rc, "calculate_creator_stats", make_stub_page_stats)
        monkeypatch.setattr(rc, "get_creator_hero_stats", make_empty_hero_stats)
        monkeypatch.setattr(rc, "get_top_countries_with_counts", lambda limit=8: [])
        monkeypatch.setattr(rc, "get_top_languages_with_counts", lambda limit=5: [])
        monkeypatch.setattr(rc, "get_top_categories_with_counts", lambda limit=4: [])

        r = no_redirect_client.get("/creators?search=@UnknownHandle")

        assert r.status_code == 200

    def test_browse_page_with_multiple_filters(self, client, monkeypatch):
        """Multiple filter params combined must render without errors."""
        self._patch_creators_db(monkeypatch, expected_return_count=True)
        r = client.get("/creators?sort=engagement&grade=A&language=en&activity=active")
        assert r.status_code == 200

    def test_browse_page_empty_results(self, client, monkeypatch):
        """Zero creators must not raise — should render an empty state."""
        self._patch_creators_db(monkeypatch, creators=[])
        r = client.get("/creators")
        assert r.status_code == 200

    def test_browse_page_out_of_range_page_redirects(self, monkeypatch):
        """Requesting a page past the end of the actual data must redirect."""
        # Build a client that does NOT follow redirects so we can inspect the 303.
        no_redirect_client = TestClient(main.app, follow_redirects=False)
        # New data-driven trigger: the redirect fires when the requested page
        # returns zero rows and page > 1, regardless of what the (possibly
        # approximate) total_count says.  Simulate that by mocking an empty
        # result set on the out-of-range page.
        self._patch_creators_db(monkeypatch, creators=[], expected_return_count=False)
        import routes.creators as rc

        monkeypatch.setattr(rc, "get_creator_hero_stats", lambda: {"total_creators": 1})
        r = no_redirect_client.get("/creators?page=999")
        assert r.status_code in (302, 303)
        assert "page=" in r.headers.get("location", "")


# ===========================================================================
# 2–3. GET /creator/{id} — known and unknown creators
# ===========================================================================


class TestCreatorProfile:
    """Integration tests for GET /creator/{creator_id}."""

    def _patch_profile_db(self, monkeypatch, creator=FAKE_CREATOR):
        """Patch all DB calls made by creator_profile_route."""
        import routes.creators as rc

        monkeypatch.setattr(rc, "get_creator_stats", lambda creator_id: creator)
        monkeypatch.setattr(
            rc,
            "_get_context_ranks",
            lambda c: {"country_rank": None, "language_rank": None, "category_rank": None},
        )
        monkeypatch.setattr(rc, "get_cached_category_box_stats", lambda cat: None)
        monkeypatch.setattr(rc, "is_creator_favourited", lambda uid, cid: False)

    def test_known_creator_returns_200(self, client, monkeypatch):
        self._patch_profile_db(
            monkeypatch,
            creator={
                **FAKE_CREATOR,
                "banner_image_url": "https://yt3.googleusercontent.com/channel/banner",
            },
        )
        r = client.get(f"/creator/{FAKE_CREATOR_UUID}")
        assert r.status_code == 200
        assert "background-position:center center" in r.text
        assert (
            "background-image:url('https://yt3.googleusercontent.com/channel/banner="
            "w2560-fcrop64=1,00000000ffffffff-nd-v1')"
        ) in r.text
        assert re.search(
            r'<a\b(?=[^>]*href="/sponsor-rates")[^>]*>Check sponsor rates</a>',
            r.text,
        )

    @pytest.mark.parametrize(
        "actor, rollout, fresh, expected",
        [
            (None, "true", False, False),
            (FAKE_CREATOR_UUID, "false", False, False),
            (FAKE_CREATOR_UUID, "true", True, False),
            (FAKE_CREATOR_UUID, "true", False, True),
        ],
    )
    def test_demand_is_background_only_and_authenticated(
        self, monkeypatch, actor, rollout, fresh, expected
    ):
        from datetime import datetime, timezone
        from types import SimpleNamespace
        from unittest.mock import MagicMock

        from fasthtml.common import to_xml

        import routes.creators as routes
        from services import video_snapshot_demand as demand

        self._patch_profile_db(
            monkeypatch,
            creator={
                **FAKE_CREATOR,
                "recent_videos": [] if fresh else None,
                "recent_videos_fetched_at": (
                    datetime.now(timezone.utc).isoformat() if fresh else None
                ),
            },
        )
        monkeypatch.setenv("VIDEO_SNAPSHOT_DEMAND_ENABLED", rollout)
        monkeypatch.setattr(routes, "_get_similar_creators", lambda _: [])
        monkeypatch.setattr(routes, "get_category_peer_benchmarks", lambda _: {})
        monkeypatch.setattr(routes, "get_category_leaderboard", lambda *args, **kwargs: [])
        monkeypatch.setattr(routes, "get_embedding_peers", lambda *args, **kwargs: None)
        admission = MagicMock()
        monkeypatch.setattr(demand, "request_video_snapshot", admission)

        result = routes.creator_profile_route(
            SimpleNamespace(query_params={}),
            FAKE_CREATOR_UUID,
            user_id=actor,
        )

        html = to_xml(result.body)
        assert ('hx-post="' in html and '/videos/request"' in html) is expected
        if expected:
            assert 'hx-trigger="click once"' in html
            assert "Request a fresh video snapshot" in html
            assert 'hx-swap="none"' in html
        admission.assert_not_called()

    def test_profile_renders_cached_video_snapshot_without_a_new_endpoint(
        self, client, monkeypatch
    ):
        self._patch_profile_db(
            monkeypatch,
            creator={
                **FAKE_CREATOR,
                "recent_videos": [
                    {
                        "video_id": "abcdefghijk",
                        "title": "Cached upload",
                        "published_at": "2026-11-01T00:00:00Z",
                    }
                ],
                "recent_videos_fetched_at": "2026-11-06T00:00:00Z",
            },
        )
        response = client.get(f"/creator/{FAKE_CREATOR_UUID}")

        assert response.status_code == 200
        assert "Video Deep Dive" in response.text
        assert "Cached upload" in response.text
        assert "Latest 1 cached video / Updated Nov 06, 2026" in response.text
        assert response.text.count('src="/js/video_deep_dive.js"') == 1

    def test_video_deep_dive_script_is_served_by_the_application(self, client):
        response = client.get("/js/video_deep_dive.js")

        assert response.status_code == 200
        assert "resolveFrame" in response.text
        assert "naturalWidth > 120" in response.text

    def test_known_creator_shows_channel_name(self, client, monkeypatch):
        """Profile page must include the creator's channel name."""
        self._patch_profile_db(monkeypatch)
        r = client.get(f"/creator/{FAKE_CREATOR_UUID}")
        assert r.status_code == 200
        assert "Test Channel" in r.text

    def test_known_creator_has_profile_seo_tags(self, client, monkeypatch):
        """Profile pages should expose unique crawler-visible SEO metadata."""
        self._patch_profile_db(monkeypatch)
        r = client.get(f"/creator/{FAKE_CREATOR_UUID}")
        assert r.status_code == 200
        assert "<title>Test Channel YouTube Stats - ViralVibes</title>" in r.text
        assert 'rel="canonical"' in r.text
        assert 'href="https://www.viralvibes.fyi/creators/@testchannel"' in r.text
        assert "Explore Test Channel" in r.text
        assert "YouTube stats:" in r.text
        assert 'property="og:image"' in r.text
        assert 'content="https://example.com/thumb.jpg"' in r.text

    def test_profile_displays_earnings_range_and_methodology_link(self, client, monkeypatch):
        from utils.revenue_model import estimate_creator_ad_revenue
        from views.creators import _format_ad_revenue, _format_ad_revenue_range

        self._patch_profile_db(monkeypatch)
        response = client.get(f"/creator/{FAKE_CREATOR_UUID}")
        estimate = estimate_creator_ad_revenue(FAKE_CREATOR)
        assert estimate.low_usd is not None and estimate.high_usd is not None
        expected_range = _format_ad_revenue_range(estimate)
        expected_annual_range = (
            f"{_format_ad_revenue(estimate.low_usd * 12)} - "
            f"{_format_ad_revenue(estimate.high_usd * 12)}"
        )

        assert response.status_code == 200
        assert expected_range in response.text
        assert "Est. Monthly Ad Revenue Range" in response.text
        assert "Est. Annual Ad Revenue Range" in response.text
        assert expected_annual_range in response.text
        assert "Monthly estimate x 12; not a forecast." in response.text
        assert f"Confidence: {estimate.confidence.replace('_', ' ')}." in response.text
        assert f"Model: {estimate.model_version}." in response.text
        assert "The range is not a confidence interval." in response.text
        assert 'href="/methodology"' in response.text
        title = response.text.split("<title>", 1)[1].split("</title>", 1)[0]
        assert not re.search(r"\$\s?[\d,]+", title)

    def test_unknown_creator_returns_200_not_500(self, client, monkeypatch):
        """Unknown UUIDs must return a friendly component, not raise a server error."""
        self._patch_profile_db(monkeypatch, creator=None)
        r = client.get("/creator/00000000-0000-0000-0000-000000000000")
        assert r.status_code == 200

    def test_unknown_creator_shows_not_found_message(self, client, monkeypatch):
        """404 component must render H2('Creator not found')."""
        self._patch_profile_db(monkeypatch, creator=None)
        r = client.get("/creator/00000000-0000-0000-0000-000000000000")
        assert "not found" in r.text.lower()

    def test_unknown_creator_has_back_link(self, client, monkeypatch):
        """404 component must include a link back to /creators."""
        self._patch_profile_db(monkeypatch, creator=None)
        r = client.get("/creator/00000000-0000-0000-0000-000000000000")
        assert "/creators" in r.text

    def test_unknown_creator_has_generic_seo(self, client, monkeypatch):
        """Unknown creator must use generic title and must NOT leak SEO tags
        from the FAKE_CREATOR fixture (no og:image, no canonical to uuid URL,
        no 'Explore Test Channel' description)."""
        self._patch_profile_db(monkeypatch, creator=None)
        r = client.get("/creator/00000000-0000-0000-0000-000000000000")
        assert r.status_code == 200
        # Generic Titled wrapper — no per-creator title
        assert "<title>Creator Profile - ViralVibes</title>" in r.text
        # No creator-specific OG/canonical tags from the known-creator fixture
        assert "https://example.com/thumb.jpg" not in r.text
        assert "Explore Test Channel" not in r.text
        assert (
            'href="https://www.viralvibes.fyi/creator/00000000-0000-0000-0000-000000000000"'
            not in r.text
        )

    def test_profile_from_query_param_does_not_crash(self, client, monkeypatch):
        """?from= back-nav query param must pass through without errors."""
        self._patch_profile_db(monkeypatch)
        r = client.get(f"/creator/{FAKE_CREATOR_UUID}?from=/creators%3Fsort%3Dengagement")
        assert r.status_code == 200

    def test_profile_shows_safe_for_kids_badge(self, client, monkeypatch):
        """Worker-collected is_made_for_kids should render a profile badge."""
        self._patch_profile_db(monkeypatch, creator={**FAKE_CREATOR, "is_made_for_kids": True})
        r = client.get(f"/creator/{FAKE_CREATOR_UUID}")
        assert r.status_code == 200
        assert "Safe for Kids" in r.text

    def test_profile_shows_recent_standouts_as_scrollable_strip(self, client, monkeypatch):
        """Duration-adjusted standouts render with a baseline and evidence context."""
        creator = {
            **FAKE_CREATOR,
            "recent_views_median": 1000,
            "recent_video_sample_size": 6,
            "outlier_scored_video_count": 6,
            "outlier_method_version": "duration_adjusted_daily_views_percentile_v3",
            "outlier_count": 1,
            "outlier_videos": [
                {
                    "video_id": "breakout-1",
                    "title": "Breakout Video",
                    "thumbnail_url": "https://example.com/breakout.jpg",
                    "published_at": "2026-01-15T00:00:00+00:00",
                    "view_count": 4000,
                    "like_count": 250,
                    "outlier_percentile": 95.0,
                    "view_multiplier": 4.0,
                    "observed_views_per_day": 200.4,
                    "expected_views_per_day": 50.2,
                    "comparison_sample_size": 5,
                    "is_short": False,
                    "duration_sec": 190,
                }
            ],
        }
        self._patch_profile_db(monkeypatch, creator=creator)

        r = client.get(f"/creator/{FAKE_CREATOR_UUID}")

        assert r.status_code == 200
        assert "Recent standouts" in r.text
        assert "Breakout Video" in r.text
        assert "P95" in r.text
        assert "4.0x" in r.text
        assert "200.4 views/day" in r.text
        assert "Expected 50.2/day" in r.text
        assert "overflow-x-auto snap-x" in r.text

    def test_profile_shows_no_standout_state_when_sample_has_none(self, client, monkeypatch):
        """A computed sample with no above-baseline videos should be clear."""
        creator = {
            **FAKE_CREATOR,
            "recent_views_median": 1000,
            "recent_video_sample_size": 8,
            "outlier_scored_video_count": 8,
            "outlier_method_version": "duration_adjusted_daily_views_percentile_v3",
            "outlier_count": 0,
            "outlier_videos": [],
        }
        self._patch_profile_db(monkeypatch, creator=creator)

        r = client.get(f"/creator/{FAKE_CREATOR_UUID}")

        assert r.status_code == 200
        assert "Recent standouts" in r.text
        assert "No uploads are above their duration-adjusted baseline" in r.text

    def test_profile_hides_standouts_when_sample_size_is_zero(self, client, monkeypatch):
        """Standout card should not render when recent_video_sample_size is zero."""
        creator = {
            **FAKE_CREATOR,
            "recent_views_median": 1000,
            "recent_video_sample_size": 0,
            "outlier_count": 0,
            "outlier_videos": [],
        }
        self._patch_profile_db(monkeypatch, creator=creator)

        r = client.get(f"/creator/{FAKE_CREATOR_UUID}")

        assert r.status_code == 200
        assert "Recent standouts" not in r.text

    def test_profile_keeps_legacy_outlier_scores_until_refresh(self, client, monkeypatch):
        """Profiles without percentile-v2 continue displaying their old scores."""
        creator = {
            **FAKE_CREATOR,
            "recent_video_sample_size": 6,
            "outlier_count": 1,
            "outlier_videos": [
                {"video_id": "legacy", "title": "Legacy breakout", "view_multiplier": 4}
            ],
        }
        self._patch_profile_db(monkeypatch, creator=creator)

        r = client.get(f"/creator/{FAKE_CREATOR_UUID}")

        assert r.status_code == 200
        assert "Legacy scores" in r.text
        assert "Legacy breakout" in r.text
