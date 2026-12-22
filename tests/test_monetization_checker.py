"""Tests for the public YouTube monetization checker."""

from unittest.mock import MagicMock
from datetime import datetime, timedelta, timezone
import pytest
from starlette.testclient import TestClient

import main
from services.monetization_checker import (
    CreatorSignals,
    MonetizationLookupError,
    StudioMetrics,
    build_creator_signals_from_cache,
    build_creator_signals_from_creator,
    build_monetization_checker_cache,
    compare_ypp_targets,
    monetization_checker_cache_is_stale,
    parse_channel_input,
)


def _result(*, subscribers: int, recent_upload_count: int = 3):
    return CreatorSignals(
        channel_id="UCaaaaaaaaaaaaaaaaaaaaaa",
        title="Test Channel",
        thumbnail_url="https://example.com/thumb.jpg",
        subscribers=subscribers,
        video_count=4,
        lifetime_view_count=100000,
        country="US",
        published_at="2020-01-01T00:00:00Z",
        recent_upload_count=recent_upload_count,
        fetched_at="2026-12-03T00:00:00+00:00",
    )


def test_parse_channel_input_supports_handle_url_and_uc_id():
    assert parse_channel_input("@MKBHD").kind == "handle"
    assert parse_channel_input("https://www.youtube.com/@MKBHD").kind == "handle"
    assert parse_channel_input("youtube.com/channel/UCaaaaaaaaaaaaaaaaaaaaaa").kind == "id"
    assert parse_channel_input("Marques Brownlee").kind == "name"


def test_monetization_checker_form_uses_shared_creator_search():
    from fasthtml.common import to_xml

    from views.monetization_checker import monetization_checker_form

    html = to_xml(monetization_checker_form(value="@MKBHD"))

    assert 'id="channel"' in html
    assert 'name="channel"' in html
    assert 'value="@MKBHD"' in html
    assert (
        'hx-get="/creators/search-suggest?target=monetization-creator-search-suggestions"' in html
    )
    assert 'id="monetization-creator-search-suggestions"' in html
    assert "pl-10" in html


@pytest.mark.parametrize(
    ("value", "icon", "label"),
    [
        (True, "check", "Entered numeric thresholds met"),
        (False, "close", "One or more numeric thresholds not met"),
        (None, "info", "Add the missing Studio metric"),
    ],
)
def test_comparison_status_renders_distinct_accessible_states(value, icon, label):
    from fasthtml.common import to_xml

    from views.monetization_checker import _comparison_status

    html = to_xml(_comparison_status(value, True, StudioMetrics()))

    assert f'<uk-icon icon="{icon}" aria-hidden="true"' in html
    assert 'role="status"' in html
    assert label in html


def test_parse_channel_input_does_not_extract_bare_id_from_text():
    channel_input = parse_channel_input("Compare UCaaaaaaaaaaaaaaaaaaaaaa now")
    assert channel_input.kind == "name"
    assert channel_input.value == "Compare UCaaaaaaaaaaaaaaaaaaaaaa now"


def test_parse_channel_input_rejects_video_url():
    with pytest.raises(MonetizationLookupError):
        parse_channel_input("https://youtu.be/dQw4w9WgXcQ")


def test_studio_metric_rejects_non_ascii_digits_with_input_error():
    with pytest.raises(MonetizationLookupError, match="Studio metrics"):
        main._parse_studio_metric({"watch_hours": "²"}, "watch_hours", 100_000_000)


def test_ypp_comparison_uses_studio_metrics_and_distinguishes_2027_rules():
    signals = _result(subscribers=1000)
    comparison = compare_ypp_targets(
        signals,
        StudioMetrics(
            qualified_watch_hours_365d=4000,
            qualified_shorts_views_90d=10_000_000,
        ),
    )
    assert comparison.expanded_ypp is True
    assert comparison.full_ypp_current is True
    assert comparison.full_ypp_2027 is False


def test_ypp_comparison_does_not_infer_missing_studio_metrics():
    signals = _result(subscribers=700)
    comparison = compare_ypp_targets(signals, StudioMetrics())
    assert comparison.expanded_ypp is None
    assert comparison.full_ypp_current is False
    assert comparison.full_ypp_2027 is False


def test_hidden_subscriber_count_keeps_threshold_comparison_unknown():
    signals = _result(subscribers=None)
    comparison = compare_ypp_targets(
        signals,
        StudioMetrics(
            qualified_watch_hours_365d=9000,
            qualified_shorts_views_90d=25_000_000,
        ),
    )
    assert comparison.expanded_ypp is None
    assert comparison.full_ypp_current is None
    assert comparison.full_ypp_2027 is None


def test_monetization_page_loads_anonymously(monkeypatch):
    result = _result(subscribers=499)
    monkeypatch.setattr(main, "_lookup_monetization", MagicMock(return_value=(result, False, "")))
    client = TestClient(main.app)

    response = client.get("/tools/youtube-monetization-checker?channel=%40MKBHD")

    assert response.status_code == 200
    assert "YouTube Monetization Checker" in response.text
    assert "Public signals" in response.text
    assert "Not assessed from public channel data" in response.text
    assert "Feb 1, 2027" in response.text
    assert 'for="watch_hours"' in response.text
    assert 'for="shorts_views"' in response.text
    assert 'aria-label="Subscribers"' in response.text
    assert "public, s-maxage=60, stale-while-revalidate=30" in response.headers["cache-control"]


def test_fresh_worker_signals_build_result_from_database():
    now = datetime.now(timezone.utc)
    creator = {
        "id": "creator-1",
        "channel_id": "UCaaaaaaaaaaaaaaaaaaaaaa",
        "channel_name": "Stored Creator",
        "channel_thumbnail_url": "https://example.com/thumb.jpg",
        "current_subscribers": 700,
        "current_view_count": 500000,
        "current_video_count": 40,
        "country_code": "US",
        "channel_age_days": 730,
        "sync_status": "synced",
        "archived_at": None,
        "last_synced_at": now.isoformat(),
        "recent_uploads_90d_checked_at": now.isoformat(),
        "recent_uploads_90d_count": 3,
    }

    result = build_creator_signals_from_creator("@StoredCreator", creator)

    assert result is not None
    assert result.title == "Stored Creator"
    assert result.recent_upload_count == 3
    assert result.lifetime_view_count == 500000


def test_worker_cache_round_trips_public_signals_and_thresholds():
    now = datetime.now(timezone.utc)
    creator = {
        "channel_id": "UCaaaaaaaaaaaaaaaaaaaaaa",
        "channel_name": "Stored Creator",
        "channel_thumbnail_url": "https://example.com/thumb.jpg",
        "current_subscribers": 1200,
        "current_view_count": 500000,
        "current_video_count": 40,
        "country_code": "US",
        "published_at": "2020-01-01T00:00:00Z",
        "sync_status": "synced",
        "last_synced_at": now.isoformat(),
        "recent_uploads_90d_checked_at": now.isoformat(),
        "recent_uploads_90d_count": 3,
    }

    cache = build_monetization_checker_cache(creator)

    assert cache is not None
    assert cache["version"] == 1
    assert cache["public_thresholds"]["full_ypp_current"] is None
    assert (
        build_creator_signals_from_cache({**creator, "monetization_checker_cache": cache}).title
        == "Stored Creator"
    )
    assert monetization_checker_cache_is_stale(cache, now=now) is False


def test_worker_cache_ignores_wrong_channel_and_expires_after_31_days():
    now = datetime.now(timezone.utc)
    creator = {
        "channel_id": "UCaaaaaaaaaaaaaaaaaaaaaa",
        "channel_name": "Stored Creator",
        "current_subscribers": 1200,
        "current_view_count": 500000,
        "current_video_count": 40,
        "sync_status": "synced",
        "last_synced_at": now.isoformat(),
        "recent_uploads_90d_checked_at": now.isoformat(),
        "recent_uploads_90d_count": 3,
    }
    cache = build_monetization_checker_cache(creator)
    assert cache is not None

    assert (
        build_creator_signals_from_cache(
            {"channel_id": "UCbbbbbbbbbbbbbbbbbbbbbb", "monetization_checker_cache": cache}
        )
        is None
    )
    assert monetization_checker_cache_is_stale(cache, now=now + timedelta(days=32)) is True


def test_cached_result_suppresses_subscriber_count_after_visibility_changes():
    now = datetime.now(timezone.utc)
    creator = {
        "channel_id": "UCaaaaaaaaaaaaaaaaaaaaaa",
        "channel_name": "Stored Creator",
        "current_subscribers": 1200,
        "current_view_count": 500000,
        "current_video_count": 40,
        "sync_status": "synced",
        "last_synced_at": now.isoformat(),
        "recent_uploads_90d_checked_at": now.isoformat(),
        "recent_uploads_90d_count": 3,
        "hidden_subscriber_count": False,
    }
    creator["monetization_checker_cache"] = build_monetization_checker_cache(creator)
    creator["hidden_subscriber_count"] = True

    result = build_creator_signals_from_cache(creator)
    comparison = compare_ypp_targets(
        result,
        StudioMetrics(
            qualified_watch_hours_365d=4000,
            qualified_shorts_views_90d=10_000_000,
        ),
    )

    assert result.subscribers is None
    assert comparison.full_ypp_current is None


def test_archived_cached_creator_is_rejected_by_page_and_status_lookups(monkeypatch):
    now = datetime.now(timezone.utc)
    creator = {
        "id": "creator-1",
        "channel_id": "UCaaaaaaaaaaaaaaaaaaaaaa",
        "channel_name": "Stored Creator",
        "current_subscribers": 1200,
        "current_view_count": 500000,
        "current_video_count": 40,
        "sync_status": "failed",
        "archived_at": now.isoformat(),
        "last_synced_at": now.isoformat(),
        "recent_uploads_90d_checked_at": now.isoformat(),
        "recent_uploads_90d_count": 3,
    }
    creator["monetization_checker_cache"] = build_monetization_checker_cache(
        {**creator, "sync_status": "synced", "archived_at": None}
    )
    monkeypatch.setattr(main, "find_creator_by_handle", lambda _handle: creator)
    result, pending, error = main._lookup_monetization("@StoredCreator")
    status = main._lookup_monetization_status("@StoredCreator")

    assert result is None
    assert pending is False
    assert error
    assert status["status"] == "failed"


def test_stale_worker_signal_returns_no_result():
    creator = {
        "channel_id": "UCaaaaaaaaaaaaaaaaaaaaaa",
        "sync_status": "synced",
        "last_synced_at": "2020-01-01T00:00:00+00:00",
        "recent_uploads_90d_checked_at": "2020-01-01T00:00:00+00:00",
        "recent_uploads_90d_count": 0,
    }
    assert build_creator_signals_from_creator("@StoredCreator", creator) is None


def test_known_creator_without_cache_queues_sync(monkeypatch):
    now = datetime.now(timezone.utc)
    creator = {
        "id": "creator-1",
        "channel_id": "UCaaaaaaaaaaaaaaaaaaaaaa",
        "channel_name": "Stored Creator",
        "current_subscribers": 700,
        "current_view_count": 500000,
        "current_video_count": 40,
        "channel_age_days": 730,
        "sync_status": "synced",
        "archived_at": None,
        "last_synced_at": now.isoformat(),
        "recent_uploads_90d_checked_at": now.isoformat(),
        "recent_uploads_90d_count": 3,
    }
    monkeypatch.setattr(main, "find_creator_by_handle", lambda _handle: creator)
    queue = MagicMock(return_value=True)
    monkeypatch.setattr(main, "queue_creator_sync", queue)
    result, pending, error = main._lookup_monetization("@StoredCreator")

    assert result is None
    assert pending is True
    assert error == ""
    queue.assert_called_once_with("creator-1", source="monetization_checker")


def test_route_queues_unknown_channel_through_add_workflow(monkeypatch):
    monkeypatch.setattr(main, "find_creator_by_handle", lambda _handle: None)
    monkeypatch.setattr(main, "get_creator_search_suggestions", lambda *_args, **_kwargs: [])
    queue = MagicMock(return_value=(True, "queued", None))
    monkeypatch.setattr(main, "queue_creator_add_request", queue)

    result, pending, error = main._lookup_monetization("@NewChannel")

    assert result is None
    assert pending is True
    assert error == ""
    queue.assert_called_once_with("@NewChannel", None, source="monetization_checker")


@pytest.mark.parametrize("channel_name", ["Marques Brownlee", "MKBHD"])
def test_route_resolves_exact_channel_name_before_lookup(monkeypatch, channel_name):
    now = datetime.now(timezone.utc).isoformat()
    creator = {
        "id": "creator-1",
        "channel_id": "UCaaaaaaaaaaaaaaaaaaaaaa",
        "channel_name": channel_name,
        "current_subscribers": 700,
        "current_view_count": 500000,
        "current_video_count": 40,
        "sync_status": "synced",
        "archived_at": None,
        "last_synced_at": now,
        "recent_uploads_90d_checked_at": now,
        "recent_uploads_90d_count": 3,
    }
    creator["monetization_checker_cache"] = build_monetization_checker_cache(creator)
    suggestions = MagicMock(return_value=[creator])
    handle_lookup = MagicMock(return_value=None)
    monkeypatch.setattr(main, "get_creator_search_suggestions", suggestions)
    monkeypatch.setattr(main, "find_creator_by_handle", handle_lookup)
    response = TestClient(main.app).post(
        "/tools/youtube-monetization-checker",
        data={"channel": channel_name},
    )

    assert response.status_code == 200
    assert "Public signals" in response.text
    assert channel_name in response.text
    suggestions.assert_called_once_with(channel_name, limit=8)
    if channel_name == "MKBHD":
        handle_lookup.assert_called_once_with(channel_name)
    else:
        handle_lookup.assert_not_called()


def test_route_does_not_queue_unmatched_channel_name(monkeypatch):
    suggestions = MagicMock(return_value=[])
    monkeypatch.setattr(main, "get_creator_search_suggestions", suggestions)
    monkeypatch.setattr(main, "find_creator_by_handle", lambda _handle: None)
    queue = MagicMock()
    monkeypatch.setattr(main, "queue_creator_add_request", queue)

    result, pending, error = main._lookup_monetization("Channel With No Match")

    assert result is None
    assert pending is False
    assert (
        error
        == "No exact channel name match. Select a suggestion or enter a channel URL or @handle."
    )
    suggestions.assert_called_once_with("Channel With No Match", limit=8)
    queue.assert_not_called()


def test_known_creator_cache_miss_queues_sync(monkeypatch):
    creator = {"id": "creator-1", "sync_status": "synced"}
    monkeypatch.setattr(main, "find_creator_by_handle", lambda _handle: creator)
    queue = MagicMock(return_value=True)
    monkeypatch.setattr(main, "queue_creator_sync", queue)
    result, pending, error = main._lookup_monetization("@StoredCreator")

    assert result is None
    assert pending is True
    assert error == ""
    queue.assert_called_once_with("creator-1", source="monetization_checker")


def test_cached_worker_result_returns_immediately_without_recomputing(monkeypatch):
    now = datetime.now(timezone.utc)
    creator = {
        "id": "creator-1",
        "channel_id": "UCaaaaaaaaaaaaaaaaaaaaaa",
        "channel_name": "Stored Creator",
        "current_subscribers": 1200,
        "current_view_count": 500000,
        "current_video_count": 40,
        "sync_status": "synced",
        "last_synced_at": now.isoformat(),
        "recent_uploads_90d_checked_at": now.isoformat(),
        "recent_uploads_90d_count": 3,
    }
    creator["monetization_checker_cache"] = build_monetization_checker_cache(creator)
    monkeypatch.setattr(main, "find_creator_by_handle", lambda _handle: creator)
    cache_loader = MagicMock(wraps=build_creator_signals_from_cache)
    monkeypatch.setattr(main, "build_creator_signals_from_cache", cache_loader)
    result, pending, error = main._lookup_monetization("@StoredCreator")

    assert result.title == "Stored Creator"
    assert result.is_cached is True
    assert result.cache_stale is False
    assert pending is False
    assert error == ""
    cache_loader.assert_called_once_with(creator)

    response = TestClient(main.app).get(
        "/tools/youtube-monetization-checker?channel=%40StoredCreator"
    )
    assert response.status_code == 200
    assert "Cached public signals · as of " in response.text
    assert now.date().isoformat() in response.text


def test_stale_worker_cache_is_returned_without_queueing_refresh(monkeypatch):
    now = datetime.now(timezone.utc)
    creator = {
        "id": "creator-1",
        "channel_id": "UCaaaaaaaaaaaaaaaaaaaaaa",
        "channel_name": "Stored Creator",
        "current_subscribers": 1200,
        "current_view_count": 500000,
        "current_video_count": 40,
        "sync_status": "synced",
        "last_synced_at": now.isoformat(),
        "recent_uploads_90d_checked_at": now.isoformat(),
        "recent_uploads_90d_count": 3,
    }
    cache = build_monetization_checker_cache(creator)
    assert cache is not None
    stale_date = (now - timedelta(days=32)).isoformat()
    cache["as_of"] = stale_date
    cache["signals"]["fetched_at"] = stale_date
    creator["monetization_checker_cache"] = cache
    monkeypatch.setattr(main, "find_creator_by_handle", lambda _handle: creator)
    result, pending, error = main._lookup_monetization("@StoredCreator")

    assert result.title == "Stored Creator"
    assert result.is_cached is True
    assert result.cache_stale is True
    assert pending is False
    assert error == ""
    assert result.cache_stale is True


def test_monetization_post_redirects_to_get():
    client = TestClient(main.app)
    response = client.post(
        "/tools/youtube-monetization-checker",
        data={"channel": "@MKBHD"},
        follow_redirects=False,
    )
    assert response.status_code in {303, 307}
    assert "channel=" in response.headers["location"]


def test_channel_result_reports_signals_not_eligibility_or_revenue(monkeypatch):
    result = _result(subscribers=1200)
    monkeypatch.setattr(main, "_lookup_monetization", MagicMock(return_value=(result, False, "")))
    client = TestClient(main.app)

    response = client.get("/tools/youtube-monetization-checker?channel=%40MKBHD")

    assert response.status_code == 200
    assert "Public signals" in response.text
    assert "not a YPP eligibility decision" in response.text
    assert "Estimated monthly ad revenue" not in response.text


def test_status_endpoint_returns_pending_fragment_and_estimate(monkeypatch):
    monkeypatch.setattr(
        main,
        "_lookup_monetization_status",
        lambda _channel: {"status": "processing", "created_at": None, "started": False},
    )
    response = TestClient(main.app).get(
        "/tools/youtube-monetization-checker/status?channel=%40MKBHD"
    )
    assert response.status_code == 200
    assert "Request queued" in response.text
    assert "2–5 minutes" in response.text
    assert 'hx-trigger="every 4s"' in response.text
    assert response.headers["cache-control"] == "no-store"


def test_studio_metrics_post_renders_without_putting_values_in_url(monkeypatch):
    monkeypatch.setattr(
        main,
        "_lookup_monetization",
        lambda _channel: (_result(subscribers=1200), False, ""),
    )
    response = TestClient(main.app).post(
        "/tools/youtube-monetization-checker",
        data={
            "channel": "@MKBHD",
            "watch_hours": "4000",
            "shorts_views": "10000001",
        },
    )
    assert response.status_code == 200
    assert 'value="10000001"' in response.text
    assert "Entered numeric thresholds met" in response.text
    assert response.url.query == b""
    assert response.headers["cache-control"] == "no-store"


def test_get_query_studio_metrics_are_ignored_and_channel_result_is_cacheable(monkeypatch):
    monkeypatch.setattr(
        main,
        "_lookup_monetization",
        lambda _channel: (_result(subscribers=1200), False, ""),
    )
    response = TestClient(main.app).get(
        "/tools/youtube-monetization-checker?channel=%40MKBHD&watch_hours=4000&shorts_views=10000000"
    )
    assert response.status_code == 200
    assert "Entered numeric thresholds met" not in response.text
    assert "Add the missing Studio metric" in response.text
    assert response.headers["cache-control"] == "public, s-maxage=60, stale-while-revalidate=30"


def test_studio_post_without_cache_preserves_metrics_during_poll(monkeypatch):
    monkeypatch.setattr(
        main,
        "_lookup_monetization",
        lambda _channel: (None, True, ""),
    )
    client = TestClient(main.app)
    response = client.post(
        "/tools/youtube-monetization-checker",
        data={
            "channel": "@MKBHD",
            "watch_hours": "4000",
            "shorts_views": "10000001",
        },
    )
    assert response.status_code == 200
    assert 'name="shorts_views" value="10000001"' in response.text
    assert 'hx-post="/tools/youtube-monetization-checker/status"' in response.text
    assert response.url.query == b""
    assert response.headers["cache-control"] == "no-store"

    monkeypatch.setattr(
        main,
        "_lookup_monetization_status",
        lambda _channel: {"status": "ready", "signals": _result(subscribers=1200)},
    )
    ready = client.post(
        "/tools/youtube-monetization-checker/status",
        data={"channel": "@MKBHD", "watch_hours": "4000", "shorts_views": "10000001"},
    )
    assert ready.status_code == 200
    assert "Entered numeric thresholds met" in ready.text
    assert ready.headers["cache-control"] == "no-store"


def test_status_lookup_reports_only_cached_results(monkeypatch):
    creator = {"id": "creator-1", "sync_status": "synced"}
    monkeypatch.setattr(main, "find_creator_by_handle", lambda _handle: creator)
    monkeypatch.setattr(
        main,
        "get_creator_sync_job_status",
        lambda _creator_id: {"status": "pending", "created_at": "2026-12-03T00:00:00Z"},
    )

    state = main._lookup_monetization_status("@MKBHD")

    assert state["status"] == "processing"
    assert state["created_at"] == "2026-12-03T00:00:00Z"


def test_status_lookup_checks_existing_add_workflow(monkeypatch):
    monkeypatch.setattr(main, "find_creator_by_handle", lambda _handle: None)
    monkeypatch.setattr(main, "get_creator_search_suggestions", lambda *_args, **_kwargs: [])
    add_status = MagicMock(return_value={"status": "processing", "creator_id": None})
    monkeypatch.setattr(main, "get_creator_add_request_status", add_status)

    state = main._lookup_monetization_status("https://youtube.com/@MKBHD")

    assert state["status"] == "processing"
    add_status.assert_called_once_with("@MKBHD")


def test_terminal_sync_rereads_creator_cache_before_failure(monkeypatch):
    now = datetime.now(timezone.utc)
    stale = {"id": "creator-1", "sync_status": "syncing"}
    fresh = {
        "id": "creator-1",
        "channel_id": "UCaaaaaaaaaaaaaaaaaaaaaa",
        "channel_name": "Stored Creator",
        "current_subscribers": 1200,
        "current_view_count": 500000,
        "current_video_count": 40,
        "sync_status": "synced",
        "last_synced_at": now.isoformat(),
        "recent_uploads_90d_checked_at": now.isoformat(),
        "recent_uploads_90d_count": 3,
    }
    fresh["monetization_checker_cache"] = build_monetization_checker_cache(fresh)
    monkeypatch.setattr(main, "find_creator_by_handle", lambda _handle: stale)
    monkeypatch.setattr(
        main, "get_creator_sync_job_status", lambda _creator_id: {"status": "completed"}
    )
    monkeypatch.setattr(main, "find_creator_by_id", lambda _creator_id: fresh)

    state = main._lookup_monetization_status("@MKBHD")

    assert state["status"] == "ready"
    assert state["signals"].title == "Stored Creator"
