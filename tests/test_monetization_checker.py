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
    build_creator_signals_from_creator,
    compare_ypp_targets,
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


def test_parse_channel_input_does_not_extract_bare_id_from_text():
    with pytest.raises(MonetizationLookupError):
        parse_channel_input("Compare UCaaaaaaaaaaaaaaaaaaaaaa now")


def test_parse_channel_input_rejects_video_url():
    with pytest.raises(MonetizationLookupError):
        parse_channel_input("https://youtu.be/dQw4w9WgXcQ")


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
    assert "public, s-maxage=60, stale-while-revalidate=30" in response.headers["cache-control"]


def test_fresh_worker_signals_build_result_from_database():
    now = datetime.now(timezone.utc)
    creator = {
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


def test_stale_worker_signal_returns_no_result():
    creator = {
        "channel_id": "UCaaaaaaaaaaaaaaaaaaaaaa",
        "sync_status": "synced",
        "last_synced_at": "2020-01-01T00:00:00+00:00",
        "recent_uploads_90d_checked_at": "2020-01-01T00:00:00+00:00",
        "recent_uploads_90d_count": 0,
    }
    assert build_creator_signals_from_creator("@StoredCreator", creator) is None


def test_route_uses_fresh_database_creator_without_api(monkeypatch):
    now = datetime.now(timezone.utc)
    creator = {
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
    monkeypatch.setattr(main, "queue_creator_sync", MagicMock())

    result, pending, error = main._lookup_monetization("@StoredCreator")

    assert result.title == "Stored Creator"
    assert pending is False
    assert error == ""


def test_route_queues_unknown_channel_for_worker(monkeypatch):
    monkeypatch.setattr(main, "find_creator_by_handle", lambda _handle: None)
    queue = MagicMock(return_value=(True, "queued", None))
    monkeypatch.setattr(main, "queue_creator_add_request", queue)

    result, pending, error = main._lookup_monetization("@NewChannel")

    assert result is None
    assert pending is True
    assert error == ""
    queue.assert_called_once_with("@NewChannel", None, source="monetization_checker")


def test_stale_known_creator_queues_deduplicated_sync(monkeypatch):
    creator = {"id": "creator-1", "sync_status": "synced"}
    monkeypatch.setattr(main, "find_creator_by_handle", lambda _handle: creator)
    queue = MagicMock(return_value=True)
    monkeypatch.setattr(main, "queue_creator_sync", queue)

    result, pending, error = main._lookup_monetization("@StoredCreator")

    assert result is None
    assert pending is True
    assert error == ""
    queue.assert_called_once_with("creator-1", source="monetization_checker")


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


def test_status_endpoint_returns_read_only_poll_fragment(monkeypatch):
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
    assert "A reliable typical completion time is not available" in response.text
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
            "shorts_views": "10000000",
        },
    )
    assert response.status_code == 200
    assert "10,000,000" in response.text
    assert response.url.query == b""
    assert response.headers["cache-control"] == "no-store"


def test_status_lookup_does_not_enqueue_work(monkeypatch):
    creator = {"id": "creator-1", "sync_status": "synced"}
    monkeypatch.setattr(main, "find_creator_by_handle", lambda _handle: creator)
    monkeypatch.setattr(
        main,
        "build_creator_signals_from_creator",
        lambda *_args: None,
    )
    monkeypatch.setattr(
        main,
        "get_creator_sync_job_status",
        lambda _creator_id: {"status": "pending", "created_at": "2026-12-03T00:00:00Z"},
    )
    queue = MagicMock()
    monkeypatch.setattr(main, "queue_creator_sync", queue)

    state = main._lookup_monetization_status("@MKBHD")

    assert state["status"] == "processing"
    assert state["created_at"] == "2026-12-03T00:00:00Z"
    queue.assert_not_called()
