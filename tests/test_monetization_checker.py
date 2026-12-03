"""Tests for the public YouTube monetization checker."""

from unittest.mock import MagicMock
from datetime import datetime, timedelta, timezone
import pytest
from starlette.testclient import TestClient

import main
from services.monetization_checker import (
    MonetizationLookupError,
    MonetizationResult,
    check_monetization_from_creator,
    evaluate_monetization,
    parse_channel_input,
)


def _result(
    *,
    subscribers: int,
    status: str = "sub_threshold",
    status_label: str = "Below 500-Subscriber Threshold",
):
    return MonetizationResult(
        channel_id="UCaaaaaaaaaaaaaaaaaaaaaa",
        title="Test Channel",
        thumbnail_url="https://example.com/thumb.jpg",
        subscribers=subscribers,
        video_count=4,
        lifetime_view_count=100000,
        country="US",
        published_at="2020-01-01T00:00:00Z",
        recent_upload_count=3,
        estimated_watch_hours=500 if subscribers < 500 else 5000,
        estimated_shorts_views=None,
        status=status,
        status_label=status_label,
        lower_tier_ready=status in {"lower_tier_ready", "likely_full"},
        full_tier_ready=status == "likely_full",
        earnings_low=10.0,
        earnings_mid=30.0,
        earnings_high=90.0,
        model_version="test",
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


def test_monetization_threshold_evaluator():
    sub_status, sub_label, lower, full = evaluate_monetization(499, 4, 500)
    assert sub_status == "sub_threshold"
    assert sub_label == "Below 500-Subscriber Threshold"
    assert lower is False
    assert full is False

    lower_status, _, lower, full = evaluate_monetization(500, 3, 3000)
    assert lower_status == "lower_tier_ready"
    assert lower is True
    assert full is False

    full_status, _, lower, full = evaluate_monetization(1000, 10, 4000)
    assert full_status == "likely_full"
    assert lower is True
    assert full is True

    unknown_status, unknown_label, lower, full = evaluate_monetization(None, 4, 5000)
    assert unknown_status == "incomplete"
    assert unknown_label == "Subscriber Count Unavailable"
    assert lower is False
    assert full is False


def test_monetization_page_loads_anonymously(monkeypatch):
    result = _result(subscribers=499)
    monkeypatch.setattr(main, "_lookup_monetization", MagicMock(return_value=(result, False, "")))
    client = TestClient(main.app)

    response = client.get("/tools/youtube-monetization-checker?channel=%40MKBHD")

    assert response.status_code == 200
    assert "YouTube Monetization Checker" in response.text
    assert "Below 500-Subscriber Threshold" in response.text
    assert "YouTube's public API" in response.text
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

    result = check_monetization_from_creator("@StoredCreator", creator)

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
    assert check_monetization_from_creator("@StoredCreator", creator) is None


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


def test_monetized_channel_verdict(monkeypatch):
    result = _result(
        subscribers=1200,
        status="likely_full",
        status_label="Public Signals Reach Full-Tier Targets",
    )
    monkeypatch.setattr(main, "_lookup_monetization", MagicMock(return_value=(result, False, "")))
    client = TestClient(main.app)

    response = client.get("/tools/youtube-monetization-checker?channel=%40MKBHD")

    assert response.status_code == 200
    assert "Public Signals Reach Full-Tier Targets" in response.text
    assert "$10.00" in response.text
