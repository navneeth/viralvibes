"""Tests for the public YouTube monetization checker."""

from unittest.mock import MagicMock

import pytest
from starlette.testclient import TestClient

import main
from services.monetization_checker import (
    MonetizationLookupError,
    MonetizationResult,
    evaluate_monetization,
    parse_channel_input,
)


def _result(*, subscribers: int, status: str = "sub_threshold", status_label: str = "Sub-Threshold"):
    return MonetizationResult(
        channel_id="UCaaaaaaaaaaaaaaaaaaaaaa",
        title="Test Channel",
        thumbnail_url="https://example.com/thumb.jpg",
        subscribers=subscribers,
        video_count=4,
        lifetime_view_count=100000,
        country="US",
        published_at="2020-01-01T00:00:00Z",
        recent_upload_count=4,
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


def test_parse_channel_input_rejects_video_url():
    with pytest.raises(MonetizationLookupError):
        parse_channel_input("https://youtu.be/dQw4w9WgXcQ")


def test_monetization_threshold_evaluator():
    sub_status, sub_label, lower, full = evaluate_monetization(499, 4, 500)
    assert sub_status == "sub_threshold"
    assert sub_label == "Sub-Threshold"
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


def test_monetization_page_loads_anonymously(monkeypatch):
    result = _result(subscribers=499)
    monkeypatch.setattr(main, "check_monetization", MagicMock(return_value=result))
    client = TestClient(main.app)

    response = client.get("/tools/youtube-monetization-checker?channel=%40MKBHD")

    assert response.status_code == 200
    assert "YouTube Monetization Checker" in response.text
    assert "Sub-Threshold" in response.text
    assert "YouTube's public API" in response.text
    assert "public, s-maxage=86400, stale-while-revalidate=43200" in response.headers["cache-control"]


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
    result = _result(subscribers=1200, status="likely_full", status_label="Likely Full Monetization Ready")
    monkeypatch.setattr(main, "check_monetization", MagicMock(return_value=result))
    client = TestClient(main.app)

    response = client.get("/tools/youtube-monetization-checker?channel=%40MKBHD")

    assert response.status_code == 200
    assert "Likely Full Monetization Ready" in response.text
    assert "$10.00" in response.text
