"""Provenance labels on blueprint diagnostic strip and compare page."""

from __future__ import annotations

import pytest
from html.parser import HTMLParser
from fasthtml.common import to_xml

from utils.blueprint import CreatorSignals
from utils.metric_provenance import CREATOR_LABEL_PROVENANCE, provenance_badge_for_label
from views.blueprint import render_diagnostic_strip
from views.compare import render_compare_page


def _signals(**overrides) -> CreatorSignals:
    defaults = dict(
        creator_id="id",
        channel_name="Ch",
        primary_category="Gaming",
        country_code="US",
        subscribers=100_000,
        video_count=50,
        total_views=5_000_000,
        views_change_30d=50_000,
        subs_change_30d=500,
        viral_coeff=0.5,
        views_per_video=100_000.0,
        sub_growth_pct=0.5,
        category_peer_vpv=80_000.0,
        category_peer_vc=1.0,
        monthly_uploads=2.0,
    )
    defaults.update(overrides)
    return CreatorSignals(**defaults)


def _creator(**overrides) -> dict:
    base = {
        "id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
        "channel_id": "UCxxxxxxxx",
        "channel_name": "Creator One",
        "channel_url": "https://www.youtube.com/channel/UCxxxxxxxx",
        "channel_thumbnail_url": "",
        "current_subscribers": 100_000,
        "current_view_count": 5_000_000,
        "current_video_count": 50,
        "subscribers_change_30d": 500,
        "views_change_30d": 50_000,
        "engagement_score": 6.5,
        "monthly_uploads": 2.0,
        "channel_age_days": 800,
        "country_code": "US",
        "default_language": "en",
        "primary_category": "Gaming",
        "hidden_subscriber_count": False,
    }
    base.update(overrides)
    return base


@pytest.mark.parametrize(
    "label,expected_kind",
    [
        ("Subscribers", "yt"),
        ("Total Views", "yt"),
        ("Videos Published", "yt"),
        ("Net change (30d)", "fx"),
        ("Growth rate (30d)", "fx"),
        ("Avg views / video", "fx"),
        ("Views / Subscriber", "fx"),
        ("Engagement", "est"),
        ("Category p75 VPV", "est"),
        ("Reach multiplier (30d)", "fx"),
        ("Sub growth (30d)", "fx"),
    ],
)
def test_creator_label_provenance_mapping(label: str, expected_kind: str):
    assert CREATOR_LABEL_PROVENANCE[label] == expected_kind
    badge = provenance_badge_for_label(label)
    assert badge is not None
    assert f">{expected_kind}<" in str(badge) or (expected_kind == "est" and ">est.<" in str(badge))


def test_blueprint_diagnostic_strip_uses_fx_and_est_badges():
    html = to_xml(render_diagnostic_strip(_signals()))
    assert ">fx<" in html
    assert ">est.<" in html
    assert ">yt<" not in html


def test_compare_page_carries_yt_fx_and_est_badges():
    a = _creator(id="aaaaaaaa-bbbb-cccc-dddd-111111111111", channel_name="Alpha")
    b = _creator(
        id="aaaaaaaa-bbbb-cccc-dddd-222222222222",
        channel_name="Beta",
        current_subscribers=50_000,
    )
    html = to_xml(render_compare_page(a, b))
    assert ">yt<" in html
    assert ">fx<" in html
    assert ">est.<" in html
    assert "YouTube API" in html


def _text_for_class(markup: str, target_class: str) -> str:
    class ElementTextParser(HTMLParser):
        _void_elements = {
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
        }

        def __init__(self):
            super().__init__()
            self.stack = []
            self.target_depth = None
            self.text = []

        def handle_starttag(self, tag, attrs):
            classes = dict(attrs).get("class", "").split()
            if self.target_depth is None and target_class in classes:
                self.target_depth = len(self.stack)
            if tag not in self._void_elements:
                self.stack.append(tag)

        def handle_endtag(self, tag):
            if tag in self.stack:
                while self.stack:
                    if self.stack.pop() == tag:
                        break
            if self.target_depth == len(self.stack):
                self.target_depth = None

        def handle_data(self, data):
            if self.target_depth is not None:
                self.text.append(data)

    parser = ElementTextParser()
    parser.feed(markup)
    return " ".join(parser.text)


def test_revenue_card_and_profile_use_same_ad_only_estimate():
    from utils.revenue_model import estimate_creator_ad_revenue
    from views.creators import (
        _format_ad_revenue_range,
        _render_creator_card,
        creator_profile_page_title,
        render_creator_profile_page,
    )

    creator = _creator(growth_window_days=30)
    estimate = estimate_creator_ad_revenue(creator)
    expected = _format_ad_revenue_range(estimate)
    card = to_xml(_render_creator_card(creator))
    profile = to_xml(render_creator_profile_page(creator))
    revenue_tile = _text_for_class(card, "bg-green-50")
    revenue_panel = _text_for_class(profile, "dark:bg-emerald-950/30")

    assert expected in revenue_tile
    assert f"Confidence: {estimate.confidence.replace('_', ' ').capitalize()}" in revenue_tile
    assert f"Model: {estimate.model_version}" in revenue_tile
    assert expected in revenue_panel
    assert f"Confidence: {estimate.confidence.replace('_', ' ')}." in revenue_panel
    assert f"Model: {estimate.model_version}." in revenue_panel
    assert 'href="/methodology"' in card
    assert 'href="/methodology"' in profile
    assert "EST. AD REVENUE" in card
    assert "Est. Monthly Ad Revenue Range" in profile
    assert "Brand deals (est.)" not in profile
    assert "AdSense — long-form" not in profile
    assert "not a confidence interval" in profile
    assert "$" not in creator_profile_page_title(creator)


def test_unavailable_profile_revenue_has_no_month_unit():
    from views.creators import render_creator_profile_page

    creator = _creator(growth_window_days=30)
    creator.update(
        current_subscribers=0,
        current_view_count=None,
        current_video_count=None,
        channel_age_days=0,
    )

    profile = to_xml(render_creator_profile_page(creator))

    assert "Unavailable" in profile
    assert "Unavailable/mo" not in profile


def test_missing_channel_is_labeled_as_historical_on_profile_and_card():
    from views.creators import _render_creator_card, render_creator_profile_page

    creator = _creator(
        availability_status="unavailable", availability_checked_at="2026-01-01T00:00:00+00:00"
    )
    profile = to_xml(render_creator_profile_page(creator))
    card = to_xml(_render_creator_card(creator))

    assert "Channel unavailable on YouTube" in profile
    assert "historical snapshot" in profile
    assert "Last checked" in profile
    assert "Channel unavailable on YouTube" in card
    assert "historical snapshot" in card
    assert "Channel unavailable on YouTube" not in to_xml(render_creator_profile_page(_creator()))


def test_missing_embedding_peer_is_labeled_on_profile_rail():
    from views.creators import render_creator_profile_page

    peer = _creator(id="bbbbbbbb-cccc-dddd-eeee-ffffffffffff", availability_status="unavailable")
    profile = to_xml(render_creator_profile_page(_creator(), embedding_peers=[peer]))

    assert "Unavailable on YouTube; historical data" in profile
