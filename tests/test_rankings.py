import importlib.util
import sys
from pathlib import Path
from types import ModuleType

from fasthtml.common import to_xml

from services.rankings import (
    country_slug,
    ranking_category_slug,
    ranking_path,
    ranking_category_search_terms,
    resolve_country_slug,
    resolve_ranking_category_slug,
)


def test_resolve_country_slug_handles_search_friendly_names():
    assert resolve_country_slug("united-states") == "US"
    assert resolve_country_slug("uk") == "GB"
    assert resolve_country_slug("south-korea") == "KR"


def test_ranking_path_uses_canonical_slugs():
    assert ranking_path("Video game culture", "US") == "/rankings/gaming/united-states"
    assert country_slug("GB") == "united-kingdom"


def test_ranking_category_aliases_use_search_friendly_terms():
    assert resolve_ranking_category_slug("gaming") == "Video game culture"
    assert resolve_ranking_category_slug("fitness") == "Physical fitness"
    assert ranking_category_slug("Lifestyle (sociology)") == "lifestyle"


def test_category_explorer_row_search_attribute_includes_approved_aliases(monkeypatch):
    creators_view_stub = ModuleType("views.creators")
    creators_view_stub.get_topic_category_emoji = lambda _: "🎮"
    monkeypatch.setitem(sys.modules, "views.creators", creators_view_stub)

    view_path = Path(__file__).parents[1] / "views" / "lists.py"
    spec = importlib.util.spec_from_file_location("_lists_view_for_alias_test", view_path)
    assert spec is not None and spec.loader is not None
    lists_view = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(lists_view)
    lists_view.UkIcon = lambda *_args, **_kwargs: lists_view.Span()
    lists_view.Card = lambda content, **_kwargs: lists_view.Div(content)

    html = to_xml(lists_view.render_categories_explorer_page([("Video game culture", 12)]))

    assert 'data-name="video game culture gaming games video-games video games"' in html
    assert 'href="/lists/category/video-game-culture"' in html
    assert ">Video game culture<" in html


def test_category_explorer_search_terms_include_approved_aliases():
    assert ranking_category_search_terms("Video game culture") == (
        "video game culture",
        "gaming",
        "games",
        "video-games",
        "video games",
    )


def _load_lists_view(monkeypatch):
    creators_view_stub = ModuleType("views.creators")
    creators_view_stub.get_topic_category_emoji = lambda _: "icon"
    monkeypatch.setitem(sys.modules, "views.creators", creators_view_stub)

    view_path = Path(__file__).parents[1] / "views" / "lists.py"
    spec = importlib.util.spec_from_file_location("_lists_view_for_rising_test", view_path)
    assert spec is not None and spec.loader is not None
    lists_view = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(lists_view)
    lists_view.UkIcon = lambda *_args, **_kwargs: lists_view.Span()
    lists_view.DivFullySpaced = lambda *items, **kwargs: lists_view.Div(*items, **kwargs)
    return lists_view


def test_rising_stars_shows_database_rate_and_completed_measurement(monkeypatch):
    lists_view = _load_lists_view(monkeypatch)
    markup = to_xml(
        lists_view.render_rising_stars_page(
            [
                {
                    "id": "creator-1",
                    "channel_name": "Baseline creator",
                    "channel_url": "https://example.com/channel",
                    "current_subscribers": 150000,
                    "subscribers_change_30d": 100000,
                    "baseline_subscribers": 50000,
                    "growth_window_days": 30,
                    "growth_rate_30d": 200,
                }
            ]
        )
    )

    assert markup.lower().count("<h1") == 1
    assert "+200.0%" in markup
    assert "+100.0K over 30d" in markup
    assert "base 50.0K" in markup
    assert "at least 50,000 subscribers" in markup


def test_rising_stars_shows_unavailable_state_on_database_failure(monkeypatch):
    lists_view = _load_lists_view(monkeypatch)
    markup = to_xml(lists_view.render_rising_stars_page([], degraded=True))

    assert "Rising Stars is temporarily unavailable" in markup
    assert "No creators found" not in markup


def test_global_top_and_rising_stars_show_current_subscriber_totals(monkeypatch):
    lists_view = _load_lists_view(monkeypatch)
    creator = {
        "id": "creator-1",
        "channel_name": "Visible Count Creator",
        "channel_url": "https://example.com/channel",
        "current_subscribers": 50000,
    }
    global_top_markup = to_xml(
        lists_view.render_global_top_page(
            [creator],
            selected_size=50,
            page=1,
            page_size=50,
            has_next=False,
        )
    )
    rising_stars_markup = to_xml(lists_view.render_rising_stars_page([creator]))

    assert "50.0K subscribers" in global_top_markup
    assert "50.0K subscribers" in rising_stars_markup


def test_global_top_standalone_pagination_stays_on_canonical_path(monkeypatch):
    lists_view = _load_lists_view(monkeypatch)
    markup = to_xml(
        lists_view.render_global_top_page(
            [
                {
                    "id": "creator-1",
                    "channel_name": "Creator",
                    "channel_url": "https://example.com/channel",
                    "current_subscribers": 1000000,
                }
            ],
            selected_size=100,
            page=1,
            page_size=50,
            has_next=True,
        )
    )

    assert markup.lower().count("<h1") == 1
    assert 'action="/lists/global"' in markup
    assert 'href="/lists/global?size=100' in markup
