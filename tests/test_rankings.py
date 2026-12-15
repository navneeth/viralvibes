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
    creators_view_stub.get_topic_category_emoji = lambda _: "icon"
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


def test_rising_stars_displays_uncapped_rate_and_absolute_gain(monkeypatch):
    creators_view_stub = ModuleType("views.creators")
    creators_view_stub.get_topic_category_emoji = lambda _: "icon"
    monkeypatch.setitem(sys.modules, "views.creators", creators_view_stub)

    view_path = Path(__file__).parents[1] / "views" / "lists.py"
    spec = importlib.util.spec_from_file_location("_lists_view_for_rising_test", view_path)
    assert spec is not None and spec.loader is not None
    lists_view = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(lists_view)
    lists_view.UkIcon = lambda *_args, **_kwargs: lists_view.Span()

    rising_tab = to_xml(lists_view._tab_li("rising", "Rising Stars", "trending-up", True))
    assert 'href="/lists/rising-stars"' in rising_tab
    assert 'data-lists-tab="rising"' in rising_tab

    row_html = to_xml(
        lists_view._creator_row(
            {
                "id": "creator-1",
                "channel_name": "Baseline creator",
                "channel_url": "https://example.com/channel",
                "current_subscribers": 150000,
                "subscribers_change_30d": 100000,
                "baseline_subscribers": 50000,
                "growth_window_days": 30,
                "growth_rate_30d": 200.125,
            },
            rank=1,
            show_growth=True,
        )
    )

    assert "+200.12%" in row_html
    assert "+100.0K over 30d" in row_html
    assert "base 50.0K" in row_html

    description = next(tab[3] for tab in lists_view.LISTS_TABS if tab[0] == "rising")
    assert "50,000" in description
    assert "baseline at least 30 days old" in description
    assert "absolute subscriber gain" in description

    degraded_html = to_xml(lists_view._render_rising_content([], description, degraded=True))
    assert "couldn't load Rising Stars" in degraded_html
    assert 'href="/lists/rising-stars"' in degraded_html
