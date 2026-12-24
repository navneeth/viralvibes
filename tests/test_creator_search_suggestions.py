from html.parser import HTMLParser
from pathlib import Path
from types import SimpleNamespace

import pytest
from starlette.testclient import TestClient


def test_suggestion_helper_calls_bounded_rpc_and_returns_compact_creator_rows(monkeypatch):
    import db

    rpc_calls = []

    class RpcCall:
        def execute(self):
            return SimpleNamespace(
                data=[
                    {
                        "creator": {
                            "id": "creator-1",
                            "channel_name": "MrBeast",
                            "custom_url": "@mrbeast",
                            "current_subscribers": 529000000,
                        },
                        "match_type": "exact_handle",
                    },
                    {"creator": None, "match_type": "invalid"},
                ]
            )

    class Client:
        def rpc(self, name, params):
            rpc_calls.append((name, params))
            return RpcCall()

    monkeypatch.setattr(db, "supabase_client", Client())
    monkeypatch.setattr(
        db, "_db_execute_readonly_without_read_timeout", lambda operation: operation()
    )

    suggestions = db.get_creator_search_suggestions("  MrBeast  ", limit=50)

    assert rpc_calls == [("suggest_creators", {"p_search": "MrBeast", "p_limit": 8})]
    assert suggestions == [
        {
            "id": "creator-1",
            "channel_name": "MrBeast",
            "custom_url": "@mrbeast",
            "current_subscribers": 529000000,
            "match_type": "exact_handle",
        }
    ]


def test_suggestion_helper_skips_blank_and_zero_limit_requests(monkeypatch):
    import db

    rpc_calls = []

    class Client:
        def rpc(self, name, params):
            rpc_calls.append((name, params))
            raise RuntimeError("unexpected RPC call")

    monkeypatch.setattr(db, "supabase_client", Client())

    assert db.get_creator_search_suggestions("   ") == []
    assert db.get_creator_search_suggestions("creator", limit=0) == []
    assert rpc_calls == []


def test_search_suggestion_endpoint_returns_canonical_profile_links(monkeypatch):
    import routes.creators as creator_routes
    import main

    suggestion_calls = []

    def fake_suggestions(search, limit):
        suggestion_calls.append((search, limit))
        return [
            {
                "id": "creator-1",
                "channel_name": "MrBeast",
                "custom_url": "@mrbeast",
                "channel_thumbnail_url": None,
                "current_subscribers": 529000000,
                "match_type": "exact_handle",
            }
        ]

    monkeypatch.setattr(creator_routes, "get_creator_search_suggestions", fake_suggestions)

    response = TestClient(main.app).get(
        "/creators/search-suggest?search=MrBeast",
        headers={"HX-Request": "true"},
    )

    assert response.status_code == 200
    assert 'id="creator-search-suggestions"' in response.text
    assert 'role="listbox"' in response.text
    assert 'aria-label="Creator search suggestions"' in response.text
    assert "creator-search-option" in response.text
    assert 'href="/creators/@mrbeast"' in response.text
    assert "MrBeast" in response.text
    assert "529.0M subscribers" in response.text
    assert suggestion_calls == [("MrBeast", 8)]


def test_search_form_input_triggers_bounded_suggestions():
    from html.parser import HTMLParser

    from fasthtml.common import to_xml
    from views.creators import _render_filter_bar

    class SearchMarkupParser(HTMLParser):
        def __init__(self):
            super().__init__()
            self.input_attributes = None
            self.has_suggestion_target = False

        def handle_starttag(self, tag, attrs):
            values = dict(attrs)
            if tag == "input" and values.get("id") == "creator-search-input":
                self.input_attributes = values
            if values.get("id") == "creator-search-suggestions":
                self.has_suggestion_target = True

    html = to_xml(
        _render_filter_bar(
            search="",
            sort="subscribers",
            grade_filter="all",
            grade_counts={},
        )
    )
    parser = SearchMarkupParser()
    parser.feed(html)

    assert parser.input_attributes is not None
    assert parser.input_attributes.get("name") == "search"
    assert parser.input_attributes.get("hx-get") == (
        "/creators/search-suggest?target=creator-search-suggestions"
    )
    assert parser.input_attributes.get("hx-target") == "#creator-search-suggestions"
    assert parser.input_attributes.get("hx-trigger") == "input changed delay:300ms"
    assert parser.input_attributes.get("hx-swap") == "outerHTML"
    assert parser.input_attributes.get("hx-sync") == "this:replace"
    assert parser.input_attributes.get("role") == "combobox"
    assert parser.input_attributes.get("aria-autocomplete") == "list"
    assert parser.input_attributes.get("aria-controls") == "creator-search-suggestions"
    assert parser.has_suggestion_target
    assert 'id="creator-search-suggestions"' in html
    assert 'role="listbox"' in html


def test_search_suggestion_endpoint_echoes_registered_target_only(monkeypatch):
    import routes.creators as creator_routes
    import main

    monkeypatch.setattr(creator_routes, "get_creator_search_suggestions", lambda search, limit: [])

    response = TestClient(main.app).get(
        "/creators/search-suggest?search=MrBeast&target=global-creator-search-suggestions",
        headers={"HX-Request": "true"},
    )

    assert response.status_code == 200
    assert 'id="global-creator-search-suggestions"' in response.text

    response = TestClient(main.app).get(
        "/creators/search-suggest?search=MrBeast&target=%3Cscript%3E",
        headers={"HX-Request": "true"},
    )
    assert 'id="creator-search-suggestions"' in response.text


def test_monetization_suggestion_target_uses_channel_query_and_checker_link(monkeypatch):
    import routes.creators as creator_routes
    import main

    suggestion_calls = []

    def fake_suggestions(search, limit):
        suggestion_calls.append((search, limit))
        return [
            {
                "id": "creator-1",
                "channel_id": "UCaaaaaaaaaaaaaaaaaaaaaa",
                "channel_name": "MKBHD",
                "custom_url": "@mkbhd",
                "current_subscribers": 20000000,
            }
        ]

    monkeypatch.setattr(creator_routes, "get_creator_search_suggestions", fake_suggestions)

    response = TestClient(main.app).get(
        "/creators/search-suggest?channel=Marques&target=monetization-creator-search-suggestions",
        headers={"HX-Request": "true"},
    )

    assert response.status_code == 200
    assert 'id="monetization-creator-search-suggestions"' in response.text
    assert (
        'href="/tools/youtube-monetization-checker?channel=UCaaaaaaaaaaaaaaaaaaaaaa"'
        in response.text
    )
    assert suggestion_calls == [("Marques", 8)]


def test_monetization_suggestion_omits_rows_without_channel_identifiers():
    from fasthtml.common import to_xml

    from components.creator_search import MONETIZATION_CREATOR_SEARCH_TARGET
    from views.creators import render_creator_search_suggestions

    html = to_xml(
        render_creator_search_suggestions(
            [{"id": "creator-1", "channel_name": "Missing identifiers"}],
            target_id=MONETIZATION_CREATOR_SEARCH_TARGET,
        )
    )

    assert f'id="{MONETIZATION_CREATOR_SEARCH_TARGET}"' in html
    assert "hidden" in html
    assert 'role="option"' not in html
    assert "/tools/youtube-monetization-checker" not in html


def test_compare_search_field_carries_creator_a_in_suggestion_request():
    from fasthtml.common import to_xml

    from views.compare import render_compare_pick_page

    html = to_xml(
        render_compare_pick_page(
            {"id": "creator-a", "channel_name": "Creator A"},
            similar_creators=[],
            embedding_peers=[],
        )
    )

    assert 'id="compare-creator-search-input"' in html
    assert (
        'hx-get="/creators/search-suggest?target=compare-creator-search-suggestions&amp;a=creator-a"'
        in html
    )
    assert 'name="a" value="creator-a"' in html


def test_compare_suggestion_links_selected_creator_and_omits_self(monkeypatch):
    import routes.creators as creator_routes
    import main

    creator_a_id = "11111111-1111-4111-8111-111111111111"
    creator_b_id = "22222222-2222-4222-8222-222222222222"
    monkeypatch.setattr(
        creator_routes,
        "get_creator_search_suggestions",
        lambda _search, limit: [
            {"id": creator_a_id, "channel_name": "Creator A"},
            {"id": creator_b_id, "channel_name": "Creator B"},
            {"channel_name": "Missing ID"},
        ],
    )

    response = TestClient(main.app).get(
        "/creators/search-suggest?search=Creator&target=compare-creator-search-suggestions"
        f"&a={creator_a_id}",
        headers={"HX-Request": "true"},
    )

    assert response.status_code == 200
    assert 'id="compare-creator-search-suggestions"' in response.text
    option_links = []

    class OptionLinkParser(HTMLParser):
        def handle_starttag(self, tag, attrs):
            values = dict(attrs)
            if tag == "a" and values.get("role") == "option":
                option_links.append(values.get("href"))

    parser = OptionLinkParser()
    parser.feed(response.text)
    assert option_links == [f"/compare?a={creator_a_id}&b={creator_b_id}"]
    assert "Missing ID" not in response.text


def test_global_search_nav_exposes_dialog_and_shortcut_accessibly():
    from fasthtml.common import to_xml

    from components.navigation import NavComponent

    html = to_xml(NavComponent(None, None, {}))

    assert 'id="global-creator-search-input"' in html
    assert 'id="mobile-creator-search-input"' in html
    assert 'id="global-creator-search-sheet"' in html
    assert 'aria-labelledby="global-creator-search-title"' in html
    assert 'id="global-creator-search-title"' in html
    assert 'aria-keyshortcuts="Control+K Meta+K"' in html
    assert "Ctrl / ⌘ K" in html
    assert html.count('data-creator-search="true"') == 2


def test_creator_search_behavior_is_loaded_as_a_deferred_asset():
    import main

    search_scripts = [
        header
        for header in main.app.hdrs
        if getattr(header, "attrs", {}).get("src") == "/js/creator_search.js?v=1"
    ]

    assert len(search_scripts) == 1
    assert search_scripts[0].attrs.get("defer") is True

    response = TestClient(main.app).get("/js/creator_search.js?v=1")
    assert response.status_code == 200


def test_homepage_loads_htmx_and_creator_search_behavior():
    import main

    response = TestClient(main.app).get("/")

    assert response.status_code == 200

    class ScriptParser(HTMLParser):
        def __init__(self):
            super().__init__()
            self.scripts = []

        def handle_starttag(self, tag, attrs):
            if tag == "script":
                self.scripts.append(dict(attrs))

    parser = ScriptParser()
    parser.feed(response.text)
    htmx_scripts = [
        script
        for script in parser.scripts
        if script.get("src") == "https://cdn.jsdelivr.net/npm/htmx.org@2.0.7/dist/htmx.js"
    ]

    assert len(htmx_scripts) == 1
    assert htmx_scripts[0].get("integrity") == (
        "sha384-yWakaGAFicqusuwOYEmoRjLNOC+6OFsdmwC2lbGQaRELtuVEqNzt11c2J711DeCZ"
    )
    assert htmx_scripts[0].get("crossorigin") == "anonymous"
    assert "defer" in htmx_scripts[0]
    assert "/js/creator_search.js?v=1" in response.text


def test_creator_search_rejects_stale_suggestion_swaps():
    playwright = pytest.importorskip("playwright.sync_api")
    script_path = Path(__file__).resolve().parents[1] / "js" / "creator_search.js"

    with playwright.sync_playwright() as browser_driver:
        browser = browser_driver.chromium.launch()
        try:
            page = browser.new_page()
            page.set_content(
                '<input id="creator-search" data-creator-search="true" '
                'aria-controls="suggestions" aria-expanded="false">'
                '<div id="creator-search-status"></div>'
                '<div id="suggestions" role="listbox" hidden></div>'
            )
            page.add_script_tag(path=str(script_path))

            stale_swap_allowed = page.evaluate(
                """() => {
                    const input = document.getElementById("creator-search");
                    const xhr = {};
                    input.value = "old query";
                    document.body.dispatchEvent(new CustomEvent("htmx:beforeRequest", {
                        detail: { elt: input, xhr },
                    }));
                    input.value = "new query";
                    input.dispatchEvent(new Event("input"));
                    const detail = {
                        target: document.getElementById("suggestions"),
                        xhr,
                        shouldSwap: true,
                    };
                    document.body.dispatchEvent(new CustomEvent("htmx:beforeSwap", { detail }));
                    return detail.shouldSwap;
                }"""
            )

            assert stale_swap_allowed is False
        finally:
            browser.close()


def test_homepage_hero_uses_shared_creator_suggestions():
    from fasthtml.common import to_xml

    from components.cards import HeaderCard

    html = to_xml(HeaderCard())

    assert "YouTube creators</span> <span" in html
    assert "potential. Spot high-engagement" in html
    assert 'id="home-creator-search"' in html
    assert 'aria-controls="home-creator-search-suggestions"' in html
    assert 'hx-get="/creators/search-suggest?target=home-creator-search-suggestions"' in html


def test_homepage_alert_dismiss_button_stays_in_banner_flow():
    from fasthtml.common import to_xml

    from components.navigation import TopAlertBar

    html = to_xml(TopAlertBar())

    assert 'id="vv-alert-bar"' in html
    assert 'aria-label="Dismiss"' in html
    assert "absolute" not in html
