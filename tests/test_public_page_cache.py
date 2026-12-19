from base64 import b64encode
import json
from urllib.parse import quote

import pytest
from fasthtml.common import P

import main


@pytest.fixture
def public_page_stubs(monkeypatch):
    monkeypatch.setattr("components.navigation._is_admin", lambda _: False)
    monkeypatch.setattr(
        main, "country_detail_route", lambda *args: (P("Cached page content"), 100, False)
    )
    monkeypatch.setattr(
        main, "category_detail_route", lambda *args: (P("Cached page content"), 100)
    )
    for name in (
        "categories_explorer_route",
        "countries_explorer_route",
        "languages_explorer_route",
        "ranking_detail_route",
        "language_detail_route",
    ):
        monkeypatch.setattr(main, name, lambda *args: P("Cached page content"))


@pytest.mark.parametrize(
    "handler, arguments, canonical",
    [
        ("lists_country_detail", {"country_code": "US"}, "/lists/country/us"),
        ("lists_category_detail", {"category_slug": "music"}, "/lists/category/music"),
        ("lists_language_detail", {"language_code": "en"}, "/lists/language/en"),
        ("lists_categories_explorer", {}, "/lists/categories"),
        ("lists_countries_explorer", {}, "/lists/countries"),
        ("lists_languages_explorer", {}, "/lists/languages"),
        (
            "rankings_category_country",
            {"category_slug": "gaming", "country_slug": "india"},
            "/rankings/gaming/india",
        ),
    ],
)
@pytest.mark.parametrize("authenticated", [False, True])
def test_public_pages_cache_only_anonymous_complete_html(
    public_page_stubs, handler, arguments, canonical, authenticated
):
    from starlette.testclient import TestClient
    from starlette.middleware.sessions import SessionMiddleware

    client = TestClient(main.app)
    if authenticated:
        configuration = next(
            item for item in main.app.user_middleware if item.cls is SessionMiddleware
        )
        middleware = SessionMiddleware(main.app, **configuration.kwargs)
        session = {
            "auth": {"email": "cache-test@example.com"},
            "user_id": "14076ba5-f130-4f86-9b53-ecf3b93ed077",
            "user_name": "Cache Test User",
            "avatar_url": "https://example.com/cache-test-avatar.jpg",
        }
        client.cookies.set(
            middleware.session_cookie,
            middleware.signer.sign(b64encode(json.dumps(session).encode())).decode(),
        )
    request_path = canonical
    response = client.get(request_path, follow_redirects=False)

    assert response.status_code == 200
    assert response.headers["cache-control"] == (
        "private, no-store" if authenticated else main._CC_STD
    )
    assert "cookie" in {value.strip().lower() for value in response.headers["vary"].split(",")}
    html = response.text
    assert html.lower().startswith("<!doctype html>")
    assert "Cached page content" in html
    assert 'name="viewport"' in html
    assert f'rel="canonical" href="https://www.viralvibes.fyi{canonical}"' in html
    assert 'src="/js/index.js"' in html
    assert "htmx.org" in html
    if authenticated:
        assert 'href="/me/dashboards"' in html
        assert "https://example.com/cache-test-avatar.jpg" in html
        assert "s-maxage" not in response.headers["cache-control"]
    else:
        assert 'href="/me/dashboards"' not in html
        assert "/login?return_url=" in html


def test_country_detail_uppercase_path_redirects_to_lowercase(public_page_stubs):
    from starlette.testclient import TestClient

    response = TestClient(main.app).get("/lists/country/US?page=2", follow_redirects=False)

    assert response.status_code == 301
    assert response.headers["location"] == "/lists/country/us?page=2"


def test_country_detail_does_not_cache_degraded_page(monkeypatch):
    from starlette.testclient import TestClient
    from fasthtml.common import P

    monkeypatch.setattr(
        main,
        "country_detail_route",
        lambda *args: (P("Temporary list error"), 0, True),
    )

    response = TestClient(main.app).get("/lists/country/us")

    assert response.status_code == 200
    assert "Temporary list error" in response.text
    assert response.headers["cache-control"] == "no-store"


def test_cache_helper_handles_no_session(public_page_stubs):
    from fasthtml.common import fast_app
    from starlette.testclient import TestClient

    app, route = fast_app()

    @route("/")
    def public_page():
        return main._public_cached_response(None, P("Public"), main._CC_STD)

    response = TestClient(app).get("/")

    assert response.headers["cache-control"] == main._CC_STD
    assert "cookie" in response.headers["vary"].lower()
    assert "htmx.org" in response.text


@pytest.mark.parametrize(
    "path",
    [
        "/alternatives",
        "/vs/social-blade",
        "/vs/modash",
        "/vs/hypeauditor",
        "/vs/channel-crawler",
    ],
)
def test_comparison_pages_are_session_independent_and_cacheable(path):
    from starlette.middleware.sessions import SessionMiddleware
    from starlette.testclient import TestClient

    client = TestClient(main.app)
    anonymous = client.get(path, follow_redirects=False)
    configuration = next(item for item in main.app.user_middleware if item.cls is SessionMiddleware)
    middleware = SessionMiddleware(main.app, **configuration.kwargs)
    session = {"auth": {"email": "cache-test@example.com"}, "user_name": "Private Name"}
    client.cookies.set(
        middleware.session_cookie,
        middleware.signer.sign(b64encode(json.dumps(session).encode())).decode(),
    )
    authenticated = client.get(path, follow_redirects=False)

    assert anonymous.status_code == authenticated.status_code == 200
    assert anonymous.text == authenticated.text
    assert "Private Name" not in authenticated.text
    assert f'/login?return_url={quote(path, safe="")}' in anonymous.text
    assert f'/signup?return_url={quote(path, safe="")}' in anonymous.text
    assert f'rel="canonical" href="https://www.viralvibes.fyi{path}"' in anonymous.text
    if path in {"/vs/modash", "/vs/channel-crawler"}:
        assert "coming soon" not in anonymous.text.lower()
        assert 'name="robots" content="index, follow"' in anonymous.text
        assert 'type="application/ld+json"' in anonymous.text
    else:
        assert "coming soon" in anonymous.text.lower()
    assert 'src="/static/lists_shots_so.png"' in anonymous.text
    assert 'alt="ViralVibes creator lists"' in anonymous.text
    assert "noindex" not in anonymous.headers.get("x-robots-tag", "").lower()
    assert 'name="robots" content="noindex' not in anonymous.text.lower()
    assert anonymous.text.count("<h1") == 1
    assert 'src="/js/index.js"' not in anonymous.text
    assert 'src="/js/reveal.js"' in anonymous.text
    assert anonymous.headers["cache-control"] == main._CC_BLOG
    assert "set-cookie" not in anonymous.headers
    # Authenticated requests may cause SessionMiddleware to refresh the
    # session cookie. Keep that response out of shared caches even though the
    # page body itself is session-independent.
    assert authenticated.headers["cache-control"] == "private, no-store"


@pytest.mark.parametrize(
    "path",
    [
        "/lists/country/us",
        "/lists/category/music",
        "/lists/language/en",
        "/lists/categories",
        "/lists/countries",
        "/lists/languages",
        "/rankings/gaming/india",
        "/lists/country/us?page=2",
    ],
)
def test_anonymous_application_routes_emit_public_cache_headers(public_page_stubs, path):
    from starlette.testclient import TestClient

    response = TestClient(main.app).get(path, follow_redirects=False)

    assert response.status_code == 200
    assert response.headers["cache-control"] == main._CC_STD
    assert "cookie" in response.headers["vary"].lower()
    assert 'href="/me/dashboards"' not in response.text
    assert "/login?return_url=" in response.text
    assert 'name="viewport"' in response.text


def test_authenticated_helper_preserves_head_and_body(public_page_stubs):
    from fasthtml.common import Meta, Titled, fast_app
    from starlette.testclient import TestClient

    app, route = fast_app()

    @route("/private")
    def private_page():
        return main._public_cached_response(
            {"auth": "trusted-session"},
            Titled("Private page", P("Private content"), Meta(name="example", content="preserved")),
            main._CC_STD,
        )

    response = TestClient(app).get("/private")

    assert response.headers["cache-control"] == "private, no-store"
    assert "Private content" in response.text
    assert "<title>Private page</title>" in response.text
    assert 'name="example" content="preserved"' in response.text
    assert "htmx.org" in response.text
