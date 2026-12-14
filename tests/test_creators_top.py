from types import SimpleNamespace


def test_made_for_kids_top_route_queries_ungraded_kids_list(monkeypatch):
    import routes.creators as creator_routes
    import views.creators as creator_views

    query = {}
    rendered = {}

    def fake_get_creators(**kwargs):
        query.update(kwargs)
        return SimpleNamespace(creators=[{"id": "creator-1"}], total_count=76)

    def fake_render_page(**kwargs):
        rendered.update(kwargs)
        return "rendered page"

    monkeypatch.setattr(creator_routes, "get_creators", fake_get_creators)
    monkeypatch.setattr(creator_views, "render_creators_top_page", fake_render_page)

    result = creator_routes.creators_top_route(
        SimpleNamespace(query_params={"page": "2"}),
        category_slug="made-for-kids",
    )

    assert query == {
        "sort": "subscribers",
        "grade_filter": "all",
        "category_filter": "all",
        "made_for_kids_only": True,
        "limit": creator_routes.TOP_PAGE_SIZE,
        "offset": creator_routes.TOP_PAGE_SIZE,
        "return_count": True,
        "count_strategy": "exact",
    }
    assert result.made_for_kids_only is True
    assert result.page == 2
    assert result.total_count == 76
    assert rendered["made_for_kids_only"] is True


def test_degraded_made_for_kids_query_returns_uncached_service_error(monkeypatch):
    import routes.creators as creator_routes
    import views.creators as creator_views

    def unexpected_render(**_kwargs):
        raise AssertionError("must not render degraded data")

    monkeypatch.setattr(
        creator_routes,
        "get_creators",
        lambda **_kwargs: SimpleNamespace(creators=[], total_count=0, degraded=True),
    )
    monkeypatch.setattr(creator_views, "render_creators_top_page", unexpected_render)

    result = creator_routes.creators_top_route(
        SimpleNamespace(query_params={}),
        category_slug="made-for-kids",
    )

    assert result.status_code == 503
    assert result.headers["cache-control"] == "no-store"


def test_json_ld_escapes_script_openers_in_data():
    from fasthtml.common import to_xml

    from components.seo import JsonLd

    markup = to_xml(JsonLd({"name": "</script><img src=x>"}))

    assert "</script><img" not in markup
    assert "\\u003c/script>\\u003cimg" in markup


def test_made_for_kids_top_page_has_distinct_seo_copy():
    from views.creators import _top_intro_copy, creators_top_page_title

    title = creators_top_page_title(None, made_for_kids_only=True)
    h1, lede, description = _top_intro_copy(None, 0, made_for_kids_only=True)

    assert "Made for Kids" in title
    assert "Made for Kids" in h1
    assert "0" in lede
    assert "0" in description
