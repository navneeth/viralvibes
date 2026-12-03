"""Unit tests for services.sitemap.build_sitemap_xml.

These tests exercise the XML-building logic in isolation — no Supabase
connection required. The A+ lookalike path was previously untested in CI
because generate_sitemap.py falls back to empty lists when DB creds are absent.
"""

import xml.etree.ElementTree as ET
from datetime import date
from types import SimpleNamespace

import pytest

from services.rankings import iter_ranking_sitemap_paths
from services.sitemap import STATIC_ROUTES, build_sitemap_xml, fetch_synced_creators

_NS = "http://www.sitemaps.org/schemas/sitemap/0.9"


@pytest.fixture(autouse=True)
def isolate_sitemap_sources(monkeypatch):
    monkeypatch.setattr("services.sitemap.get_posts", lambda **kwargs: [])
    monkeypatch.setattr("services.sitemap.get_top_countries_with_counts", lambda **kwargs: [])


def _parse_locs(xml: str) -> list[str]:
    root = ET.fromstring(xml)
    return [el.text for el in root.findall(f".//{{{_NS}}}url/{{{_NS}}}loc")]


class TestBuildSitemapXml:
    @pytest.mark.parametrize(
        "slug,encoded_slug",
        [
            ("ordinary-post", "ordinary-post"),
            ("article #1?draft", "article%20%231%3Fdraft"),
            ("section/post", "section%2Fpost"),
            ("100%", "100%25"),
        ],
    )
    def test_blog_slug_is_encoded_as_one_path_segment(self, monkeypatch, slug, encoded_slug):
        monkeypatch.setattr(
            "services.sitemap.get_posts",
            lambda **kwargs: [SimpleNamespace(slug=slug)],
        )

        locs = _parse_locs(build_sitemap_xml([]))

        assert f"https://www.viralvibes.fyi/blog/{encoded_slug}" in locs

    def test_blog_index_and_published_articles_included(self, monkeypatch):
        def published_posts(*, published_only):
            assert published_only is True
            return [SimpleNamespace(slug="published", date=date(2026, 8, 5))]

        monkeypatch.setattr("services.sitemap.get_posts", published_posts)
        xml = build_sitemap_xml([])

        assert "https://www.viralvibes.fyi/blog" in _parse_locs(xml)
        assert "https://www.viralvibes.fyi/blog/published" in _parse_locs(xml)
        root = ET.fromstring(xml)
        article = next(
            entry
            for entry in root.findall(f"{{{_NS}}}url")
            if entry.findtext(f"{{{_NS}}}loc") == "https://www.viralvibes.fyi/blog/published"
        )
        assert article.find(f"{{{_NS}}}lastmod") is None

    def test_static_routes_only_when_no_creators(self):
        xml = build_sitemap_xml([])
        locs = _parse_locs(xml)
        assert len(locs) == len(STATIC_ROUTES) + len(iter_ranking_sitemap_paths())

    def test_country_list_urls_include_all_hub_countries(self, monkeypatch):
        monkeypatch.setattr(
            "services.sitemap.get_top_countries_with_counts",
            lambda *, limit: (
                [("US", 10), ("GB", 5), ("JP", 3)]
                if limit == 500
                else pytest.fail(f"unexpected country limit: {limit}")
            ),
        )

        locs = _parse_locs(build_sitemap_xml([]))

        assert {
            "https://www.viralvibes.fyi/lists/country/us",
            "https://www.viralvibes.fyi/lists/country/gb",
            "https://www.viralvibes.fyi/lists/country/jp",
        }.issubset(locs)

    def test_country_list_urls_are_unique(self, monkeypatch):
        monkeypatch.setattr(
            "services.sitemap.get_top_countries_with_counts",
            lambda **kwargs: [("US", 10), ("us", 2)],
        )

        locs = _parse_locs(build_sitemap_xml([]))

        assert locs.count("https://www.viralvibes.fyi/lists/country/us") == 1

    def test_programmatic_ranking_urls_included(self):
        locs = _parse_locs(build_sitemap_xml([]))
        assert "https://www.viralvibes.fyi/rankings/gaming/united-states" in locs

    def test_earnings_methodology_url_is_included(self):
        locs = _parse_locs(build_sitemap_xml([]))
        assert "https://www.viralvibes.fyi/methodology" in locs

    def test_comparison_pages_are_included_once(self):
        locs = _parse_locs(build_sitemap_xml([]))
        for path in (
            "/alternatives",
            "/vs/social-blade",
            "/vs/modash",
            "/vs/hypeauditor",
            "/vs/channel-crawler",
        ):
            assert locs.count(f"https://www.viralvibes.fyi{path}") == 1

    def test_live_sitemap_route_includes_comparison_pages(self, monkeypatch):
        from starlette.testclient import TestClient
        import main

        monkeypatch.setitem(main._SITEMAP_CACHE, "xml", None)
        monkeypatch.setitem(main._SITEMAP_CACHE, "generated_at", None)
        client = object()
        monkeypatch.setattr(main, "supabase_client", client)
        monkeypatch.setattr(
            main,
            "fetch_synced_creators",
            lambda current: [{"id": "creator-1"}] if current is client else [],
        )
        monkeypatch.setattr(main, "fetch_aplus_creators", lambda current: [])
        response = TestClient(main.app).get("/sitemap.xml")
        assert response.status_code == 200
        locs = _parse_locs(response.text)
        assert "https://www.viralvibes.fyi/creator/creator-1" in locs
        for path in (
            "/alternatives",
            "/vs/social-blade",
            "/vs/modash",
            "/vs/hypeauditor",
            "/vs/channel-crawler",
        ):
            assert locs.count(f"https://www.viralvibes.fyi{path}") == 1

    def test_creator_urls_included_fallback_to_uuid(self):
        """Creators without custom_url fall back to /creator/{id} entries."""
        creators = [
            {"id": "abc123", "last_updated_at": "2026-01-01T00:00:00+00:00"},
            {"id": "def456", "last_updated_at": "2026-06-15T12:00:00+00:00"},
        ]
        locs = _parse_locs(build_sitemap_xml(creators))
        assert any("/creator/abc123" in loc for loc in locs)
        assert any("/creator/def456" in loc for loc in locs)

    def test_creator_with_handle_uses_handle_url(self):
        """Creators with custom_url must emit /creators/@handle, not /creator/{id}."""
        creators = [
            {"id": "abc123", "custom_url": "mychannel", "last_updated_at": "2026-01-01"},
            {"id": "def456", "custom_url": "@another", "last_updated_at": "2026-01-01"},
        ]
        locs = _parse_locs(build_sitemap_xml(creators))
        assert any("/creators/@mychannel" in loc for loc in locs)
        assert any("/creators/@another" in loc for loc in locs)
        # UUID form must NOT appear — would confuse Google's canonical election
        assert not any("/creator/abc123" in loc for loc in locs)
        assert not any("/creator/def456" in loc for loc in locs)

    def test_creator_mixed_handle_and_no_handle(self):
        """Mixed batch: handle → @handle URL, no-handle → UUID fallback."""
        creators = [
            {"id": "uuid-1", "custom_url": "withhandle", "last_updated_at": "2026-01-01"},
            {"id": "uuid-2", "custom_url": None, "last_updated_at": "2026-01-01"},
        ]
        locs = _parse_locs(build_sitemap_xml(creators))
        assert any("/creators/@withhandle" in loc for loc in locs)
        assert any("/creator/uuid-2" in loc for loc in locs)
        assert not any("/creator/uuid-1" in loc for loc in locs)

    def test_aplus_lookalike_urls_included(self):
        """A+ creator handles produce /creators/like/{handle} entries."""
        aplus = [
            {"custom_url": "@mrbeast", "last_updated_at": "2026-01-01T00:00:00+00:00"},
            {"custom_url": "pewdiepie", "last_updated_at": "2026-01-01T00:00:00+00:00"},
        ]
        locs = _parse_locs(build_sitemap_xml([], aplus_creators=aplus))
        assert any("/creators/like/mrbeast" in loc for loc in locs)
        assert any("/creators/like/pewdiepie" in loc for loc in locs)

    def test_aplus_at_prefix_stripped(self):
        """Leading '@' in custom_url must be stripped from the URL slug."""
        aplus = [{"custom_url": "@MrBeast", "last_updated_at": None}]
        locs = _parse_locs(build_sitemap_xml([], aplus_creators=aplus))
        assert any("/creators/like/mrbeast" in loc for loc in locs)
        assert not any("@" in loc for loc in locs)

    def test_aplus_null_handle_skipped(self):
        """Entries with missing or empty custom_url must be silently skipped."""
        aplus = [
            {"custom_url": None, "last_updated_at": "2026-01-01T00:00:00+00:00"},
            {"custom_url": "", "last_updated_at": "2026-01-01T00:00:00+00:00"},
        ]
        xml = build_sitemap_xml([], aplus_creators=aplus)
        locs = _parse_locs(xml)
        assert len(locs) == len(STATIC_ROUTES) + len(iter_ranking_sitemap_paths())

    def test_creator_missing_id_skipped(self):
        """Creator rows without an 'id' key must not produce a URL entry."""
        creators = [{"last_updated_at": "2026-01-01T00:00:00+00:00"}]
        locs = _parse_locs(build_sitemap_xml(creators))
        assert len(locs) == len(STATIC_ROUTES) + len(iter_ranking_sitemap_paths())

    def test_total_url_count(self):
        creators = [{"id": f"id-{i}", "last_updated_at": "2026-01-01"} for i in range(5)]
        aplus = [{"custom_url": f"handle{i}", "last_updated_at": "2026-01-01"} for i in range(3)]
        locs = _parse_locs(build_sitemap_xml(creators, aplus_creators=aplus))
        assert len(locs) == len(STATIC_ROUTES) + len(iter_ranking_sitemap_paths()) + 5 + 3

    def test_output_is_valid_xml(self):
        """Mixed input must produce well-formed XML that ET can parse."""
        creators = [{"id": "test-id", "last_updated_at": None}]
        aplus = [{"custom_url": "@handle", "last_updated_at": "2026-06-01"}]
        xml = build_sitemap_xml(creators, aplus_creators=aplus)
        ET.fromstring(xml)  # raises if not well-formed


class TestFetchSyncedCreators:
    """Contract tests for fetch_synced_creators — no real Supabase connection needed."""

    def _make_client(self, rows):
        """Return a fake Supabase client that records the SELECT projection."""
        recorded = {}

        class _Exe:
            data = rows

        class _Query:
            def select(self_, cols):
                recorded["cols"] = cols
                return self_

            def eq(self_, *_):
                return self_

            def execute(self_):
                return _Exe()

        class _Client:
            def table(self_, *_):
                return _Query()

        return _Client(), recorded

    def test_select_projection_includes_custom_url(self):
        """The SELECT must include custom_url — without it all creators silently
        fall back to UUID URLs in the sitemap, defeating the handle migration."""
        client, recorded = self._make_client([])
        fetch_synced_creators(client)
        assert "custom_url" in recorded["cols"], (
            f"fetch_synced_creators projected {recorded['cols']!r}; "
            "expected 'custom_url' to be present"
        )

    def test_returned_rows_retain_custom_url(self):
        """Rows returned by the client must pass through with custom_url intact."""
        rows = [
            {"id": "u1", "custom_url": "mrbeast", "last_updated_at": "2026-01-01"},
            {"id": "u2", "custom_url": None, "last_updated_at": "2026-01-01"},
        ]
        client, _ = self._make_client(rows)
        result = fetch_synced_creators(client)
        assert result[0]["custom_url"] == "mrbeast"
        assert result[1]["custom_url"] is None

    def test_exception_returns_empty_list(self):
        """Any DB error must be swallowed and return []."""

        class _BadClient:
            def table(self_, *_):
                raise RuntimeError("connection refused")

        assert fetch_synced_creators(_BadClient()) == []
