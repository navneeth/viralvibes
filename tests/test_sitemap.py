"""Unit tests for public sitemap generation.

Creator entries historically used canonical handles (UUID fallback) and A+
lookalike pages. These tests keep those cohorts out while checking that public
routes can still be generated without a live Supabase connection.
"""

import xml.etree.ElementTree as ET
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

from services.rankings import iter_ranking_sitemap_paths
from services.sitemap import STATIC_ROUTES, build_sitemap_xml

_NS = "http://www.sitemaps.org/schemas/sitemap/0.9"


@pytest.fixture(autouse=True)
def isolate_sitemap_sources(monkeypatch):
    monkeypatch.setattr("services.sitemap.get_posts", lambda **kwargs: [])
    monkeypatch.setattr("services.sitemap.get_top_countries_with_counts", lambda **kwargs: [])
    monkeypatch.setattr("services.sitemap.get_top_categories_with_counts", lambda **kwargs: [])
    monkeypatch.setattr("services.sitemap.get_top_languages_with_counts", lambda **kwargs: [])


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

        locs = _parse_locs(build_sitemap_xml())

        assert f"https://www.viralvibes.fyi/blog/{encoded_slug}" in locs

    def test_blog_index_and_published_articles_included(self, monkeypatch):
        def published_posts(*, published_only):
            assert published_only is True
            return [SimpleNamespace(slug="published", date=date(2026, 8, 5))]

        monkeypatch.setattr("services.sitemap.get_posts", published_posts)
        xml = build_sitemap_xml()

        assert "https://www.viralvibes.fyi/blog" in _parse_locs(xml)
        assert "https://www.viralvibes.fyi/blog/published" in _parse_locs(xml)
        root = ET.fromstring(xml)
        article = next(
            entry
            for entry in root.findall(f"{{{_NS}}}url")
            if entry.findtext(f"{{{_NS}}}loc") == "https://www.viralvibes.fyi/blog/published"
        )
        assert article.find(f"{{{_NS}}}lastmod") is None

    def test_creator_specific_urls_are_excluded(self):
        xml = build_sitemap_xml()
        locs = _parse_locs(xml)
        assert len(locs) == len(STATIC_ROUTES) + len(iter_ranking_sitemap_paths())
        assert not any("/creator/" in loc for loc in locs)
        assert not any("/creators/@" in loc for loc in locs)
        assert not any("/creators/like/" in loc for loc in locs)

    def test_made_for_kids_top_page_is_included(self):
        paths = {path for path, _freq, _priority in STATIC_ROUTES}
        assert "/creators/top/made-for-kids" in paths

    def test_global_and_rising_pages_are_included(self):
        paths = {path for path, _freq, _priority in STATIC_ROUTES}
        assert "/lists/global" in paths
        assert "/lists/rising-stars" in paths

    def test_generated_sitemap_contains_global_and_rising_pages(self):
        sitemap_path = Path(__file__).parents[1] / "public" / "sitemap.xml"
        locs = _parse_locs(sitemap_path.read_text(encoding="utf-8"))

        assert "https://www.viralvibes.fyi/lists/global" in locs
        assert "https://www.viralvibes.fyi/lists/rising-stars" in locs

    def test_country_list_urls_include_all_hub_countries(self, monkeypatch):
        monkeypatch.setattr(
            "services.sitemap.get_top_countries_with_counts",
            lambda *, limit: (
                [("US", 10), ("GB", 5), ("JP", 3)]
                if limit == 500
                else pytest.fail(f"unexpected country limit: {limit}")
            ),
        )

        locs = _parse_locs(build_sitemap_xml())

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

        locs = _parse_locs(build_sitemap_xml())

        assert locs.count("https://www.viralvibes.fyi/lists/country/us") == 1

    def test_category_and_language_list_urls_use_hub_canonicals(self, monkeypatch):
        monkeypatch.setattr(
            "services.sitemap.get_top_categories_with_counts",
            lambda **kwargs: [
                ("Video game culture", 10),
                ("Humour", 8),
                ("Fashion", 6),
                ("Knowledge", 4),
                ("Humour", 2),
            ],
        )
        monkeypatch.setattr(
            "services.sitemap.get_top_languages_with_counts",
            lambda **kwargs: [("en", 10), ("en-GB", 5), ("iw", 2), ("fr-CA", 1)],
        )

        locs = _parse_locs(build_sitemap_xml())

        assert {
            "https://www.viralvibes.fyi/lists/category/video-game-culture",
            "https://www.viralvibes.fyi/lists/category/humour",
            "https://www.viralvibes.fyi/lists/category/fashion",
            "https://www.viralvibes.fyi/lists/category/knowledge",
        }.issubset(locs)
        assert all(
            f"https://www.viralvibes.fyi/lists/category/{alias}" not in locs
            for alias in ("gaming", "comedy", "beauty", "education")
        )
        assert {
            "https://www.viralvibes.fyi/lists/language/en",
            "https://www.viralvibes.fyi/lists/language/he",
            "https://www.viralvibes.fyi/lists/language/fr",
        }.issubset(locs)
        assert locs.count("https://www.viralvibes.fyi/lists/category/humour") == 1
        assert locs.count("https://www.viralvibes.fyi/lists/language/en") == 1

    def test_generated_entries_omit_unverified_lastmod(self):
        root = ET.fromstring(build_sitemap_xml())

        assert all(
            entry.find(f"{{{_NS}}}lastmod") is None for entry in root.findall(f"{{{_NS}}}url")
        )

    def test_language_family_codes_match_hub_normalization(self, monkeypatch):
        import db_lists

        monkeypatch.setattr(
            db_lists,
            "get_top_languages_with_counts",
            lambda *, limit: [("en", 10), ("en-GB", 5), ("iw", 2), ("fr-CA", 1)],
        )

        assert db_lists.get_language_family_codes("en") == ["en", "en-GB"]
        assert db_lists.get_language_family_codes("he") == ["iw"]

    def test_programmatic_ranking_urls_included(self):
        locs = _parse_locs(build_sitemap_xml())
        assert "https://www.viralvibes.fyi/rankings/gaming/united-states" in locs

    def test_earnings_methodology_url_is_included(self):
        locs = _parse_locs(build_sitemap_xml())
        assert "https://www.viralvibes.fyi/methodology" in locs
        assert "https://www.viralvibes.fyi/sponsor-rates" in locs

    def test_comparison_pages_are_included_once(self):
        locs = _parse_locs(build_sitemap_xml())
        for path in (
            "/alternatives",
            "/vs/social-blade",
            "/vs/modash",
            "/vs/hypeauditor",
            "/vs/channel-crawler",
        ):
            assert locs.count(f"https://www.viralvibes.fyi{path}") == 1
        assert "https://www.viralvibes.fyi/lists/global" in locs
        assert "https://www.viralvibes.fyi/lists/rising-stars" in locs

    def test_generated_sitemap_contains_sponsor_rates(self):
        sitemap_path = Path(__file__).parents[1] / "public" / "sitemap.xml"
        locs = _parse_locs(sitemap_path.read_text(encoding="utf-8"))

        assert "https://www.viralvibes.fyi/sponsor-rates" in locs

    def test_live_sitemap_route_includes_comparison_pages(self, monkeypatch):
        from starlette.testclient import TestClient
        import main

        monkeypatch.setitem(main._SITEMAP_CACHE, "xml", None)
        monkeypatch.setitem(main._SITEMAP_CACHE, "generated_at", None)
        response = TestClient(main.app).get("/sitemap.xml")
        assert response.status_code == 200
        locs = _parse_locs(response.text)
        assert not any("/creator/" in loc for loc in locs)
        assert not any("/creators/@" in loc for loc in locs)
        assert not any("/creators/like/" in loc for loc in locs)
        for path in (
            "/alternatives",
            "/vs/social-blade",
            "/vs/modash",
            "/vs/hypeauditor",
            "/vs/channel-crawler",
        ):
            assert locs.count(f"https://www.viralvibes.fyi{path}") == 1

    def test_output_is_valid_xml(self):
        ET.fromstring(build_sitemap_xml())

    def test_sitemap_verifier_accepts_generated_inventory(self, monkeypatch, tmp_path):
        from scripts import verify_sitemap
        from db_lists import YOUTUBE_TOPIC_CATEGORY_LABELS

        sitemap_path = tmp_path / "sitemap.xml"
        robots_path = tmp_path / "robots.txt"
        monkeypatch.setattr(
            "services.sitemap.get_top_categories_with_counts",
            lambda **kwargs: [(category, 1) for category in YOUTUBE_TOPIC_CATEGORY_LABELS],
        )
        sitemap_path.write_text(build_sitemap_xml(), encoding="utf-8")
        robots_path.write_text(
            "Sitemap: https://www.viralvibes.fyi/sitemap.xml\n",
            encoding="utf-8",
        )
        monkeypatch.setattr(verify_sitemap, "SITEMAP_PATH", sitemap_path)
        monkeypatch.setattr(verify_sitemap, "ROBOTS_PATH", robots_path)

        verify_sitemap.main()

    @pytest.mark.parametrize(
        "path",
        [
            "/lists/category/Humour",
            "/lists/category/humour/",
            "/lists/language/en/",
            "/%61nalysis",
        ],
    )
    def test_sitemap_verifier_rejects_noncanonical_paths(self, path):
        from scripts.verify_sitemap import _is_canonical_path

        assert not _is_canonical_path(path)

    def test_standalone_generator_initializes_supabase_before_building(self, monkeypatch, tmp_path):
        from scripts import generate_sitemap

        calls = []
        monkeypatch.setattr(
            generate_sitemap,
            "init_supabase",
            lambda: calls.append("init_supabase") or object(),
        )
        monkeypatch.setattr(
            generate_sitemap,
            "build_sitemap_xml",
            lambda: calls.append("build_sitemap") or "<urlset />",
        )
        monkeypatch.setattr(generate_sitemap, "_PROJECT_ROOT", str(tmp_path))

        assert generate_sitemap.generate_sitemap() is True
        assert calls == ["init_supabase", "build_sitemap"]

    def test_standalone_generator_rejects_oversized_sitemap_before_write(
        self, monkeypatch, tmp_path
    ):
        from scripts import generate_sitemap
        import services.sitemap

        monkeypatch.setattr(generate_sitemap, "init_supabase", lambda: object())
        monkeypatch.setattr(
            generate_sitemap,
            "build_sitemap_xml",
            lambda: (
                '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
                "<url><loc>https://www.viralvibes.fyi/</loc></url></urlset>"
            ),
        )
        monkeypatch.setattr(generate_sitemap, "_PROJECT_ROOT", str(tmp_path))
        monkeypatch.setattr(services.sitemap, "SITEMAP_MAX_URLS", 0)

        with pytest.raises(ValueError, match="exceeds 0 URLs"):
            generate_sitemap.generate_sitemap()

        assert not (tmp_path / "public" / "sitemap.xml").exists()
