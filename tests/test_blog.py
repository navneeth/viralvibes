import json
import re
from datetime import datetime, timezone
from unittest.mock import Mock

import pytest
from starlette.testclient import TestClient

import main
from utils import blog


def test_published_posts_exclude_placeholders_and_empty_drafts(tmp_path, monkeypatch):
    monkeypatch.setattr(blog, "_POSTS_DIR", tmp_path)
    (tmp_path / "published.md").write_text(
        "---\ntitle: Published\n---\nArticle body", encoding="utf-8"
    )
    (tmp_path / "draft.md").write_text("", encoding="utf-8")
    (tmp_path / "placeholder.md").write_text(
        "---\nplaceholder: true\n---\nComing soon", encoding="utf-8"
    )

    assert [post.slug for post in blog.get_posts(published_only=True)] == ["published"]


def test_blog_and_published_article_are_public_and_indexable():
    client = TestClient(main.app)
    for path in ("/blog", "/blog/social-blade-alternative"):
        response = client.get(path, follow_redirects=False)

        assert response.status_code == 200
        assert "noindex" not in response.headers.get("x-robots-tag", "").lower()
        assert 'name="robots" content="noindex' not in response.text
        assert 'rel="canonical"' in response.text
        assert f'href="https://www.viralvibes.fyi{path}"' in response.text


def test_empty_article_is_not_published():
    client = TestClient(main.app)

    assert client.get("/blog/engagement-rate-vs-subscribers").status_code == 404
    assert "/blog/engagement-rate-vs-subscribers" not in client.get("/rss.xml").text


def test_article_frontmatter_sets_seo_title_and_description():
    client = TestClient(main.app)
    slug = "youtube-partner-program-requirements-2027"
    response = client.get(f"/blog/{slug}")

    assert response.status_code == 200
    assert (
        "<title>YouTube Partner Program Requirements 2027: Official Thresholds</title>"
        in response.text
    )
    assert (
        'name="description" content="YouTube\'s official pages list 1,000 subscribers '
        "plus 4,000 watch hours or 10 million Shorts views. See the expanded YPP tier "
        'and what is—and is not—confirmed for 2027."'
    ) in response.text
    assert (
        'rel="canonical" href="https://www.viralvibes.fyi/blog/'
        'youtube-partner-program-requirements-2027"'
    ) in response.text
    assert 'src="/static/youtube-creator-filming.webp"' in response.text
    image = client.get("/static/youtube-creator-filming.webp")
    assert image.status_code == 200
    assert image.headers["content-type"] == "image/webp"
    assert (
        "https://www.viralvibes.fyi/sponsor-rates?utm_source=blog&amp;utm_medium=seo&amp;"
        "utm_campaign=youtube-partner-program-requirements-2027"
    ) in response.text
    assert (
        "https://www.viralvibes.fyi/tools/youtube-monetization-checker?utm_source=blog&amp;"
        "utm_medium=seo&amp;utm_campaign=youtube-partner-program-requirements-2027"
    ) in response.text
    assert f'href="/blog/{slug}"' in client.get("/blog").text


def test_comparison_drafts_are_separate_from_blog_and_rss():
    client = TestClient(main.app)
    assert blog.get_comparison_page("social-blade").placeholder is True
    assert blog.get_comparison_page("../social-blade-alternative") is None
    assert "/vs/social-blade" not in client.get("/rss.xml").text
    assert "ViralVibes vs Social Blade" not in client.get("/blog").text
    hub = client.get("/alternatives").text
    for path in ("/vs/social-blade", "/vs/modash", "/vs/hypeauditor", "/vs/channel-crawler"):
        assert f'href="{path}"' in hub


def test_comparison_placeholder_image_is_served():
    response = TestClient(main.app).get("/static/lists_shots_so.png")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("image/png")
    assert response.content.startswith(b"\x89PNG\r\n\x1a\n")


def test_comparison_content_can_be_replaced_and_unknown_slugs_are_not_published(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(blog, "_POSTS_DIR", tmp_path)
    comparison_dir = tmp_path / "comparisons"
    comparison_dir.mkdir()
    (comparison_dir / "modash.md").write_text(
        '---\ntitle: "ViralVibes vs Modash"\nexcerpt: "A supplied comparison."\nplaceholder: false\n---\n\n'
        "Supplied article text.\n\n![A creator profile](/static/comparison-example.webp)\n",
        encoding="utf-8",
    )
    client = TestClient(main.app)
    response = client.get("/vs/modash")
    assert response.status_code == 200
    assert "Supplied article text." in response.text
    assert 'src="/static/comparison-example.webp"' in response.text
    assert client.get("/vs/alternatives").status_code == 404
    assert client.get("/vs/social-blade").status_code == 404


@pytest.mark.parametrize("path", ["/vs/modash", "/vs/channel-crawler"])
def test_published_comparisons_are_sourced_and_indexable(path):
    response = TestClient(main.app).get(path, follow_redirects=False)

    assert response.status_code == 200
    assert "coming soon" not in response.text.lower()
    assert response.text.count("<h1") == 1
    assert f'rel="canonical" href="https://www.viralvibes.fyi{path}"' in response.text
    assert 'name="robots" content="index, follow"' in response.text
    assert 'type="application/ld+json"' in response.text
    assert 'src="/static/lists_shots_so.png"' in response.text
    scripts = re.findall(
        r'<script type="application/ld\+json">(.*?)</script>', response.text, flags=re.DOTALL
    )
    assert any(json.loads(script)["@type"] == "WebPage" for script in scripts)
    assert "https://www.modash.io/pricing" in response.text or path == "/vs/channel-crawler"
    assert "https://channelcrawler.com/pricing" in response.text or path == "/vs/modash"
    assert 'href="/methodology"' in response.text
    assert 'href="/pricing"' in response.text
    assert "min-h-11" in response.text


def test_sponsor_rates_is_static_public_and_indexable():
    response = TestClient(main.app).get("/sponsor-rates", follow_redirects=False)

    assert response.status_code == 200
    assert response.headers["cache-control"] == main._CC_BLOG
    assert response.text.count("<h1") == 1
    assert 'rel="canonical" href="https://www.viralvibes.fyi/sponsor-rates"' in response.text
    assert 'name="robots" content="index, follow"' in response.text
    assert "What YouTube creators ask for sponsorships" in response.text
    assert (
        "510 published asking rates from 357 creators, captured November 2026. "
        "Asking rates are not closed prices; only 6 closed deals are in the set."
    ) in response.text
    assert "556" not in response.text and "386" not in response.text
    assert "Pending" not in response.text and "mockup" not in response.text.lower()
    for row in (
        "Asking rates by creator size",
        "Nano",
        "Under 10K",
        "10K–100K",
        "$450 median · n=46",
        "Middle 50%: $242–$1,100",
        "Micro",
        "$1,500 median · n=103",
        "Middle 50%: $750–$2,600",
        "Mid",
        "$2,000 median · n=66",
        "Middle 50%: $975–$4,375",
        "Macro",
        "$5,000 median · n=17",
        "Middle 50%: $2,200–$10,000",
        "Mega",
        "$11,750 median · n=18",
        "Middle 50%: $5,250–$26,625",
    ):
        assert row in response.text
    for niche, median, sample_count, low, high in (
        ("Design", "$2,175", 10, "$1,775", "$3,397"),
        ("Business", "$2,000", 21, "$950", "$5,000"),
        ("Tech", "$1,500", 82, "$500", "$3,000"),
        ("Gaming", "$700", 19, "$275", "$1,600"),
        ("Education", "$600", 17, "$200", "$3,500"),
        ("Finance", "$540", 20, "$200", "$1,050"),
        ("Home", "$500", 11, "$225", "$600"),
        ("Automotive", "$475", 16, "$262", "$3,375"),
        ("Food", "$400", 15, "$150", "$475"),
        ("Music", "$400", 10, "$262", "$885"),
        ("Lifestyle", "$350", 16, "$238", "$1,275"),
        ("Beauty", "$350", 15, "$200", "$750"),
        ("Travel", "$275", 12, "$215", "$412"),
        ("Comedy", "$250", 15, "$112", "$2,250"),
        ("Fitness", "$225", 15, "$162", "$350"),
        ("Sports", "$150", 11, "$88", "$700"),
    ):
        assert niche in response.text
        assert f"{median} asking median" in response.text
        assert f"n={sample_count} · middle 50% {low}–{high}" in response.text
    assert (
        "Rates come from the sourced sample (510 asking rates, 357 creators), "
        "not every creator in the linked lists."
    ) in response.text
    assert response.text.count('role="img"') == 21
    assert response.text.count("Lowest p25") == 2
    assert response.text.count("Highest p75") == 2
    assert "$242" in response.text and "$26,625" in response.text
    assert "$88" in response.text and "$5,000" in response.text
    assert "250 of 510 rows" in response.text
    assert "about 4.5 times inside one tier" in response.text
    assert "Subscriber count was known for 250 of 510 rows" in response.text
    assert "Some media kits date from 2020 to 2023" in response.text
    assert "niches with fewer than 10 observations are suppressed" in response.text
    assert "Passionfroot" in response.text and "$1,000–$4,375" in response.text
    assert "Collabstr" in response.text and "$150–$600" in response.text
    assert "overflow-x-auto" in response.text
    assert (
        "<caption" in response.text
        and "Captured November 27, 2026; recomputed December 17, 2026." in response.text
    )
    assert "benchmark-v2.csv recomputed December 17, 2026" in response.text
    assert "External context for the benchmarks" in response.text
    assert "Influencer Advisory 2026 YouTube Creator Rates Report" in response.text
    assert "Collabstr 2026 Influencer Marketing Report" in response.text
    assert "References" in response.text
    assert response.text.count('href="/lists/category/') == 12
    assert 'href="/lists/category/sports-game"' not in response.text
    assert 'href="/lists/category/fashion"' in response.text
    assert "Beauty (Fashion)" in response.text
    assert "niches (n of 10 or more)" in response.text
    assert "Positions use a shared logarithmic scale." in response.text
    assert "n >= 10" not in response.text
    assert 'href="/lists/categories"' in response.text
    assert "formats. Read" not in response.text
    assert "medians. Read" not in response.text
    assert response.text.count('class="text-foreground underline decoration-muted-foreground') >= 5
    assert 'href="/contact"' in response.text
    assert "stripe.com" not in response.text.lower()
    assert 'src="/js/index.js"' not in response.text
    scripts = re.findall(
        r'<script type="application/ld\+json">(.*?)</script>', response.text, flags=re.DOTALL
    )
    webpage = next(json.loads(script) for script in scripts if '"@type":"WebPage"' in script)
    assert webpage["url"] == "https://www.viralvibes.fyi/sponsor-rates"
    dataset = next(json.loads(script) for script in scripts if '"@type":"Dataset"' in script)
    assert dataset["temporalCoverage"] == "2026-11"
    assert 'href="/vs/modash"' in response.text
    assert 'href="/vs/channel-crawler"' in response.text


def test_lists_links_to_marketing_pages(monkeypatch):
    from fasthtml.common import P

    monkeypatch.setattr(main, "lists_route", lambda req: P("Lists content"))
    response = TestClient(main.app).get("/lists")

    assert response.status_code == 200
    for path in ("/sponsor-rates", "/vs/modash", "/vs/channel-crawler"):
        assert f'href="{path}"' in response.text


@pytest.mark.parametrize("path", ["/vs/not-a-comparison", "/route-that-does-not-exist"])
def test_not_found_responses_use_branded_page_and_no_store(path):
    response = TestClient(main.app).get(path)

    assert response.status_code == 404
    assert response.headers["cache-control"] == "no-store"
    assert "This page isn't here." in response.text
    assert "Explore creators" in response.text
    assert 'href="/"' in response.text
    assert 'src="/static/ViralVibes_Logo.png"' in response.text
    assert 'src="/assets/waves.svg"' in response.text
    assert response.headers["content-type"].startswith("text/html")


@pytest.mark.parametrize(
    "publication_date,is_published",
    [
        (None, True),
        ("2026-11-01", True),
        ("2026-11-02", True),
        ("2026-11-03", False),
    ],
)
def test_publication_date_controls_all_public_surfaces(
    tmp_path, monkeypatch, publication_date, is_published
):
    from services.sitemap import build_sitemap_xml

    clock = Mock()
    clock.now.return_value = datetime(2026, 11, 2, tzinfo=timezone.utc)
    monkeypatch.setattr(blog, "datetime", clock)
    monkeypatch.setattr(blog, "_POSTS_DIR", tmp_path)
    date_field = f"date: {publication_date}\n" if publication_date else ""
    (tmp_path / "scheduled-article.md").write_text(
        f"---\ntitle: Scheduled Article\n{date_field}---\nArticle body",
        encoding="utf-8",
    )
    client = TestClient(main.app)

    assert bool(blog.get_posts(published_only=True)) is is_published
    assert ("Scheduled Article" in client.get("/blog").text) is is_published
    feed = main.rss_feed(None)
    assert feed.status_code == 200
    assert ("/blog/scheduled-article" in feed.body.decode()) is is_published
    assert ("/blog/scheduled-article" in build_sitemap_xml()) is is_published
    assert client.get("/blog/scheduled-article").status_code == (200 if is_published else 404)
