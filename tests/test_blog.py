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
    assert ("/blog/scheduled-article" in build_sitemap_xml([])) is is_published
    assert client.get("/blog/scheduled-article").status_code == (200 if is_published else 404)
