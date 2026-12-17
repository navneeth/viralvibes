"""Shared sitemap-building utilities.

Single source of truth for which routes appear in the sitemap and how
they are serialised to XML. Consumed by:

  - scripts/generate_sitemap.py  — deploy-time static file generation
  - main.py @rt("/sitemap.xml")  — live route with 24 h in-process cache
"""

import xml.etree.ElementTree as ET
from urllib.parse import quote, urljoin
from xml.dom import minidom

from constants import SITE_BASE_URL
from db_lists import (
    get_top_categories_with_counts,
    get_top_countries_with_counts,
    get_top_languages_with_counts,
    merge_language_variants,
    topic_category_slug,
)
from services.rankings import iter_ranking_sitemap_paths
from utils.blog import get_posts

BASE_URL = SITE_BASE_URL
SITEMAP_MAX_URLS = 50_000
SITEMAP_MAX_BYTES = 50 * 1024 * 1024

# (path, changefreq, priority)
STATIC_ROUTES: list[tuple[str, str, str]] = [
    ("/", "daily", "1.0"),
    ("/analysis", "weekly", "0.8"),
    ("/creators", "daily", "0.9"),
    ("/creators/top", "daily", "0.8"),
    ("/creators/top/made-for-kids", "daily", "0.8"),
    ("/creators/top/gaming", "daily", "0.8"),
    ("/creators/top/entertainment", "daily", "0.8"),
    ("/creators/top/music", "daily", "0.8"),
    ("/creators/top/education", "daily", "0.8"),
    ("/creators/top/howto-style", "daily", "0.8"),
    ("/lists", "weekly", "0.7"),
    ("/lists/global", "weekly", "0.7"),
    ("/lists/rising-stars", "weekly", "0.7"),
    ("/lists/categories", "weekly", "0.6"),
    ("/lists/countries", "weekly", "0.6"),
    ("/lists/languages", "weekly", "0.6"),
    ("/pricing", "monthly", "0.5"),
    ("/sponsor-rates", "monthly", "0.6"),
    ("/methodology", "monthly", "0.5"),
    ("/tools/youtube-monetization-checker", "weekly", "0.8"),
    ("/alternatives", "monthly", "0.7"),
    ("/vs/social-blade", "monthly", "0.7"),
    ("/vs/modash", "monthly", "0.7"),
    ("/vs/hypeauditor", "monthly", "0.7"),
    ("/vs/channel-crawler", "monthly", "0.7"),
    ("/blog", "weekly", "0.7"),
    ("/terms", "monthly", "0.3"),
    ("/privacy", "monthly", "0.3"),
]


def _prettify(elem: ET.Element) -> str:
    rough = ET.tostring(elem, "utf-8")
    return minidom.parseString(rough).toprettyxml(indent="  ")


def validate_sitemap_limits(url_count: int, xml_size_bytes: int) -> None:
    """Raise when a generated sitemap exceeds the protocol's single-file limits."""
    if url_count > SITEMAP_MAX_URLS:
        raise ValueError(f"Sitemap exceeds {SITEMAP_MAX_URLS} URLs")
    if xml_size_bytes > SITEMAP_MAX_BYTES:
        raise ValueError(f"Sitemap exceeds {SITEMAP_MAX_BYTES} bytes")


def iter_category_sitemap_paths() -> list[str]:
    """Return canonical category detail paths linked from the category hub."""
    paths = dict.fromkeys(
        f"/lists/category/{slug}"
        for category, _count in get_top_categories_with_counts(limit=2000)
        if (slug := topic_category_slug(category))
    )
    return list(paths)


def iter_language_sitemap_paths() -> list[str]:
    """Return normalized language detail paths linked from the language hub."""
    languages = merge_language_variants(get_top_languages_with_counts(limit=500))
    paths = dict.fromkeys(
        f"/lists/language/{language_code.lower()}"
        for language_code, _count in languages
        if language_code and language_code.strip()
    )
    return list(paths)


def build_sitemap_xml() -> str:
    """Build and return the complete sitemap XML string.

    Historically, synced creators were listed by canonical handle (with a UUID
    fallback), and A+ lookalikes were included to focus crawl budget. Those
    entries assumed public profile access. Canonical handles and lookalikes
    currently lead guests to authentication, so creator URLs stay out until
    public profile access is restored.
    """
    urlset = ET.Element("urlset", xmlns="http://www.sitemaps.org/schemas/sitemap/0.9")

    for path, changefreq, priority in STATIC_ROUTES:
        url_el = ET.SubElement(urlset, "url")
        ET.SubElement(url_el, "loc").text = urljoin(BASE_URL, path)
        ET.SubElement(url_el, "changefreq").text = changefreq
        ET.SubElement(url_el, "priority").text = priority

    country_codes = dict.fromkeys(
        str(country_code).strip().lower()
        for country_code, _count in get_top_countries_with_counts(limit=500)
        if country_code and str(country_code).strip()
    )
    for country_code in country_codes:
        url_el = ET.SubElement(urlset, "url")
        ET.SubElement(url_el, "loc").text = urljoin(BASE_URL, f"/lists/country/{country_code}")
        ET.SubElement(url_el, "changefreq").text = "weekly"
        ET.SubElement(url_el, "priority").text = "0.6"

    for path in (*iter_category_sitemap_paths(), *iter_language_sitemap_paths()):
        url_el = ET.SubElement(urlset, "url")
        ET.SubElement(url_el, "loc").text = urljoin(BASE_URL, path)
        ET.SubElement(url_el, "changefreq").text = "weekly"
        ET.SubElement(url_el, "priority").text = "0.6"

    for post in get_posts(published_only=True):
        url_el = ET.SubElement(urlset, "url")
        ET.SubElement(url_el, "loc").text = urljoin(BASE_URL, f"/blog/{quote(post.slug, safe='')}")
        ET.SubElement(url_el, "changefreq").text = "monthly"
        ET.SubElement(url_el, "priority").text = "0.6"

    for path in iter_ranking_sitemap_paths():
        url_el = ET.SubElement(urlset, "url")
        ET.SubElement(url_el, "loc").text = urljoin(BASE_URL, path)
        ET.SubElement(url_el, "changefreq").text = "weekly"
        ET.SubElement(url_el, "priority").text = "0.7"

    return _prettify(urlset)
