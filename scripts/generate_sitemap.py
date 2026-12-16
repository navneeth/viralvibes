#!/usr/bin/env python3
"""
Generate sitemap.xml for ViralVibes application.

Writes public, crawlable routes to public/sitemap.xml.
Run at deploy time (or manually) to keep the static sitemap up to date.

Usage:
    python scripts/generate_sitemap.py
"""

import sys
import xml.etree.ElementTree as ET
from pathlib import Path

# Add project root to path so the shared sitemap builder can be imported.
_PROJECT_ROOT = str(Path(__file__).parent.parent)
sys.path.insert(0, _PROJECT_ROOT)

from secrets_loader import load_secrets  # noqa: E402

load_secrets()

from db import init_supabase  # noqa: E402
from services.sitemap import STATIC_ROUTES, build_sitemap_xml, validate_sitemap_limits  # noqa: E402


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def generate_sitemap() -> bool:
    """Generate public/sitemap.xml from public, crawlable routes only."""
    if init_supabase() is None:
        print("Warning: Supabase unavailable; country URLs will use the static top-30 snapshot.")

    xml_content = build_sitemap_xml()
    root = ET.fromstring(xml_content)
    url_count = len(root.findall(".//{http://www.sitemaps.org/schemas/sitemap/0.9}url"))
    validate_sitemap_limits(url_count, len(xml_content.encode("utf-8")))

    public_dir = Path(_PROJECT_ROOT) / "public"
    sitemap_path = public_dir / "sitemap.xml"

    try:
        public_dir.mkdir(parents=True, exist_ok=True)
        sitemap_path.write_text(xml_content, encoding="utf-8")
        print(f"Sitemap written to {sitemap_path} ({len(STATIC_ROUTES)} static routes)")
    except IOError as e:
        print(f"Error writing sitemap: {e}")
        return False

    return True


if __name__ == "__main__":
    generate_sitemap()
