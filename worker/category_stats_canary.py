"""Run one read-only category-statistics request through the worker's API client."""

import argparse
import logging
import os
import time

from supabase import Client

CANARY_CATEGORIES = (
    "Trailers",
    "Nonprofits & Activism",
    "News & Politics",
    "Film & Animation",
    "Travel & Events",
    "Howto & Style",
    "Education",
    "Entertainment",
)
logger = logging.getLogger("vv_category_stats_canary")


def run_canary(client: Client, category: str) -> None:
    if category not in CANARY_CATEGORIES:
        raise ValueError(f"Category is not approved for the canary: {category!r}")

    logger.info("Starting read-only category stats canary for %s", category)
    started = time.monotonic()
    try:
        response = client.rpc("get_category_box_stats", {"p_category": category}).execute()
    finally:
        logger.info("Request finished after %.0fms", (time.monotonic() - started) * 1000)

    stats = response.data
    if (
        not isinstance(stats, dict)
        or type(stats.get("count")) is not int
        or stats["count"] < 1
        or any(
            not isinstance(stats.get(metric), dict)
            or not {"min", "p25", "median", "p75", "max"} <= stats[metric].keys()
            for metric in ("subscribers", "views", "engagement", "monthly_uploads")
        )
    ):
        raise RuntimeError(f"Invalid or empty category statistics for {category!r}")

    logger.info("Canary succeeded: %s (%d creators); no cache update", category, stats["count"])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--category", required=True, choices=CANARY_CATEGORIES)
    args = parser.parse_args()

    from secrets_loader import load_secrets

    load_secrets()
    from db import init_supabase, setup_logging

    setup_logging()
    if not os.environ.get("SUPABASE_SERVICE_KEY"):
        raise RuntimeError("SUPABASE_SERVICE_KEY is required for the canary")
    client = init_supabase()
    if client is None:
        raise RuntimeError("Supabase client initialization failed")
    run_canary(client, args.category)


if __name__ == "__main__":
    main()
