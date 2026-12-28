# worker/bootstrap_creators.py
"""
Bootstrap script: queues creators that need syncing into creator_sync_jobs.

Handles two disjoint populations:
  1. Never-synced   — last_synced_at IS NULL  (PostgREST .lt() silently skips these)
  2. Stale-synced   — sync_status in (synced, synced_partial, invalid, failed)
                      AND last_synced_at older than STALE_DAYS

Scheduled workflows can use --priority-batch to admit incomplete, never-synced,
and stale creators through the shared, queue-capped database scheduler.
Legacy pass switches remain available for existing manual callers.

Intentionally a thin script that delegates to the same db functions used by
creator_worker.py so the queuing logic stays in one place. Priority mode
instead delegates candidate selection and queue-capping to enqueue_creator_syncs.

Run as:
  python -m worker.bootstrap_creators
  python -m worker.bootstrap_creators --priority-batch 700
  python -m worker.bootstrap_creators --priority-batch 700 --priority-preview
"""

import argparse
import logging
import sys

import httpx
from postgrest.exceptions import APIError

from db import (
    archive_permanently_failed_creators,
    init_supabase,
    queue_invalid_creators_for_retry,
    refresh_category_stats_cache,
    refresh_creator_sync_coverage,
    refresh_hero_stats_cache,
    refresh_total_categories,
    setup_logging,
    terminal_creator_auto_archive_enabled,
)
from secrets_loader import load_secrets

# Reuse the two queuing functions directly from creator_worker to avoid
# duplicating logic. They depend only on supabase_client and queue_creator_sync,
# both of which are initialised below via init_supabase().
from worker.creator_worker import (
    _queue_creators_for_extended_refresh,
    _queue_unsynced_creators,
)

load_secrets()
setup_logging()
logger = logging.getLogger("vv_bootstrap")


def _refresh_creator_freshness_slo(client) -> None:
    response = client.rpc("refresh_creator_freshness_slo").execute()
    if response.data is not True:
        raise RuntimeError("Freshness snapshot was not refreshed")
    logger.info("Creator freshness SLO snapshot refreshed")


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Queue never-synced and stale creators for the creator worker.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument(
        "--priority-batch",
        type=int,
        choices=range(1, 7001),
        default=None,
        metavar="1-7000",
        help="Use the shared priority scheduler instead of the legacy queue passes",
    )
    parser.add_argument(
        "--priority-preview",
        action="store_true",
        help="Preview the shared scheduler without inserting jobs",
    )
    parser.add_argument(
        "--top-100",
        action="store_true",
        help="Prioritize due top-100 creators before the shared scheduler",
    )
    parser.add_argument(
        "--check-recovery-health",
        action="store_true",
        help="Fail after scheduling if incomplete creators are overdue or exhausted",
    )
    parser.add_argument(
        "--unsynced-batch",
        type=int,
        default=500,
        metavar="N",
        help="Max never-synced creators to queue per run (default: 500)",
    )
    parser.add_argument(
        "--stale-days",
        type=int,
        default=7,
        metavar="N",
        help="Queue synced creators not refreshed in this many days (default: 7)",
    )
    parser.add_argument(
        "--no-unsynced",
        action="store_true",
        help="Skip the never-synced pass",
    )
    parser.add_argument(
        "--no-stale",
        action="store_true",
        help="Skip the stale-refresh pass",
    )
    parser.add_argument(
        "--no-invalid",
        action="store_true",
        help="Skip re-queuing previously-synced invalid/failed creators",
    )
    parser.add_argument(
        "--invalid-batch",
        type=int,
        default=50,
        metavar="N",
        help="Max invalid/failed creators to queue (default: 50, reduced to avoid timeouts)",
    )
    parser.add_argument(
        "--no-stats",
        action="store_true",
        help="Skip category and hero stats refresh (Passes 4–5)",
    )
    parser.add_argument(
        "--no-category-stats",
        action="store_true",
        help="Skip the expensive category percentile refresh (Pass 4)",
    )
    parser.add_argument(
        "--no-categories",
        action="store_true",
        help="Skip total_categories recount (Pass 6). Slow (~4s); safe to skip on frequent runs.",
    )
    parser.add_argument(
        "--snapshot-refresh-batch",
        type=int,
        choices=range(41),
        default=0,
        metavar="0-40",
        help="Preview up to 40 enrolled creators needing snapshots (0 disables this pass)",
    )
    parser.add_argument(
        "--snapshot-refresh-apply",
        action="store_true",
        help="Enqueue the snapshot batch instead of previewing it",
    )
    args = parser.parse_args()
    if args.priority_preview and args.priority_batch is None:
        parser.error("--priority-preview requires --priority-batch")
    if args.top_100 and args.priority_batch is None:
        parser.error("--top-100 requires --priority-batch")
    if args.check_recovery_health and args.priority_batch is None:
        parser.error("--check-recovery-health requires --priority-batch")
    if args.priority_preview and args.snapshot_refresh_apply:
        parser.error("--priority-preview cannot apply snapshot refreshes")
    if args.priority_batch is not None and (args.no_unsynced or args.no_stale or args.no_invalid):
        parser.error("--priority-batch cannot be combined with legacy pass switches")
    if args.snapshot_refresh_apply and not args.snapshot_refresh_batch:
        parser.error("--snapshot-refresh-apply requires --snapshot-refresh-batch > 0")
    return args


def _check_recovery_health(client) -> tuple[int, int]:
    """Report and return overdue and exhausted incomplete creator counts."""
    response = client.rpc("get_creator_recovery_health").execute()
    rows = response.data or []
    if not rows or not isinstance(rows[0], dict):
        raise RuntimeError("Recovery health RPC returned no usable row")

    health = rows[0]
    overdue = int(health.get("overdue_incomplete") or 0)
    exhausted = int(health.get("exhausted_partial") or 0)
    oldest = health.get("oldest_incomplete_since")
    logger.info(
        "Recovery health: overdue_incomplete=%d exhausted_partial=%d oldest_incomplete_since=%s",
        overdue,
        exhausted,
        oldest or "none",
    )
    if exhausted:
        logger.error(
            "Recovery health check failed: %d overdue incomplete creator(s), "
            "%d exhausted partial sync(s)",
            overdue,
            exhausted,
        )
    elif overdue:
        logger.warning("Recovery health: %d incomplete creator(s) are overdue", overdue)
    return overdue, exhausted


def main() -> None:
    args = _parse_args()

    logger.info("▶ Creator bootstrap starting")

    client = init_supabase()
    if not client:
        logger.error("❌ Supabase init failed — check env vars")
        sys.exit(1)

    logger.info("✅ Supabase connected")
    total_queued = 0
    incomplete_queued = 0
    overdue_incomplete = 0
    exhausted_partial = 0
    category_refresh_failed = False
    top_scheduler_failed = False
    freshness_refresh_failed = False

    if not args.priority_preview and terminal_creator_auto_archive_enabled():
        archived = archive_permanently_failed_creators()
        if archived:
            logger.info("Archived %d terminally failed creators", archived)

    if args.snapshot_refresh_batch:
        snapshot_dry_run = not args.snapshot_refresh_apply
        try:
            response = client.rpc(
                "enqueue_video_snapshot_refreshes",
                {
                    "p_limit": args.snapshot_refresh_batch,
                    "p_dry_run": snapshot_dry_run,
                    "p_max_queue": 250,
                },
            ).execute()
            snapshot_rows = response.data or []
            logger.info(
                "Snapshot refresh %s: %d creators %s",
                "preview" if snapshot_dry_run else "enqueue",
                len(snapshot_rows),
                [row["creator_id"] for row in snapshot_rows],
            )
            if not snapshot_dry_run:
                total_queued += len(snapshot_rows)
        except Exception:
            logger.exception(
                "Snapshot refresh RPC failed; not retrying an uncertain enqueue outcome"
            )
            raise

    # ── 1. Never-synced creators / shared priority scheduler ─────────────────
    # The legacy pass uses .lt(), which silently excludes NULL last_synced_at
    # values. This was the primary source of the never-synced backlog.
    # Priority mode replaces this and the legacy stale/retry passes with
    # enqueue_creator_syncs, which also applies the shared queue cap.
    if args.priority_batch is not None:
        if args.top_100:
            try:
                top_response = client.rpc(
                    "enqueue_top_creator_syncs", {"p_dry_run": args.priority_preview}
                ).execute()
                rows = top_response.data
                if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
                    raise RuntimeError("Top-100 scheduler returned no usable health row")
                top_health = rows[0]
                counts = ("overdue_48h", "never_synced", "enqueued", "enqueued_incomplete")
                if (
                    any(
                        type(top_health.get(key)) is not int or top_health[key] < 0
                        for key in counts
                    )
                    or top_health["enqueued_incomplete"] > top_health["enqueued"]
                    or top_health.get("dry_run") is not args.priority_preview
                ):
                    raise RuntimeError("Top-100 scheduler returned invalid admission counts")
                logger.info("Top-100 scheduler: %s", top_health)
                if top_health["overdue_48h"] or top_health["never_synced"]:
                    logger.warning(
                        "Top-100 freshness exceeds 48 hours or is unknown: %s", top_health
                    )
                if not args.priority_preview:
                    total_queued += top_health["enqueued"]
                    incomplete_queued += top_health["enqueued_incomplete"]
            except (APIError, httpx.HTTPError, OSError, RuntimeError, ValueError, AttributeError):
                top_scheduler_failed = True
                logger.exception(
                    "Top-100 scheduler failed; the write may have committed. "
                    "Not retrying; continuing ordinary admission"
                )
        response = client.rpc(
            "enqueue_creator_syncs",
            {
                "p_limit": args.priority_batch,
                "p_min_subscribers": 0,
                "p_max_queue": 10000,
                "p_dry_run": args.priority_preview,
            },
        ).execute()
        for bucket in response.data or []:
            logger.info("Shared scheduler: %s", bucket)
            if not args.priority_preview:
                selected = int(bucket["selected"])
                total_queued += selected
                if bucket.get("bucket") == "1_incomplete":
                    incomplete_queued += selected
    elif not args.no_unsynced:
        logger.info(f"── Pass 1: never-synced (batch={args.unsynced_batch})")
        queued = _queue_unsynced_creators(batch_size=args.unsynced_batch, client=client)
        logger.info(f"   Queued: {queued}")
        total_queued += queued
    else:
        logger.info("── Pass 1: never-synced skipped (--no-unsynced)")

    if args.check_recovery_health:
        overdue_incomplete, exhausted_partial = _check_recovery_health(client)

    # ── 2. Stale synced creators ──────────────────────────────────────────────
    if args.priority_batch is not None:
        logger.info("Legacy stale pass replaced by shared scheduler")
    elif not args.no_stale:
        logger.info(f"── Pass 2: stale refresh (>{args.stale_days} days since sync)")
        queued = _queue_creators_for_extended_refresh(
            days_since_last_sync=args.stale_days,
            client=client,
        )
        logger.info(f"   Queued: {queued}")
        total_queued += queued
    else:
        logger.info("── Pass 2: stale refresh skipped (--no-stale)")

    # ── 3. Previously-synced invalid/failed creators ──────────────────────────
    if args.priority_batch is not None:
        logger.info("Legacy retry pass replaced by shared scheduler")
    elif not args.no_invalid:
        logger.info(
            f"── Pass 3: invalid/failed creators (>24 h since last sync, batch={args.invalid_batch})"
        )
        try:
            queued = queue_invalid_creators_for_retry(
                hours_since_last_sync=24, batch_size=args.invalid_batch
            )
            logger.info(f"   Queued: {queued}")
            total_queued += queued
        except Exception as e:
            logger.warning(f"   ⚠️  Pass 3 failed (non-fatal): {e}")
            logger.info("   Continuing with remaining passes...")
    else:
        logger.info("── Pass 3: invalid/failed skipped (--no-invalid)")

    # ── 4. Refresh category box plot stats cache ─────────────────────────────
    if args.priority_preview:
        logger.info("── Maintenance refreshes skipped for read-only priority preview")
    elif not args.no_stats and not args.no_category_stats:
        logger.info("── Pass 4: refreshing category stats cache")
        try:
            refreshed = refresh_category_stats_cache(raise_on_error=True)
            logger.info(f"   Refreshed: {refreshed} categories")
        except Exception:
            category_refresh_failed = True
            logger.exception("Category stats refresh failed; continuing remaining maintenance")
    else:
        reason = "--no-stats" if args.no_stats else "--no-category-stats"
        logger.info("── Pass 4: category stats skipped (%s)", reason)

    # ── 5. Refresh hero stats materialized views ──────────────────────────────
    if args.priority_preview:
        logger.info("── Pass 5: hero stats refresh skipped (read-only preview)")
    elif not args.no_stats:
        logger.info("── Pass 5: refreshing hero stats materialized views")
        result = refresh_hero_stats_cache()
        if result["success"]:
            for view in result["materialized_views"]:
                logger.info(f"   • {view['name']}: {view['rows']} rows, {view['duration_ms']}ms")
        else:
            logger.error(f"   ❌ Hero stats refresh failed: {result['error']}")
    else:
        logger.info("── Pass 5: hero stats skipped (--no-stats)")

    if args.priority_preview:
        logger.info("── Sync coverage refresh skipped (read-only preview)")
    elif not args.no_stats:
        logger.info("── Refreshing creator sync coverage snapshot")
        refresh_creator_sync_coverage(client=client)

    # ── 6. Recount total_categories (slow jsonb scan, run infrequently) ───────
    # Separated from Pass 5 because the jsonb unnest over topic_categories
    # takes ~4s and exceeds PostgREST's statement timeout when bundled with
    # the fast materialized view refreshes. Controlled solely by --no-categories
    # so that --no-stats (which skips Passes 4–5) does not silently disable it.
    if args.priority_preview:
        logger.info("── Pass 6: total_categories recount skipped (read-only preview)")
    elif not args.no_categories:
        logger.info("── Pass 6: recounting total_categories")
        count = refresh_total_categories()
        logger.info(f"   total_categories: {count}")
    else:
        logger.info("── Pass 6: total_categories skipped (--no-categories)")

    if not args.priority_preview and not args.no_stats:
        try:
            _refresh_creator_freshness_slo(client)
        except Exception:
            freshness_refresh_failed = True
            logger.exception("Creator freshness SLO refresh failed; retaining previous snapshot")

    logger.info(f"✅ Bootstrap complete — {total_queued} total creators queued")
    if exhausted_partial:
        raise SystemExit(1)
    if overdue_incomplete and incomplete_queued:
        logger.warning(
            "Recovery health remains overdue, but %d incomplete creator(s) were admitted; "
            "the scheduled worker will process them",
            incomplete_queued,
        )
    elif overdue_incomplete:
        if top_scheduler_failed:
            logger.error(
                "Recovery health check failed: %d incomplete creator(s) are overdue; "
                "ordinary admission made no incomplete progress and the top-100 outcome is unknown",
                overdue_incomplete,
            )
        else:
            logger.error(
                "Recovery health check failed: %d incomplete creator(s) are overdue "
                "and no incomplete jobs were admitted",
                overdue_incomplete,
            )
        raise SystemExit(1)
    if category_refresh_failed or top_scheduler_failed or freshness_refresh_failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
