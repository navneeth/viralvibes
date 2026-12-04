"""
worker/run_one_job.py — Single-job runner, spawned as a subprocess by render_worker.py.

This script processes exactly one creator sync job then exits, giving the
httplib2 C library a completely fresh heap for every job. This is the same
memory isolation guarantee as the original bash respawn loop, implemented in
Python so that render_worker.py (the supervisor) never has to exit.

Usage (internal — called by render_worker.py only):
    python -m worker.run_one_job --job-id <id> --creator-id <uuid> --job-number <n> [--retry-count <n>]

Exit codes:
    0  — handler completed successfully
    1  — unhandled exception before or during job execution
    4  — job failed or timed out
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys

# ── Secrets + logging (must come before any worker import) ───────────────────
from secrets_loader import load_secrets

_env_source = load_secrets()

from db import setup_logging

setup_logging()
logger = logging.getLogger("run_one_job")

# ── Worker internals ──────────────────────────────────────────────────────────
import worker.creator_worker as _cw


# ── Entry point ───────────────────────────────────────────────────────────────


async def main(
    job_id: int,
    creator_id: str,
    job_number: int,
    retry_count: int = 0,
    source: str | None = None,
    job_type: str = "sync_stats",
    input_query: str = "",
) -> bool:
    logger.info(
        "run_one_job starting | job_id=%s creator_id=%s job_number=%d retry_count=%d",
        job_id,
        creator_id,
        job_number,
        retry_count,
    )

    # Initialise Supabase + YouTubeResolver for this process
    await _cw.init()

    try:
        if job_type == "resolve_and_add":
            job = _cw.handle_resolve_and_add_job(
                job_id=job_id,
                input_query=input_query,
                job_number=job_number,
            )
        else:
            if not creator_id:
                raise ValueError("Creator ID is required for a sync job")
            # Retry count comes from the supervisor's latest queue read; the DB
            # remains the source of truth when the handler schedules a retry.
            job = _cw.handle_sync_job(
                job_id=job_id,
                creator_id=creator_id,
                job_number=job_number,
                retry_count=retry_count,
                source=source,
            )
        result = await asyncio.wait_for(
            job,
            timeout=_cw.SYNC_TIMEOUT + 30,
        )
    except asyncio.TimeoutError:
        # A handler may record its own failure, but wait_for cancellation can
        # leave the job processing. Report failure and inspect its state rather
        # than assuming it was retried or treating the timeout as a crash.
        logger.warning(
            "⏱  run_one_job timed out after %ds | job_id=%s; inspect its processing state",
            _cw.SYNC_TIMEOUT + 30,
            job_id,
        )
        return False

    icon = "✅" if result else "⚠️"
    logger.info("%s run_one_job finished | job_id=%s result=%s", icon, job_id, result)

    # Log quota summary (mirrors creator_worker shutdown log)
    logger.info(
        "YouTube API Quota | Used: %d units | Remaining: %d / %d | Consumed: %.2f%%",
        _cw.metrics.youtube_credits_used,
        _cw.metrics.quota_remaining(),
        _cw.YOUTUBE_DAILY_QUOTA,
        _cw.metrics.quota_percentage(),
    )
    return result is True


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Process a single creator sync job")
    parser.add_argument("--job-id", required=True, type=int)
    parser.add_argument("--creator-id", default="")
    parser.add_argument("--job-number", required=True, type=int)
    parser.add_argument("--retry-count", type=int, default=0)
    parser.add_argument("--source", default=None)
    parser.add_argument("--job-type", default="sync_stats")
    parser.add_argument("--input-query", default="")
    args = parser.parse_args()

    try:
        success = asyncio.run(
            main(
                job_id=args.job_id,
                creator_id=args.creator_id,
                job_number=args.job_number,
                retry_count=args.retry_count,
                source=args.source,
                job_type=args.job_type,
                input_query=args.input_query,
            )
        )
        sys.exit(0 if success else 4)
    except Exception:
        logger.exception("run_one_job failed with unhandled exception")
        sys.exit(1)
