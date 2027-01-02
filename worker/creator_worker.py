"""
Creator stats background worker - PRODUCTION READY VERSION

This worker:
1. Polls Supabase creator_sync_jobs table for pending jobs
2. Fetches creator channel stats from YouTube API (using channel_utils)
3. Updates creators table with current stats
4. Handles retries with exponential backoff
5. Runs gracefully with proper error recovery

Key improvements over original:
- Uses YouTubeResolver from channel_utils (single source of truth)
- Better error recovery and retry logic
- Exponential backoff prevents rate limiting
- Non-blocking async operations with timeouts
- Circuit breaker pattern for failing sources
- Comprehensive metrics/observability
- Graceful degradation (optional engagement scoring)
- Memory-efficient batch processing
- Better logging for debugging

Run as: python -m worker.creator_worker
"""

import asyncio
import json as _json
import logging
import math
import os
import re
import signal
import time
import traceback
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Dict, List, Optional
from uuid import UUID

from supabase import Client

# Pre-compiled regex for ISO 8601 duration parsing (e.g. PT1H2M3S)
_ISO8601_DURATION_RE = re.compile(r"^PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?$")

from constants import (
    CREATOR_SYNC_JOBS_TABLE,
    CREATOR_TABLE,
    CREATOR_WORKER_BATCH_SIZE,
    CREATOR_WORKER_MAX_RETRIES,
    CREATOR_WORKER_POLL_INTERVAL,
    CREATOR_WORKER_RETRY_BASE,
    MIN_OUTLIER_AGE_DAYS,
    OUTLIER_METHOD_VERSION,
)
from db import (
    archive_permanently_failed_creators,
    init_supabase,
    mark_creator_sync_completed,
    mark_creator_sync_failed,
    mark_creator_sync_processing,
    queue_creator_sync,
    queue_creator_sync_bulk,
    queue_invalid_creators_for_retry,
    setup_logging,
    supabase_client,
    terminal_creator_auto_archive_enabled,
)
from secrets_loader import load_secrets
from services.channel_utils import (
    YouTubeResolver,
    get_video_category_name,
    is_valid_https_url,
)
from services.contact_extractor import ContactExtractorService
from services.creator_metric_history import (
    creator_metric_history_in_rollout,
    persist_creator_metric_snapshot,
)
from services.monetization_checker import build_monetization_checker_cache
from services.schema_detector import schema_detector
from services.youtube_config import get_creator_worker_api_key
from services.youtube_errors import QuotaExceededException, is_quota_exhausted_error
from utils import normalize_category_name
from validators import ChannelIDValidator

# --- Load environment variables early ---
# Auto-detects runtime: Kaggle → UserSecretsClient, local/CI → dotenv/.env
_env_source = load_secrets()
# logger isn't configured yet at this point; setup_logging() runs below.

# --- Logging setup ---
setup_logging()
logger = logging.getLogger("vv_creator_worker")
logger.info("Secrets loaded via: %s", _env_source)

# --- Config with defaults (frugal operation) ---
POLL_INTERVAL = int(os.getenv("CREATOR_WORKER_POLL_INTERVAL", str(CREATOR_WORKER_POLL_INTERVAL)))
# CRITICAL: Process 1 job per worker run to avoid httplib2 memory corruption
# Each job gets a completely fresh Python process and clean httplib2 state
BATCH_SIZE = 1  # Changed from 15 - prevents memory corruption in httplib2 C library
EXIT_AFTER_JOB = True  # Exit after processing 1 job for complete memory isolation
MAX_RUNTIME = int(os.getenv("CREATOR_WORKER_MAX_RUNTIME", "3600"))
MAX_RETRY_ATTEMPTS = CREATOR_WORKER_MAX_RETRIES
RETRY_BACKOFF_BASE = CREATOR_WORKER_RETRY_BASE
SYNC_TIMEOUT = int(os.getenv("CREATOR_WORKER_SYNC_TIMEOUT", "30"))  # Timeout per sync
MAX_CREATOR_ENGAGEMENT_SCORE = 999.99
MAX_POSTGRES_INTEGER = 2_147_483_647
EMPTY_QUEUE_BACKOFF_BASE = int(
    os.getenv("CREATOR_WORKER_EMPTY_BACKOFF_BASE", "30")
)  # Start at 30s when queue is empty
EMPTY_QUEUE_BACKOFF_MAX = int(os.getenv("CREATOR_WORKER_EMPTY_BACKOFF_MAX", "300"))  # Cap at 5 min


def _external_scheduler_enabled() -> bool:
    """Whether creator job admission is delegated to the bootstrap scheduler."""
    return os.getenv("CREATOR_WORKER_EXTERNAL_SCHEDULER", "").strip().lower() == "true"


# YouTube API quota metering (standard quota is 10,000 units/day).
# Guard against misconfigured or non-positive quotas to avoid divide-by-zero
# and misleading "remaining" / percentage calculations downstream.
_raw_youtube_daily_quota = int(os.getenv("YOUTUBE_DAILY_QUOTA", "10000"))
if _raw_youtube_daily_quota <= 0:
    # Enforce a minimum of 1 unit so downstream code can safely assume a
    # positive daily budget. This effectively disables quota tracking while
    # still keeping metrics/log calculations well-defined.
    logger.warning(
        "YOUTUBE_DAILY_QUOTA is set to %s; it must be a positive integer. "
        "Falling back to 1 to keep quota calculations valid. "
        "This effectively disables quota tracking.",
        _raw_youtube_daily_quota,
    )
    YOUTUBE_DAILY_QUOTA = 1
else:
    YOUTUBE_DAILY_QUOTA = _raw_youtube_daily_quota

YOUTUBE_CREDITS_PER_CHANNEL_FETCH = 1  # channels.list costs 1 unit
YOUTUBE_CREDITS_PER_CATEGORY_FETCH = 2  # playlistItems.list (1) + videos.list (1)
YOUTUBE_CREDITS_PER_RECENT_VIDEO_FETCH = 2  # playlistItems.list + videos.list for uploads
RECENT_VIDEO_SAMPLE_SIZE = 50
RECENT_VIDEO_SNAPSHOT_LIMIT = 12
MAX_STORED_OUTLIERS = 5


class JobStatus(Enum):
    """Job status enumeration."""

    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRY = "retry"


class WorkerOutcome(Enum):
    """Per-process exit outcome, values map directly to shell exit codes.

    Exit codes consumed by the shell loop in creator-worker.yml:
      0 = SUCCESS       — a job was processed
      2 = EMPTY_QUEUE   — no pending jobs found
      3 = QUOTA_EXHAUSTED — YouTube quota hit; loop should stop immediately
        4 = JOB_FAILED    — a job was attempted but did not complete successfully
        5 = QUEUE_ERROR   — repeated queue reads failed
    """

    SUCCESS = 0
    EMPTY_QUEUE = 2
    QUOTA_EXHAUSTED = 3
    JOB_FAILED = 4
    QUEUE_ERROR = 5


_worker_outcome: WorkerOutcome | None = None  # Set before exit; None means queue was empty


class ChannelNotFoundException(Exception):
    """Raised when a successful YouTube response contains no matching channel.

    The worker routes this through bounded sync retries and preserves the
    creator row; a missing result is not treated as authorization to delete data.
    """

    def __init__(self, channel_id: str):
        self.channel_id = channel_id
        super().__init__(f"Channel not found on YouTube: {channel_id}")


@dataclass
class WorkerMetrics:
    """Metrics tracking for worker health."""

    syncs_processed: int = 0
    syncs_partial: int = 0
    syncs_not_written: int = 0
    resolves_processed: int = 0
    syncs_failed: int = 0
    syncs_retried: int = 0
    api_errors: int = 0
    db_errors: int = 0
    timeout_errors: int = 0
    video_intelligence_fetch_errors: int = 0
    video_snapshots_saved: int = 0
    video_snapshot_write_errors: int = 0
    video_snapshot_schema_skips: int = 0
    youtube_credits_used: int = 0  # YouTube API quota units consumed
    start_time: float = 0.0

    def uptime(self) -> float:
        """Return uptime in seconds."""
        return time.time() - self.start_time

    def success_rate(self) -> float:
        """Return success rate percentage."""
        total = self.syncs_processed + self.syncs_failed
        if total == 0:
            return 0.0
        return (self.syncs_processed / total) * 100

    def quota_percentage(self) -> float:
        """Return YouTube API quota consumed as a percentage.

        Returns 0 if quota is 0 or negative (gracefully handles misconfiguration).
        """
        if YOUTUBE_DAILY_QUOTA <= 0:
            return 0.0
        return (self.youtube_credits_used / YOUTUBE_DAILY_QUOTA) * 100

    def quota_remaining(self) -> int:
        """Return remaining YouTube API quota units."""
        return max(0, YOUTUBE_DAILY_QUOTA - self.youtube_credits_used)


# --- Services ---
youtube_resolver: Optional[YouTubeResolver] = None
channel_validator = ChannelIDValidator()
# Note: Thread-safety is now handled internally by YouTubeResolver._execute_async

# --- Worker metrics ---
metrics = WorkerMetrics()

# --- Graceful shutdown event ---
stop_event = asyncio.Event()


def handle_shutdown_signal(sig, frame):
    """Handle shutdown signal gracefully."""
    logger.info(f"Received signal {sig}, initiating graceful shutdown...")
    stop_event.set()


signal.signal(signal.SIGINT, handle_shutdown_signal)
signal.signal(signal.SIGTERM, handle_shutdown_signal)


# =============================================================================
# 🔍 DB Diagnostics — run at startup to show actual state
# =============================================================================


def _diagnose_creator_db_state() -> None:
    """
    Log exact breakdown of the creators table sync state at startup.

    Uses database RPC function get_creator_diagnostic_stats() for single,
    efficient DB-side aggregation with proper indexing. No row transfer.

    Answers (exact):
      - How many creators exist across sync statuses
      - How many have never been synced (last_synced_at IS NULL)
      - How many jobs are pending

    Best-effort diagnostic — worker continues even if this fails or times out.
    """
    if not supabase_client:
        logger.warning("⚠️  Cannot diagnose DB state: Supabase client not available")
        return

    logger.info("=" * 60)
    logger.info("🔍 CREATOR DB STATE DIAGNOSIS")
    logger.info("=" * 60)

    try:
        # Best-effort RPC call — no explicit timeout set on the client; the
        # database-side statement_timeout (configured per role in Supabase) applies.
        # Worker continues normally if this fails for any reason.
        try:
            resp = supabase_client.rpc("get_creator_diagnostic_stats").execute()
        except Exception as rpc_err:
            # Prefer structured error fields (PostgREST APIError exposes .code
            # as the PostgreSQL error code) over fragile substring matching.
            # PostgreSQL error code 57014 = query_canceled (statement timeout).
            pg_code = getattr(rpc_err, "code", None)
            is_timeout = pg_code == "57014" or (
                "57014" in str(rpc_err) or "statement timeout" in str(rpc_err).lower()
            )
            logger.warning(
                "  ⚠️  RPC %s: %s — %s",
                "timed out" if is_timeout else "failed",
                type(rpc_err).__name__,
                rpc_err,
            )
            if is_timeout:
                logger.warning(
                    "  Statement timeout is expected when indexes are missing.\n"
                    "  Run migration 016_creator_diagnostic_stats_rpc.sql to add them.\n"
                    "  Continuing without diagnostics..."
                )
            return

        if not resp.data:
            logger.warning("  ⚠️  RPC returned no data")
            return

        diag = resp.data[0] if isinstance(resp.data, list) else resp.data
        pending_jobs = diag.get("total_pending_jobs", 0) or 0
        never_synced_count = diag.get("never_synced_count", 0) or 0
        raw_breakdown = diag.get("status_breakdown") or {}

        # Supabase may return JSONB fields as a dict or as a JSON string
        # depending on client version — normalise to dict before use.
        if isinstance(raw_breakdown, str):
            try:
                raw_breakdown = _json.loads(raw_breakdown)
            except ValueError:
                logger.warning("  ⚠️  Could not parse status_breakdown JSON: %r", raw_breakdown)
                raw_breakdown = {}
        status_breakdown: dict = raw_breakdown if isinstance(raw_breakdown, dict) else {}

        # Calculate total creators from status breakdown
        total_creators = sum(status_breakdown.values()) if status_breakdown else 0

        logger.info(f"  Total creators in DB: {total_creators:,}")

        if never_synced_count > 0:
            logger.warning(
                f"  ⚠️  {never_synced_count:,} creators with last_synced_at=NULL "
                "— these need bootstrap"
            )

        logger.info("  sync_status breakdown:")
        for status, count in sorted(status_breakdown.items()):
            pct = (count / total_creators * 100) if total_creators > 0 else 0
            flag = ""
            if status == "NULL":
                flag = " ⚠️  NULL status"
            elif status in ("invalid", "failed"):
                flag = " → eligible for retry"
            elif status == "synced":
                flag = " → healthy"
            logger.info(f"    {status}: {count:,} ({pct:.1f}%){flag}")

        logger.info(
            f"  Pending jobs in creator_sync_jobs: {pending_jobs:,}"
            + (
                "\n  ✅ Jobs exist — worker should process them on next poll"
                if pending_jobs > 0
                else "\n  ℹ️  No pending jobs — worker will idle until jobs are created"
            )
        )

    except Exception as e:
        logger.warning(f"  ⚠️  RPC query failed: {e} — skipping diagnostics")
        logger.info(
            "  💡 If this is a statement timeout, run migration 016 to add indexes:\n"
            "     - idx_creators_sync_status\n"
            "     - idx_creators_last_synced_at_null\n"
            "     These indexes are required for efficient diagnostics at 1M+ scale."
        )

    logger.info("=" * 60)


# =============================================================================
# 🔧 Bug fix: queue creators that have NEVER been synced
# =============================================================================


def _filter_creators_with_valid_channel_ids(creators: List[dict], source: str) -> List[dict]:
    valid_creators = [
        creator
        for creator in creators
        if isinstance(creator.get("channel_id"), str)
        and channel_validator.is_valid(creator["channel_id"])
    ]
    invalid_count = len(creators) - len(valid_creators)
    if invalid_count:
        logger.warning(
            "Skipping %d %s creator(s) with invalid channel IDs",
            invalid_count,
            source,
        )
    return valid_creators


def _queue_unsynced_creators(batch_size: int = 100, *, client: Optional[Client] = None) -> int:
    """
    Queue creators that have never been synced (last_synced_at IS NULL).

    BUG FIX: queue_invalid_creators_for_retry uses .lt("last_synced_at", cutoff)
    which in PostgREST silently excludes NULL values. This means creators
    inserted via get_or_create_creator_from_playlist with last_synced_at=NULL
    are never queued for their first sync.

    This function fills that gap by explicitly targeting the NULL case.

    Args:
        batch_size: How many to queue per call (default 100)

    Returns:
        Number of creators newly queued
    """
    if client is None:
        client = supabase_client
    if not client:
        logger.error("Cannot queue unsynced creators: Supabase client is not initialized")
        return 0

    try:
        # Find creators with null last_synced_at that aren't already pending
        response = (
            client.table(CREATOR_TABLE)
            .select("id,channel_id,sync_status")
            .filter("channel_id", "match", r"^UC[a-zA-Z0-9_-]{22}$")
            .is_("last_synced_at", "null")
            .is_("archived_at", "null")
            .limit(batch_size)
            .execute()
        )

        creators = _filter_creators_with_valid_channel_ids(
            response.data or [], "bootstrap_unsynced"
        )
        if not creators:
            logger.debug("  No valid unsynced creators found (last_synced_at IS NULL)")
            return 0

        logger.info(
            f"  Found {len(creators)} creators with last_synced_at=NULL — queuing for first sync"
        )

        creator_ids = [c["id"] for c in creators]
        queued, skipped = queue_creator_sync_bulk(
            creator_ids,
            source="bootstrap_unsynced",
            client=client,
        )

        logger.info(f"  Bootstrap result: {queued} queued, {skipped} skipped (already pending)")
        return queued

    except Exception as e:
        logger.error(f"  ❌ _queue_unsynced_creators failed: {e}")
        return 0


def _queue_creators_for_extended_refresh(
    days_since_last_sync: int = 7,
    *,
    client: Optional[Client] = None,
) -> int:
    """
    Queue creators that haven't been synced in N days (for periodic refresh).

    Unlike queue_invalid_creators_for_retry, this targets 'synced' creators
    to keep data fresh. Runs less frequently (weekly by default).

    Args:
        days_since_last_sync: Re-sync creators older than this many days

    Returns:
        Number of creators queued
    """
    if client is None:
        client = supabase_client
    if not client:
        logger.error("Cannot queue stale creators: Supabase client is not initialized")
        return 0

    try:
        cutoff = (datetime.now(timezone.utc) - timedelta(days=days_since_last_sync)).isoformat()

        response = (
            client.table(CREATOR_TABLE)
            .select("id,channel_id,sync_status,last_synced_at")
            .filter("channel_id", "match", r"^UC[a-zA-Z0-9_-]{22}$")
            .in_("sync_status", ["synced", "synced_partial", "invalid", "failed"])
            .is_("archived_at", "null")
            .lt("last_synced_at", cutoff)
            .limit(100)
            .execute()
        )

        creators = _filter_creators_with_valid_channel_ids(response.data or [], "scheduled_refresh")
        if not creators:
            logger.debug(
                f"  No valid stale creators found (last synced > {days_since_last_sync} days ago)"
            )
            return 0

        logger.info(
            f"  Found {len(creators)} stale creators "
            f"(not synced in {days_since_last_sync}+ days) — queuing for refresh"
        )

        creator_ids = [c["id"] for c in creators]
        queued, skipped = queue_creator_sync_bulk(
            creator_ids,
            source="scheduled_refresh",
            client=client,
        )
        logger.info(f"  Scheduled refresh: {queued} queued, {skipped} already pending")
        return queued

    except Exception as e:
        logger.error(f"  ❌ _queue_creators_for_extended_refresh failed: {e}")
        return 0


# =============================================================================
# 🔧 Fixed pending jobs query (respects retry_at)
# =============================================================================


def _fetch_pending_jobs(
    batch_size: int,
    *,
    creator_ids: Optional[List[str]] = None,
    source: Optional[str] = None,
    raise_on_error: bool = False,
) -> List[Dict]:
    """
    Fetch pending jobs that are ready to be processed.

    BUG FIX: The original query fetched all status=pending rows regardless
    of retry_at. Jobs that failed and are waiting for their backoff window
    would be picked up immediately. Now we only fetch jobs where:
      - status = 'pending'
      - AND (retry_at IS NULL OR retry_at <= now())

    PostgREST doesn't support OR across columns in a single filter, so we
    do two queries and merge — or we rely on the DB having retry_at=NULL
    for fresh jobs (which it does, since retry_at is only set on failure).

    Actually the simplest correct fix: add .or_() to handle both cases.
    """
    if creator_ids == []:
        return []
    if not supabase_client:
        if raise_on_error:
            raise RuntimeError("Supabase client is not initialized")
        return []

    now_iso = datetime.now(timezone.utc).isoformat()

    try:
        # Single query: fresh jobs (next_retry_at IS NULL) OR overdue retry jobs
        # (next_retry_at IS NOT NULL AND next_retry_at <= now()), ordered by
        # top-creator priority and then created_at FIFO.
        #
        # The previous two-query approach had a critical flaw: with batch_size=1,
        # the retry branch was dead code — `if len(fresh_jobs) < 1` is always False
        # when any fresh job exists, so retry-overdue jobs would wait until all
        # ~547k fresh jobs were exhausted (~154 days).
        query = (
            supabase_client.table(CREATOR_SYNC_JOBS_TABLE)
            .select("id,creator_id,source,retry_count,job_type,input_query")
            .eq("status", JobStatus.PENDING.value)
            .or_(f"next_retry_at.is.null,next_retry_at.lte.{now_iso}")
            .order("top_creator_priority", desc=True)
            .order("created_at", desc=False)
            .limit(batch_size)
        )
        if creator_ids is not None:
            query = query.in_("creator_id", creator_ids)
        if source is not None:
            query = query.eq("source", source)
        resp = query.execute()

        all_jobs = resp.data or []

        if all_jobs:
            logger.info(f"  Pending jobs ready: {len(all_jobs)}")
        else:
            logger.debug("  No pending jobs ready for processing right now")

        return all_jobs

    except Exception as e:
        logger.error(f"  ❌ Failed to fetch pending jobs: {e}")
        if raise_on_error:
            raise
        return []


# =============================================================================
# YouTube API helpers (unchanged logic, better logging)
# =============================================================================


async def _fetch_channel_data(channel_id: str) -> Dict:
    if not youtube_resolver:
        raise RuntimeError("YouTube resolver not initialized")

    # Validate format first (offline check)
    if not channel_validator.is_valid(channel_id):
        raise ValueError(f"Invalid channel ID format: {channel_id}")

    logger.debug(f"  Calling YouTube API for channel {channel_id}...")

    try:
        # Get normalized data from YouTubeResolver
        # Note: Thread-safety is handled internally by YouTubeResolver._execute_async
        channel_data = await asyncio.wait_for(
            youtube_resolver.get_channel_data(channel_id), timeout=SYNC_TIMEOUT
        )

        # A successful channels.list response with no matching items is still
        # quota-billed, so count it before handling the not-found result.
        metrics.youtube_credits_used += YOUTUBE_CREDITS_PER_CHANNEL_FETCH

        if channel_data is None:
            # YouTubeResolver returns None specifically when the channel ID is not
            # found on YouTube (distinct from network errors, which raise exceptions).
            # Keep it typed for diagnostics; the common bounded retry path preserves the row.
            raise ChannelNotFoundException(channel_id)

        subs = channel_data.get("current_subscribers", 0)
        views = channel_data.get("current_view_count", 0)
        videos = channel_data.get("current_video_count", 0)
        logger.info(
            f"  YouTube API response for {channel_id}: "
            f"subs={subs:,}, views={views:,}, videos={videos:,}"
        )

        return channel_data

    except asyncio.TimeoutError:
        metrics.timeout_errors += 1
        raise Exception(f"YouTube API timeout after {SYNC_TIMEOUT}s for {channel_id}")
    except Exception as e:
        # Normalize quota errors BEFORE incrementing api_errors or re-raising as-is.
        # Quota-exhausted errors must become QuotaExceededException so the job handler
        # skips the purge path and schedules a retry instead.
        if is_quota_exhausted_error(e):
            logger.error(
                f"  YouTube quota exceeded for {channel_id} — scheduling retry, NOT purging"
            )
            raise QuotaExceededException(channel_id) from e
        metrics.api_errors += 1
        logger.error(f"  YouTube API error for {channel_id}: {e}")
        raise


def _empty_engagement() -> dict:
    """Return a fresh empty engagement payload to prevent shared-mutation bugs."""
    return {
        "engagement_score": 0.0,
        "avg_views_10": None,
        "avg_likes_10": None,
        "avg_comments_10": None,
        "avg_days_between_uploads": None,
    }


def _empty_recent_video_intelligence() -> dict:
    """Return a fresh empty recent-video intelligence payload."""
    return {
        **_empty_engagement(),
        "recent_video_fetch_succeeded": False,
        "recent_upload": None,
        "recent_views_median": None,
        "recent_video_sample_size": 0,
        "outlier_scored_video_count": 0,
        "outlier_method_version": OUTLIER_METHOD_VERSION,
        "outlier_count": 0,
        "outlier_videos": [],
        "primary_category": None,
        "primary_category_id": None,
        "category_distribution": {},
    }


def _recent_video_outlier_fields(video_intel: dict) -> dict:
    if not video_intel.get("recent_video_fetch_succeeded"):
        return {}
    return {
        field: video_intel[field]
        for field in (
            "recent_views_median",
            "recent_video_sample_size",
            "outlier_scored_video_count",
            "outlier_method_version",
            "outlier_count",
            "outlier_videos",
        )
    }


def _discard_failed_recent_video_fields(payload: dict, video_intel: dict) -> None:
    if video_intel.get("recent_video_fetch_succeeded"):
        return
    for field in (
        "quality_grade",
        "engagement_score",
        "recent_upload",
        "avg_views_10",
        "avg_likes_10",
        "avg_comments_10",
        "avg_days_between_uploads",
    ):
        payload.pop(field, None)


def _preserve_cached_recent_upload_fields(video_intel: dict, creator: dict) -> dict:
    """Keep cached fields when a recent sample cannot provide replacements."""
    preserved = dict(video_intel)
    fetch_succeeded = bool(video_intel.get("recent_video_fetch_succeeded"))
    sample_size = int(video_intel.get("recent_video_sample_size") or 0)

    if fetch_succeeded and sample_size == 0:
        return preserved

    recent_upload = video_intel.get("recent_upload")
    if not (recent_upload and recent_upload.get("published_at")):
        if creator.get("recent_upload") is not None:
            preserved["recent_upload"] = creator["recent_upload"]

    if (
        video_intel.get("avg_days_between_uploads") is None
        and creator.get("avg_days_between_uploads") is not None
    ):
        preserved["avg_days_between_uploads"] = creator["avg_days_between_uploads"]

    return preserved


_CREATOR_STATE_REQUIRED_COLUMNS = (
    "channel_id",
    "channel_name",
    "primary_category",
    "current_subscribers",
    "current_view_count",
    "current_video_count",
    "prev_subscribers",
    "prev_view_count",
    "prev_video_count",
    "prev_snapshot_at",
)
_CREATOR_STATE_OPTIONAL_COLUMNS = (
    "recent_upload",
    "avg_days_between_uploads",
    "recent_videos_requested_at",
)


def _creator_state_select_columns(available_columns: set[str] | None) -> str:
    """Optimistically select enrollment and include upload fields when available."""
    columns = list(_CREATOR_STATE_REQUIRED_COLUMNS)
    if available_columns:
        columns.extend(
            column
            for column in _CREATOR_STATE_OPTIONAL_COLUMNS
            if column in available_columns or column == "recent_videos_requested_at"
        )
    else:
        columns.append("recent_videos_requested_at")
    return ",".join(columns)


def _is_missing_optional_creator_column_error(error: Exception) -> str | None:
    code = str(getattr(error, "code", ""))
    message = str(error).lower()
    if code not in {"42703", "PGRST204"}:
        return None
    return next(
        (column for column in _CREATOR_STATE_OPTIONAL_COLUMNS if column in message),
        None,
    )


def _fetch_creator_state(creator_id: str) -> dict:
    """Fetch creator state while retaining columns unaffected by schema-cache lag."""
    client = supabase_client
    available_columns = schema_detector.available_columns
    selected_columns = _creator_state_select_columns(available_columns).split(",")
    enrollment_column_missing = False

    while True:
        query = client.table(CREATOR_TABLE).select(",".join(selected_columns)).eq("id", creator_id)
        try:
            response = query.execute()
            creator = response.data[0] if response.data else {}
            if not creator:
                return creator

            if enrollment_column_missing:
                try:
                    enrollment = client.rpc(
                        "creator_video_snapshot_is_enrolled",
                        {"p_creator_id": creator_id},
                    ).execute()
                except Exception as error:
                    if (
                        available_columns is None
                        or "recent_videos_requested_at" in available_columns
                    ):
                        raise RuntimeError(
                            "Could not determine creator video snapshot enrollment"
                        ) from error
                    creator["_snapshot_enrolled"] = False
                else:
                    if not isinstance(enrollment.data, bool):
                        raise RuntimeError("Could not determine creator video snapshot enrollment")
                    creator["_snapshot_enrolled"] = enrollment.data
                creator["_snapshot_enrollment_known"] = True
            else:
                creator["_snapshot_enrolled"] = (
                    creator.get("recent_videos_requested_at") is not None
                )
                creator["_snapshot_enrollment_known"] = True
            return creator
        except Exception as error:
            missing_column = _is_missing_optional_creator_column_error(error)
            if missing_column not in selected_columns:
                raise
            logger.warning(
                "Optional creator column %s is missing from the PostgREST schema cache; "
                "retrying without that column",
                missing_column,
            )
            selected_columns.remove(missing_column)
            if missing_column == "recent_videos_requested_at":
                enrollment_column_missing = True


def _empty_recent_video_intelligence_success() -> dict:
    """Represent a successful fetch that found no accessible uploads."""
    result = _empty_recent_video_intelligence()
    result["recent_video_fetch_succeeded"] = True
    return result


def _safe_int(value, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _build_recent_video_snapshot(video_items: list[dict]) -> list[dict]:
    """Normalize a bounded metadata-only snapshot from an existing API response."""

    def optional_count(value):
        if value is None or isinstance(value, bool):
            return None
        try:
            count = int(value)
        except (TypeError, ValueError, OverflowError):
            return None
        return count if count >= 0 else None

    rows = {}
    for item in video_items:
        video_id = item.get("id")
        if (
            not isinstance(video_id, str)
            or len(video_id) != 11
            or not all(
                character.isascii() and (character.isalnum() or character in "_-")
                for character in video_id
            )
        ):
            continue
        snippet = item.get("snippet") or {}
        try:
            published_at = datetime.fromisoformat(
                snippet.get("publishedAt", "").replace("Z", "+00:00")
            )
        except (AttributeError, TypeError, ValueError):
            continue
        if published_at.tzinfo is None:
            published_at = published_at.replace(tzinfo=timezone.utc)
        published_at = published_at.astimezone(timezone.utc)
        stats = item.get("statistics") or {}
        duration = (item.get("contentDetails") or {}).get("duration")
        rows[video_id] = {
            "video_id": video_id,
            "title": str(snippet.get("title") or "Untitled").strip()[:500] or "Untitled",
            "published_at": published_at.isoformat(timespec="microseconds"),
            "duration_sec": (
                _parse_iso8601_duration(duration)
                if isinstance(duration, str) and _ISO8601_DURATION_RE.fullmatch(duration)
                else None
            ),
            "view_count": optional_count(stats.get("viewCount")),
            "like_count": optional_count(stats.get("likeCount")),
            "comment_count": optional_count(stats.get("commentCount")),
        }
    return sorted(
        rows.values(), key=lambda row: (row["published_at"], row["video_id"]), reverse=True
    )[:RECENT_VIDEO_SNAPSHOT_LIMIT]


def _recent_video_snapshot_allowlist() -> set[str]:
    """Return normalized explicit pilot UUIDs from the worker environment."""
    configured = os.environ.get("CREATOR_RECENT_VIDEO_ALLOWLIST", "")
    if not configured.strip():
        return set()
    allowed_ids = set()
    for value in configured.split(","):
        if not value.strip():
            continue
        try:
            allowed_ids.add(str(UUID(value.strip())))
        except ValueError:
            logger.warning("Ignoring invalid UUID in CREATOR_RECENT_VIDEO_ALLOWLIST")
    return allowed_ids


def _recent_video_snapshot_enabled(creator_id: str) -> bool:
    """Enable collection only for explicit creator UUIDs; an empty list disables it."""
    try:
        normalized_id = str(UUID(str(creator_id)))
    except (TypeError, ValueError, AttributeError):
        return False
    return normalized_id in _recent_video_snapshot_allowlist()


def get_recent_video_snapshot_health(*, as_of: datetime | None = None) -> dict | None:
    """Inspect a bounded manual or demand cohort; never enqueue or modify data."""
    configured_ids = sorted(_recent_video_snapshot_allowlist())
    demand_scope = not configured_ids and "recent_videos_requested_at" in (
        schema_detector.available_columns or set()
    )
    if not configured_ids and not demand_scope:
        return None
    columns = {"recent_videos", "recent_videos_fetched_at"}
    if not columns.issubset(schema_detector.available_columns or set()):
        logger.warning("Video snapshot health unavailable: migration 087 columns not detected")
        return None
    selected_ids = configured_ids[:25]
    try:
        query = supabase_client.table(CREATOR_TABLE).select(
            "id,recent_videos,recent_videos_fetched_at"
        )
        if demand_scope:
            response = (
                query.not_.is_("recent_videos_requested_at", "null")
                .order("recent_videos_requested_at", desc=True)
                .limit(26)
                .execute()
            )
            selected_ids = [row["id"] for row in (response.data or [])[:25]]
        else:
            response = query.in_("id", selected_ids).limit(25).execute()
        rows = {row["id"]: row for row in (response.data or []) if row.get("id") in selected_ids}
        now = as_of or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        health = {
            "configured": len(configured_ids),
            "inspected": len(selected_ids),
            "not_inspected": len(configured_ids) - len(selected_ids),
            "missing_or_inaccessible": len(selected_ids) - len(rows),
            "uncollected": 0,
            "empty": 0,
            "populated": 0,
            "stale": 0,
            "invalid": 0,
            "cached_videos": 0,
        }
        if demand_scope:
            health.update(
                {
                    "scope": "recent_demand",
                    "configured": None,
                    "not_inspected": None,
                    "missing_or_inaccessible": None,
                    "has_more": len(response.data or []) > 25,
                }
            )
        for row in rows.values():
            snapshot = row.get("recent_videos")
            fetched_at = row.get("recent_videos_fetched_at")
            if snapshot is None and fetched_at is None:
                health["uncollected"] += 1
                continue
            if (
                not isinstance(snapshot, list)
                or len(snapshot) > RECENT_VIDEO_SNAPSHOT_LIMIT
                or any(
                    not isinstance(video, dict)
                    or not isinstance(video.get("video_id"), str)
                    or not re.fullmatch(r"[A-Za-z0-9_-]{11}", video["video_id"])
                    for video in snapshot
                )
            ):
                health["invalid"] += 1
                continue
            try:
                fetched = datetime.fromisoformat(fetched_at.replace("Z", "+00:00"))
                if fetched.tzinfo is None:
                    fetched = fetched.replace(tzinfo=timezone.utc)
                if fetched > now:
                    raise ValueError("Future snapshot timestamp")
            except (AttributeError, TypeError, ValueError):
                health["invalid"] += 1
                continue
            health["populated" if snapshot else "empty"] += 1
            health["cached_videos"] += len(snapshot)
            if (now - fetched).total_seconds() >= 7 * 86400:
                health["stale"] += 1
        return health
    except Exception as error:
        logger.warning("Video snapshot health read failed: %s", error)
        return None


def _persist_recent_video_snapshot(
    creator_id: str, video_intel: dict, snapshot_started_at: datetime, *, enrolled: bool = False
) -> bool:
    """Write optional video metadata without affecting core sync success."""
    if not enrolled and not _recent_video_snapshot_enabled(creator_id):
        return False
    if not video_intel.get("recent_video_fetch_succeeded") or "recent_videos" not in video_intel:
        video_intel["recent_video_snapshot_failed"] = True
        return False
    columns = {"recent_videos", "recent_videos_fetched_at"}
    if not columns.issubset(schema_detector.available_columns or set()):
        metrics.video_snapshot_schema_skips += 1
        video_intel["recent_video_snapshot_failed"] = True
        logger.warning("Recent-video snapshot skipped: migration 087 columns are unavailable")
        return False
    try:
        snapshot_iso = snapshot_started_at.isoformat()
        response = (
            supabase_client.table(CREATOR_TABLE)
            .update(
                {
                    "recent_videos": video_intel["recent_videos"],
                    "recent_videos_fetched_at": snapshot_iso,
                }
            )
            .eq("id", creator_id)
            .or_(f"recent_videos_fetched_at.is.null,recent_videos_fetched_at.lt.{snapshot_iso}")
            .execute()
        )
        if response.data:
            metrics.video_snapshots_saved += 1
            logger.info("Recent-video snapshot saved for creator %s", creator_id)
        else:
            logger.debug("Recent-video snapshot unchanged: creator missing or newer data stored")
        return bool(response.data)
    except Exception as error:
        metrics.video_snapshot_write_errors += 1
        video_intel["recent_video_snapshot_failed"] = True
        logger.warning("Recent-video snapshot write failed for %s: %s", creator_id, error)
        return False


def _record_video_snapshot_refresh_failure(job_id: int, source: str | None) -> None:
    """Persist optional snapshot failure state without failing the core sync."""
    if source != "video_snapshot_refresh":
        return
    try:
        response = (
            supabase_client.table(CREATOR_SYNC_JOBS_TABLE)
            .update({"snapshot_failed_at": datetime.now(timezone.utc).isoformat()})
            .eq("id", job_id)
            .eq("source", "video_snapshot_refresh")
            .execute()
        )
        if not response.data:
            logger.warning("Could not record snapshot refresh failure for job %s", job_id)
    except Exception as error:
        logger.warning("Could not record snapshot refresh failure for job %s: %s", job_id, error)


def _pick_thumbnail(thumbnails: dict) -> str:
    thumbnails = thumbnails or {}
    for key in ("maxres", "standard", "high", "medium", "default"):
        url = (thumbnails.get(key) or {}).get("url")
        if url:
            return url
    return ""


def _median_int(values: list[int]) -> int | None:
    if not values:
        return None
    ordered = sorted(values)
    mid = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[mid]
    return round((ordered[mid - 1] + ordered[mid]) / 2)


def _weighted_median(values: list[tuple[float, float]]) -> float | None:
    """Return the weighted median for (value, positive_weight) pairs."""
    usable = sorted((value, weight) for value, weight in values if weight > 0)
    if not usable:
        return None

    midpoint = sum(weight for _, weight in usable) / 2
    cumulative = 0.0
    for value, weight in usable:
        cumulative += weight
        if cumulative >= midpoint:
            return value
    return usable[-1][0]


def _weighted_percentile(value: float, distribution: list[tuple[float, float]]) -> float | None:
    """Return the weighted mid-rank percentile for a value in a distribution."""
    total_weight = sum(weight for _, weight in distribution if weight > 0)
    if total_weight <= 0:
        return None

    less_weight = sum(weight for sample, weight in distribution if weight > 0 and sample < value)
    equal_weight = sum(weight for sample, weight in distribution if weight > 0 and sample == value)
    return 100 * (less_weight + equal_weight / 2) / total_weight


def _build_recent_video_intelligence(
    playlist_items: list[dict],
    video_items: list[dict],
    *,
    as_of: datetime | None = None,
) -> dict:
    """Build recent performance, latest upload, category, and breakout signals.

    A breakout is ranked by the weighted empirical percentile of log lifetime
    views/day among earlier uploads. Duration similarity affects peer weights;
    the candidate is excluded, and the median (P50) is the natural baseline.
    """
    if not video_items:
        return _empty_recent_video_intelligence()

    sampled_at = as_of or datetime.now(timezone.utc)
    if sampled_at.tzinfo is None:
        sampled_at = sampled_at.replace(tzinfo=timezone.utc)
    sampled_at = sampled_at.astimezone(timezone.utc)

    video_order = [
        item.get("contentDetails", {}).get("videoId")
        for item in playlist_items
        if item.get("contentDetails", {}).get("videoId")
    ]
    rank_by_id = {video_id: idx for idx, video_id in enumerate(video_order)}
    video_items = sorted(
        video_items,
        key=lambda item: rank_by_id.get(item.get("id"), len(rank_by_id)),
    )

    rows: list[dict] = []
    engagement_scores: list[float] = []
    category_counts: dict[str, int] = {}
    published_dates: list[datetime] = []

    for item in video_items:
        video_id = item.get("id")
        if not video_id:
            continue
        snippet = item.get("snippet", {}) or {}
        stats = item.get("statistics", {}) or {}
        content_details = item.get("contentDetails", {}) or {}

        views = _safe_int(stats.get("viewCount"))
        likes = _safe_int(stats.get("likeCount"))
        comments = _safe_int(stats.get("commentCount"))
        duration_sec = _parse_iso8601_duration(content_details.get("duration", "PT0S"))
        published_at = snippet.get("publishedAt") or ""
        published_dt = None
        category_id = snippet.get("categoryId")
        if category_id:
            category_counts[category_id] = category_counts.get(category_id, 0) + 1
        if published_at:
            try:
                published_dt = datetime.fromisoformat(published_at.replace("Z", "+00:00"))
                if published_dt.tzinfo is None:
                    published_dt = published_dt.replace(tzinfo=timezone.utc)
                published_dt = published_dt.astimezone(timezone.utc)
                published_dates.append(published_dt)
            except (TypeError, ValueError):
                pass
        if views > 0:
            engagement_scores.append((likes + comments) / views * 100)

        rows.append(
            {
                "video_id": video_id,
                "title": snippet.get("title") or "Untitled",
                "thumbnail_url": _pick_thumbnail(snippet.get("thumbnails") or {}),
                "published_at": published_at,
                "view_count": views,
                "like_count": likes,
                "comment_count": comments,
                "duration_sec": duration_sec,
                "is_short": duration_sec > 0 and duration_sec <= 60,
                "category_id": category_id,
                "_published_at_dt": published_dt,
            }
        )

    if not rows:
        return _empty_recent_video_intelligence()

    recent_10 = rows[:10]
    view_counts = [row["view_count"] for row in rows if row["view_count"] > 0]
    median_views = _median_int(view_counts)

    # Normalize cumulative views by video age, then compare to other uploads
    # weighted smoothly by duration similarity. Each video's baseline excludes
    # that candidate, and there is no configurable multiplier threshold.
    rates: dict[str, float] = {}
    for row in rows:
        published_dt = row["_published_at_dt"]
        if published_dt is None or row["view_count"] <= 0:
            continue
        age_days = (sampled_at - published_dt).total_seconds() / 86_400
        if age_days >= MIN_OUTLIER_AGE_DAYS:
            rates[row["video_id"]] = row["view_count"] / age_days

    outliers = []
    scored_video_count = 0
    for candidate in rows:
        observed_rate = rates.get(candidate["video_id"])
        candidate_published_at = candidate["_published_at_dt"]
        if observed_rate is None or candidate_published_at is None:
            continue

        candidate_duration = candidate["duration_sec"]
        log_rate = math.log(observed_rate)
        comparisons: list[tuple[float, float]] = []
        for peer in rows:
            peer_published_at = peer["_published_at_dt"]
            if peer_published_at is None or peer_published_at >= candidate_published_at:
                continue
            peer_rate = rates.get(peer["video_id"])
            if peer_rate is None:
                continue

            peer_duration = peer["duration_sec"]
            if candidate_duration > 0 and peer_duration > 0:
                duration_distance = abs(math.log(candidate_duration / peer_duration))
                weight = 1 / (1 + duration_distance)
            else:
                weight = 1.0
            comparisons.append((math.log(peer_rate), weight))

        expected_log_rate = _weighted_median(comparisons)
        percentile = _weighted_percentile(log_rate, comparisons)
        if expected_log_rate is None or percentile is None:
            continue
        scored_video_count += 1

        expected_rate = math.exp(expected_log_rate)
        multiplier = math.exp(log_rate - expected_log_rate)
        if percentile <= 50:
            continue

        outliers.append(
            {
                "video_id": candidate["video_id"],
                "title": candidate["title"],
                "thumbnail_url": candidate["thumbnail_url"],
                "published_at": candidate["published_at"],
                "view_count": candidate["view_count"],
                "like_count": candidate["like_count"],
                "outlier_percentile": round(percentile, 1),
                "view_multiplier": round(multiplier, 2),
                "observed_views_per_day": round(observed_rate, 1),
                "expected_views_per_day": round(expected_rate, 1),
                "comparison_sample_size": len(comparisons),
                "duration_sec": candidate_duration,
                "is_short": candidate["is_short"],
                "method_version": OUTLIER_METHOD_VERSION,
            }
        )
    outliers.sort(key=lambda row: (row["outlier_percentile"], row["view_multiplier"]), reverse=True)

    avg_days: float | None = None
    if len(published_dates) >= 2:
        sorted_dates = sorted(published_dates, reverse=True)
        gaps = [
            (sorted_dates[i] - sorted_dates[i + 1]).total_seconds() / 86400
            for i in range(len(sorted_dates) - 1)
        ]
        avg_days = round(sum(gaps) / len(gaps), 2)

    name_distribution = {
        get_video_category_name(cat_id): count for cat_id, count in category_counts.items()
    }
    dominant_id = max(category_counts, key=category_counts.__getitem__) if category_counts else None
    dominant_name = get_video_category_name(dominant_id) if dominant_id else None

    return {
        "engagement_score": (
            sum(engagement_scores) / len(engagement_scores) if engagement_scores else 0.0
        ),
        "avg_views_10": (
            round(sum(row["view_count"] for row in recent_10) / len(recent_10))
            if recent_10
            else None
        ),
        "avg_likes_10": (
            round(sum(row["like_count"] for row in recent_10) / len(recent_10))
            if recent_10
            else None
        ),
        "avg_comments_10": (
            round(sum(row["comment_count"] for row in recent_10) / len(recent_10))
            if recent_10
            else None
        ),
        "avg_days_between_uploads": avg_days,
        "recent_upload": (
            {
                "video_id": rows[0]["video_id"],
                "title": rows[0]["title"],
                "thumbnail_url": rows[0]["thumbnail_url"],
                "published_at": rows[0]["published_at"],
                "view_count": rows[0]["view_count"],
                "duration_sec": rows[0]["duration_sec"],
                "is_short": rows[0]["is_short"],
            }
            if rows
            else None
        ),
        "recent_views_median": median_views,
        "recent_video_sample_size": len(rows),
        "outlier_scored_video_count": scored_video_count,
        "outlier_method_version": OUTLIER_METHOD_VERSION,
        "outlier_count": len(outliers),
        "outlier_videos": outliers[:MAX_STORED_OUTLIERS],
        "primary_category": dominant_name,
        "primary_category_id": dominant_id,
        "category_distribution": name_distribution,
    }


def _recent_uploads_90d_signal(
    playlist_items: list[dict], checked_at: datetime
) -> dict[str, int | str]:
    """Count the threshold-relevant recent uploads, capped at three or more."""
    cutoff = checked_at - timedelta(days=90)
    count = 0
    for item in playlist_items:
        content_details = item.get("contentDetails") or {}
        snippet = item.get("snippet") or {}
        published = content_details.get("videoPublishedAt") or snippet.get("publishedAt")
        if not isinstance(published, str) or not published:
            continue
        try:
            published_at = datetime.fromisoformat(published.replace("Z", "+00:00"))
        except (TypeError, ValueError):
            continue
        if published_at.tzinfo is None:
            published_at = published_at.replace(tzinfo=timezone.utc)
        if cutoff <= published_at <= checked_at:
            count += 1
    return {
        "recent_uploads_90d_count": min(count, 3),
        "recent_uploads_90d_checked_at": checked_at.isoformat(),
    }


async def _fetch_recent_video_intelligence(
    channel_id: str,
    uploads_playlist_id: str | None = None,
    sample_size: int = RECENT_VIDEO_SAMPLE_SIZE,
    *,
    include_snapshot: bool = False,
) -> dict:
    """
    Fetch recent uploads once and derive all creator-level video intelligence.

    API cost: 2 quota units:
      - playlistItems.list(part=contentDetails, maxResults<=50)
      - videos.list(part=statistics,snippet,contentDetails)
    """
    if not youtube_resolver:
        return _empty_recent_video_intelligence()

    quota_spent = 0
    try:
        capped_sample = max(1, min(sample_size, RECENT_VIDEO_SAMPLE_SIZE))
        playlist_id = uploads_playlist_id or (
            "UU" + channel_id[2:] if channel_id.startswith("UC") else ""
        )
        if not playlist_id:
            return _empty_recent_video_intelligence()

        youtube_resolver._reset_client()
        youtube = youtube_resolver._get_youtube_client()

        try:
            playlist_response = await asyncio.wait_for(
                youtube_resolver._execute_async(
                    youtube.playlistItems().list(
                        part="contentDetails",
                        playlistId=playlist_id,
                        maxResults=capped_sample,
                    )
                ),
                timeout=10,
            )
            quota_spent += 1
        except Exception as e:
            logger.debug(f"[RecentVideos] playlistItems failed for {channel_id}: {e}")
            return _empty_recent_video_intelligence()

        playlist_items = playlist_response.get("items")
        if not isinstance(playlist_items, list):
            logger.warning("[RecentVideos] playlist response missing items for %s", channel_id)
            return _empty_recent_video_intelligence()
        checked_at = datetime.now(timezone.utc)
        recent_upload_signal = _recent_uploads_90d_signal(playlist_items, checked_at)
        video_ids = [
            item.get("contentDetails", {}).get("videoId")
            for item in playlist_items
            if item.get("contentDetails", {}).get("videoId")
        ]
        if not video_ids:
            if playlist_items:
                logger.warning(
                    "[RecentVideos] playlist response has no video IDs for %s", channel_id
                )
                return _empty_recent_video_intelligence()
            result = _empty_recent_video_intelligence_success()
            result.update(recent_upload_signal)
            if include_snapshot and playlist_response.get("items") == []:
                result["recent_videos"] = []
            return result

        try:
            videos_response = await asyncio.wait_for(
                youtube_resolver._execute_async(
                    youtube.videos().list(
                        part="statistics,snippet,contentDetails",
                        id=",".join(video_ids),
                    )
                ),
                timeout=10,
            )
            quota_spent += 1
        except Exception as e:
            logger.debug(f"[RecentVideos] videos.list failed for {channel_id}: {e}")
            result = _empty_recent_video_intelligence()
            result.update(recent_upload_signal)
            return result

        video_items = videos_response.get("items")
        if not isinstance(video_items, list):
            logger.warning("[RecentVideos] video response missing items for %s", channel_id)
            result = _empty_recent_video_intelligence()
            result.update(recent_upload_signal)
            return result

        result = _build_recent_video_intelligence(playlist_items, video_items)
        result.update(recent_upload_signal)
        if video_items and not result.get("recent_video_sample_size"):
            logger.warning("[RecentVideos] video response has no valid videos for %s", channel_id)
            return result
        result["recent_video_fetch_succeeded"] = True
        if include_snapshot:
            try:
                snapshot = _build_recent_video_snapshot(video_items)
                if snapshot or not video_items:
                    result["recent_videos"] = snapshot
                else:
                    result["recent_video_snapshot_failed"] = True
                    logger.warning("Recent-video snapshot skipped: no valid metadata rows")
            except Exception as error:
                result["recent_video_snapshot_failed"] = True
                logger.warning("Recent-video snapshot normalization failed: %s", error)
        logger.debug(
            "[RecentVideos] %s: sample=%s median=%s outliers=%s avg_views_10=%s",
            channel_id,
            result["recent_video_sample_size"],
            result["recent_views_median"],
            result["outlier_count"],
            result["avg_views_10"],
        )
        return result
    except Exception as e:
        logger.debug(f"[RecentVideos] Unexpected error for {channel_id}: {e}")
        return _empty_recent_video_intelligence()
    finally:
        metrics.youtube_credits_used += quota_spent


async def _fetch_recent_performance_stats(channel_id: str) -> dict:
    """
    Fetch recent video stats and derive engagement + performance metrics.

    Returns a fresh dict on every call (never raises) — all keys always present:
      engagement_score          float   — avg (likes + comments) / views * 100
      avg_views_10              int     — mean view count across last ≤10 videos
      avg_likes_10              int     — mean like count
      avg_comments_10           int     — mean comment count
      avg_days_between_uploads  float   — mean gap in days between uploads (None < 2 videos)

    Zero additional quota cost versus the previous single-float implementation:
      - playlistItems.list already fetched contentDetails (videoPublishedAt is included)
      - videos.list statistics batch is unchanged
    """
    try:
        if not youtube_resolver:
            return _empty_engagement()

        # Thread-safety is handled internally by YouTubeResolver._execute_async
        youtube = youtube_resolver._get_youtube_client()
        # Convert channel ID to uploads playlist ID: UC... → UU...
        uploads_playlist_id = "UU" + channel_id[2:]

        logger.debug(f"Calculating engagement for {channel_id}")

        # Fetch last 10 videos — contentDetails includes videoPublishedAt
        try:
            playlist_response = await asyncio.wait_for(
                asyncio.get_event_loop().run_in_executor(
                    None,
                    lambda: (
                        youtube.playlistItems()
                        .list(
                            part="contentDetails",
                            playlistId=uploads_playlist_id,
                            maxResults=10,
                        )
                        .execute()
                    ),
                ),
                timeout=5,  # Short timeout for optional data
            )
        except Exception as e:
            logger.debug(f"  Could not fetch uploads playlist for {channel_id}: {e}")
            return _empty_engagement()

        items = playlist_response.get("items", [])
        if not items:
            return _empty_engagement()

        video_ids = [item["contentDetails"]["videoId"] for item in items]

        # Collect publish dates for cadence calculation (already in contentDetails)
        published_dates: list[datetime] = []
        for item in items:
            raw_date = item.get("contentDetails", {}).get("videoPublishedAt")
            if raw_date:
                try:
                    published_dates.append(datetime.fromisoformat(raw_date))
                except ValueError:
                    pass

        # Fetch video stats
        try:
            stats_response = await asyncio.wait_for(
                asyncio.get_event_loop().run_in_executor(
                    None,
                    lambda: (
                        youtube.videos().list(part="statistics", id=",".join(video_ids)).execute()
                    ),
                ),
                timeout=5,
            )
        except Exception as e:
            logger.debug(f"  Could not fetch video stats for {channel_id}: {e}")
            return _empty_engagement()

        # Accumulate per-video stats
        engagement_scores: list[float] = []
        all_views: list[int] = []
        all_likes: list[int] = []
        all_comments: list[int] = []

        for video in stats_response.get("items", []):
            stats = video.get("statistics", {})
            views = int(stats.get("viewCount", 0) or 0)
            likes = int(stats.get("likeCount", 0) or 0)
            comments = int(stats.get("commentCount", 0) or 0)

            all_views.append(views)
            all_likes.append(likes)
            all_comments.append(comments)

            if views > 0:
                rate = (likes + comments) / views * 100
                engagement_scores.append(rate)

        if not engagement_scores:
            return _empty_engagement()

        avg_engagement = sum(engagement_scores) / len(engagement_scores)

        # Compute average days between uploads from publish dates (most-recent first)
        avg_days: float | None = None
        if len(published_dates) >= 2:
            sorted_dates = sorted(published_dates, reverse=True)
            gaps = [
                (sorted_dates[i] - sorted_dates[i + 1]).total_seconds() / 86400
                for i in range(len(sorted_dates) - 1)
            ]
            avg_days = round(sum(gaps) / len(gaps), 2)

        n = len(all_views)
        result = {
            "engagement_score": avg_engagement,
            "avg_views_10": round(sum(all_views) / n) if n else None,
            "avg_likes_10": round(sum(all_likes) / n) if n else None,
            "avg_comments_10": round(sum(all_comments) / n) if n else None,
            "avg_days_between_uploads": avg_days,
        }
        logger.debug(
            f"[Engagement] {channel_id}: {avg_engagement:.2f}% "
            f"avg_views={result['avg_views_10']:,} "
            f"cadence={avg_days}d "
            f"(from {len(engagement_scores)} videos)"
        )
        return result

    except Exception as e:
        # Silently return defaults — engagement is optional
        logger.debug(f"Engagement calculation failed for {channel_id}: {e}")
        return _empty_engagement()


async def _fetch_recent_upload(channel_id: str) -> dict | None:
    """
    Fetch the most recently published video for a channel.

    Costs 2 quota units (1 for playlistItems.list + 1 for videos.list).
    Returns None gracefully on any error so the sync is never blocked.

    Args:
        channel_id: YouTube channel ID (UC…)

    Returns:
        Dict with keys: video_id, title, thumbnail_url, published_at,
        view_count, duration_sec, is_short.
        None on error or when the channel has no uploads.
    """
    try:
        if not youtube_resolver:
            return None

        youtube = youtube_resolver._get_youtube_client()
        uploads_playlist_id = "UU" + channel_id[2:]

        # 1 quota unit — get the most recent item
        try:
            pl_resp = await asyncio.wait_for(
                asyncio.get_event_loop().run_in_executor(
                    None,
                    lambda: (
                        youtube.playlistItems()
                        .list(
                            part="contentDetails,snippet",
                            playlistId=uploads_playlist_id,
                            maxResults=1,
                        )
                        .execute()
                    ),
                ),
                timeout=5,
            )
        except Exception as e:
            logger.debug(f"[RecentUpload] playlistItems failed for {channel_id}: {e}")
            return None

        items = pl_resp.get("items", [])
        if not items:
            return None

        item = items[0]
        video_id = item["contentDetails"]["videoId"]
        snippet = item.get("snippet", {})
        published_at = snippet.get("publishedAt", "")
        title = snippet.get("title", "")
        thumbnail_url = (
            (snippet.get("thumbnails") or {}).get("medium", {}).get("url")
            or (snippet.get("thumbnails") or {}).get("default", {}).get("url")
            or ""
        )

        # 1 quota unit — get statistics + duration
        try:
            vid_resp = await asyncio.wait_for(
                asyncio.get_event_loop().run_in_executor(
                    None,
                    lambda: (
                        youtube.videos()
                        .list(part="statistics,contentDetails", id=video_id)
                        .execute()
                    ),
                ),
                timeout=5,
            )
        except Exception as e:
            logger.debug(f"[RecentUpload] videos.list failed for {video_id}: {e}")
            # Return partial data without stats
            return {
                "video_id": video_id,
                "title": title,
                "thumbnail_url": thumbnail_url,
                "published_at": published_at,
                "view_count": 0,
                "duration_sec": 0,
                "is_short": False,
            }

        vid_items = vid_resp.get("items", [])
        if not vid_items:
            # videos.list returned no items — return partial data without stats/duration
            return {
                "video_id": video_id,
                "title": title,
                "thumbnail_url": thumbnail_url,
                "published_at": published_at,
                "view_count": 0,
                "duration_sec": 0,
                "is_short": False,
            }

        vid = vid_items[0]
        stats = vid.get("statistics", {})
        view_count = int(stats.get("viewCount", 0) or 0)

        # Parse ISO 8601 duration (e.g. PT1M30S → 90 sec)
        raw_duration = vid.get("contentDetails", {}).get("duration", "PT0S")
        duration_sec = _parse_iso8601_duration(raw_duration)
        is_short = duration_sec > 0 and duration_sec <= 60

        return {
            "video_id": video_id,
            "title": title,
            "thumbnail_url": thumbnail_url,
            "published_at": published_at,
            "view_count": view_count,
            "duration_sec": duration_sec,
            "is_short": is_short,
        }
    except Exception as e:
        logger.debug(f"[RecentUpload] Unexpected error for {channel_id}: {e}")
        return None


def _parse_iso8601_duration(duration: str) -> int:
    """
    Parse an ISO 8601 duration string to total seconds.

    Examples: "PT1M30S" → 90, "PT4M" → 240, "PT45S" → 45, "PT0S" → 0.
    Returns 0 on any parse error.
    """
    if not duration:
        return 0
    m = _ISO8601_DURATION_RE.match(duration)
    if not m:
        return 0
    hours = int(m.group(1) or 0)
    minutes = int(m.group(2) or 0)
    seconds = int(m.group(3) or 0)
    return hours * 3600 + minutes * 60 + seconds


def _format_categories(topic_categories: list) -> list[str]:
    """
    Convert raw YouTube topicCategories Wikipedia URLs to readable names.

    YouTube returns these as Wikipedia URLs, e.g.:
        https://en.wikipedia.org/wiki/Music            → "Music"
        https://en.wikipedia.org/wiki/Video_game_culture → "Video game culture"

    These are distinct from the video-level categoryId used by
    _fetch_channel_category_distribution — topic_categories come from
    channels.list topicDetails and are kept for reference only.

    Uses shared normalize_category_name() helper to ensure consistent normalization.
    """
    if not topic_categories:
        return []
    seen = set()
    names = []
    for url in topic_categories:
        slug = str(url).rstrip("/").rsplit("/", 1)[-1]
        # Use shared normalization helper for consistency
        name = normalize_category_name(slug)
        if name and name not in seen:
            seen.add(name)
            names.append(name)
    return sorted(names)


# Heuristic mapping of topic category keywords to official YouTube categories.
# Used by _map_topic_to_official_category to find sensible fallback when
# video-level category fetching fails. Order matters — matches greedily on first hit.
_TOPIC_TO_OFFICIAL_CATEGORY_MAP = {
    "Music": ["music", "song", "audio", "jazz", "electronic", "hip hop", "rock", "pop"],
    "Gaming": ["gaming", "game", "esports", "streamer"],
    "Education": ["education", "learning", "science", "technology", "course"],
    "Sports": ["sports", "soccer", "basketball", "football", "hockey"],
    "Entertainment": ["entertainment", "film", "movie", "comedy", "talk show"],
    "Pets & Animals": ["pet", "animal", "dog", "cat"],
    "Travel & Events": ["travel", "event", "vlog", "lifestyle"],
}


def _map_topic_to_official_category(topic_categories: list[str]) -> Optional[str]:
    """
    Map topic_categories to official YouTube categoryIds.

    Topic categories like "Music", "Gaming", "Education" are derived from
    YouTube's topicDetails and don't map 1:1 to video-level categoryIds.
    This function uses heuristic keyword matching to find the best official
    category match, ensuring primary_category stays queryable even when
    video-level category sampling fails.

    Args:
        topic_categories: List of category names like ["Electronic music", "Music"]

    Returns:
        Official YouTube category name (e.g., "Music", "Gaming") or None if no match
    """
    if not topic_categories:
        return None

    topic_str = " ".join(topic_categories).lower()

    # Find first matching official category using pre-computed mapping
    for official_category, keywords in _TOPIC_TO_OFFICIAL_CATEGORY_MAP.items():
        for keyword in keywords:
            if keyword in topic_str:
                return official_category

    # No match found
    return None


def _needs_category_fetch(existing_primary_category: Optional[str]) -> bool:
    """
    Decide whether to spend 2 quota units fetching the category distribution.

    Rule: fetch only when primary_category is NULL (never been set).
    Once populated it is stable — a channel's content type rarely changes.
    To force a re-fetch for a specific creator, set primary_category = NULL
    directly in the DB and it will be picked up on the next sync.

    Cost when fetching: 2 units (playlistItems.list + videos.list).
    Cost when skipping: 0 extra units.
    """
    return existing_primary_category is None


async def _fetch_channel_category_distribution(channel_id: str) -> dict:
    """
    Fetch and return a channel's video category distribution by sampling uploads.

    YouTube doesn't expose a categoryId on channels directly — this derives it
    from snippet.categoryId on recent videos (same field used in playlist tables).

    Returns gracefully on any error; a missing category never fails the sync.

    API cost: 2 quota units (playlistItems.list + videos.list).

    Args:
        channel_id: YouTube channel ID (UCxxxxxx)

    Returns:
        {
            "primary_category":      str | None,   e.g. "Gaming"
            "primary_category_id":   str | None,   e.g. "20"
            "category_distribution": dict,         e.g. {"Gaming": 38, "Education": 4}
        }
    """
    empty: dict = {
        "primary_category": None,
        "primary_category_id": None,
        "category_distribution": {},
    }

    try:
        if not youtube_resolver:
            return empty

        # Thread-safety is handled internally by YouTubeResolver._execute_async
        result = await asyncio.wait_for(
            youtube_resolver.get_channel_category_distribution(channel_id, sample_size=50),
            timeout=10,  # Short timeout — this is supplementary data
        )

        return result

    except asyncio.TimeoutError:
        metrics.timeout_errors += 1
        logger.debug(f"  Category distribution timed out for {channel_id} — skipping")
        return empty
    except Exception as e:
        logger.debug(f"  Category distribution failed for {channel_id}: {e} — skipping")
        return empty
    finally:
        # Track quota usage even on timeout/error — the API call was still made
        metrics.youtube_credits_used += YOUTUBE_CREDITS_PER_CATEGORY_FETCH


def _compute_quality_grade(engagement: float, subscribers: int) -> str:
    """Compute quality grade (informational only)."""
    if subscribers >= 5000 and engagement >= 5.0:
        return "A+"
    elif subscribers >= 1000 and engagement >= 3.0:
        return "A"
    elif subscribers >= 100 and engagement >= 1.0:
        return "B+"
    elif subscribers >= 10 and engagement >= 0.5:
        return "B"
    else:
        return "C"


# =============================================================================
# resolve_and_add job handler
# =============================================================================


async def handle_resolve_and_add_job(
    job_id: int,
    input_query: str,
    job_number: int = 0,
) -> bool:
    """
    Handle a ``job_type='resolve_and_add'`` job submitted by the web frontend.

    This is the first stage of creator addition when the Vercel frontend cannot
    call the YouTube API directly (bundle-size constraint).  The steps are:

    1. Validate input format (UC channel ID or @handle).
    2. If @handle, resolve it to a canonical channel ID via YouTube API
       (uses ``forUsername`` then ``search.list`` fallback — same as seed path,
       costs 1 quota unit for handles, 0 for UC IDs).
    3. Check if the creator already exists in the DB (idempotent).
    4. Upsert a minimal creator stub row.
    5. Convert this job to ``job_type='sync_stats'`` so the normal
       ``handle_sync_job`` pipeline picks it up next.

    On permanent failure (channel not found, invalid ID), the job is marked
    ``failed`` with a user-readable ``error_message`` — no retry scheduled.

    Args:
        job_id:       ``creator_sync_jobs.id``
        input_query:  Raw input as stored — "@handle" or "UCxxxxxxxx".
        job_number:   For logging only.

    Returns:
        True on success, False on failure.
    """
    job_tag = f"[ResolveJob {job_number}:{job_id}]"
    logger.info("%s ─── Starting resolve_and_add | input=%s", job_tag, input_query)

    if not supabase_client:
        raise RuntimeError("Supabase client not initialized")

    # Claim atomically before starting resolution/API work.
    if not mark_creator_sync_processing(job_id):
        logger.info("%s Job claim lost; another worker owns it", job_tag)
        return False

    try:
        # STAGE 2: Determine channel_id
        if input_query.startswith("UC"):
            channel_id = input_query
            logger.info("%s Input is a UC channel ID — skipping handle resolution", job_tag)
        else:
            # Strip leading @ for the resolver (it normalises internally)
            handle_raw = input_query.lstrip("@")
            logger.info("%s Resolving @%s to channel ID via YouTube API…", job_tag, handle_raw)

            resolved = await asyncio.wait_for(
                youtube_resolver.resolve_handle_to_channel_id(handle_raw),
                timeout=SYNC_TIMEOUT,
            )
            if not resolved:
                raise ChannelNotFoundException(
                    f"YouTube could not find a channel for handle '{input_query}'."
                )
            channel_id = resolved
            logger.info("%s Resolved %s → %s", job_tag, input_query, channel_id)

        # STAGE 3: Check if already in DB (race: another worker or the user re-submitted)
        existing_resp = (
            supabase_client.table(CREATOR_TABLE)
            .select("id")
            .eq("channel_id", channel_id)
            .limit(1)
            .execute()
        )
        if existing_resp.data:
            creator_id = existing_resp.data[0]["id"]
            logger.info(
                "%s Creator %s already in DB (id=%s) — converting job to sync_stats",
                job_tag,
                channel_id,
                creator_id,
            )
        else:
            # STAGE 4: Insert minimal stub — worker will fill full stats next
            stub = {
                "channel_id": channel_id,
                "channel_name": "Pending sync…",
                "channel_url": f"https://www.youtube.com/channel/{channel_id}",
                "current_subscribers": 0,
                "current_view_count": 0,
                "current_video_count": 0,
            }
            # Stamp the handle the user searched so /creators?search=@handle
            # can resolve via find_creator_by_handle before full stats sync.
            # Matches add_creator_by_handle: lowercase, no leading @.
            if not input_query.startswith("UC"):
                stub["custom_url"] = input_query.lstrip("@").lower()
            insert_resp = supabase_client.table(CREATOR_TABLE).insert(stub).execute()
            if not insert_resp.data:
                raise RuntimeError(f"Failed to insert creator stub for {channel_id}")
            creator_id = insert_resp.data[0]["id"]
            logger.info("%s Inserted creator stub id=%s for %s", job_tag, creator_id, channel_id)

        # STAGE 5: Convert this job to sync_stats so the normal pipeline runs it
        supabase_client.table(CREATOR_SYNC_JOBS_TABLE).update(
            {
                "job_type": "sync_stats",
                "creator_id": creator_id,
                "status": "pending",
                "retry_count": 0,
                "retry_at": None,
                "next_retry_at": None,
                "error_message": None,
                "started_at": None,
            }
        ).eq("id", job_id).execute()

        logger.info(
            "%s ✅ Converted job %s to sync_stats for creator %s",
            job_tag,
            job_id,
            creator_id,
        )
        metrics.resolves_processed += 1
        metrics.syncs_processed += 1
        return True

    except ChannelNotFoundException as exc:
        err = str(exc)
        logger.warning("%s ❌ Channel not found: %s", job_tag, err)
        mark_creator_sync_failed(job_id, error=err)
        metrics.syncs_failed += 1
        return False

    except asyncio.TimeoutError:
        err = f"YouTube API timeout after {SYNC_TIMEOUT}s during handle resolution"
        logger.warning("%s ❌ %s", job_tag, err)
        mark_creator_sync_failed(job_id, error=err)
        metrics.syncs_failed += 1
        return False

    except QuotaExceededException:
        mark_creator_sync_failed(job_id, error="YouTube quota exceeded — will retry")
        metrics.syncs_failed += 1
        # Let the outer loop rotate keys; the failed helper returns the job to pending.
        raise

    except Exception as exc:
        err = f"Unexpected error during resolve_and_add: {exc}"
        logger.exception("%s ❌ %s", job_tag, err)
        mark_creator_sync_failed(job_id, error=err)
        metrics.syncs_failed += 1
        return False


# =============================================================================
# Job handler
# =============================================================================


def _update_creator_snapshot(
    creator_id: str,
    payload: dict,
    snapshot_started_at: datetime,
):
    """Write a creator snapshot only if it is newer than the stored sync."""
    snapshot_iso = snapshot_started_at.isoformat()
    payload = _prepare_creator_snapshot_payload(payload)
    return (
        supabase_client.table(CREATOR_TABLE)
        .update(payload, returning="representation")
        .eq("id", creator_id)
        .or_(f"last_synced_at.is.null,last_synced_at.lt.{snapshot_iso}")
        .execute()
    )


def _prepare_creator_snapshot_payload(payload: dict) -> dict:
    """Normalize external text and bound metrics to the current DB column types."""
    sanitized = _strip_nul_characters(payload)
    bounds = {
        "engagement_score": MAX_CREATOR_ENGAGEMENT_SCORE,
        "avg_views_10": MAX_POSTGRES_INTEGER,
        "avg_likes_10": MAX_POSTGRES_INTEGER,
        "avg_comments_10": MAX_POSTGRES_INTEGER,
    }
    for column, maximum in bounds.items():
        value = sanitized.get(column)
        if isinstance(value, (int, float)) and not isinstance(value, bool) and value > maximum:
            logger.warning(
                "Clamping creator metric %s from %s to %s to fit its database column",
                column,
                value,
                maximum,
            )
            sanitized[column] = maximum
    return sanitized


def _strip_nul_characters(value):
    """Remove PostgreSQL-incompatible NUL characters from persisted API text."""
    if isinstance(value, str):
        return value.replace("\x00", "")
    if isinstance(value, dict):
        return {
            _strip_nul_characters(key): _strip_nul_characters(item) for key, item in value.items()
        }
    if isinstance(value, list):
        return [_strip_nul_characters(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_strip_nul_characters(item) for item in value)
    return value


def _banner_image_update(channel_data: dict) -> dict:
    """Return a valid banner update, or clear only on confirmed removal."""
    if "banner_image_url" not in channel_data:
        return {}

    banner_url = channel_data["banner_image_url"]
    if banner_url is None:
        return {"banner_image_url": None}
    if is_valid_https_url(banner_url):
        return {"banner_image_url": banner_url.strip()}
    return {}


def _format_partial_sync_error(update_error: Exception) -> str:
    return (
        f"Partial sync: full update failed ({type(update_error).__name__}, "
        f"code={getattr(update_error, 'code', 'unknown')}): {update_error}"
    )[:2000]


async def handle_sync_job(
    job_id: int,
    creator_id: str,
    job_number: int = 0,
    retry_count: int = 0,
    source: str | None = None,
) -> bool:
    """
    Handle a single creator sync job with comprehensive error handling.

    Steps:
    1. Claim the pending job
    2. Fetch creator metadata and YouTube data
    3. Write a snapshot only if it is newer than the stored sync
    4. Mark the job as completed or failed

    Args:
        job_id: Sync job ID
        creator_id: Creator UUID
        job_number: For logging

    Returns:
        True if sync succeeded, False otherwise
    """
    job_tag = f"[Job {job_number}:{job_id}]"

    try:
        logger.info(
            f"{job_tag} ─── Starting sync | creator={creator_id} | retry_count={retry_count}"
        )

        if not supabase_client:
            raise RuntimeError("Supabase client not initialized")

        # Claim before reading creator state or calling YouTube. A competing
        # worker that fetched the same pending job must stop here.
        if not mark_creator_sync_processing(job_id):
            logger.info("%s Job claim lost; another worker owns it", job_tag)
            return False
        snapshot_started_at = datetime.now(timezone.utc)

        # STAGE 1: Fetch creator metadata (including previous stats for delta calculation)
        creator = _fetch_creator_state(creator_id)
        if not creator:
            raise ValueError(f"Creator not found in DB: {creator_id}")
        if not creator.get("_snapshot_enrollment_known", True):
            raise RuntimeError("Could not read creator video snapshot enrollment state")
        snapshot_enrolled = creator.get(
            "_snapshot_enrolled",
            creator.get("recent_videos_requested_at") is not None,
        )
        channel_id = creator.get("channel_id")
        channel_name = creator.get("channel_name", "unknown")

        # Track previous values for 30-day delta calculation
        prev_subs = creator.get("prev_subscribers") or creator.get("current_subscribers") or 0
        prev_views = creator.get("prev_view_count") or creator.get("current_view_count") or 0
        prev_videos = creator.get("prev_video_count") or creator.get("current_video_count") or 0
        prev_snapshot_at = creator.get("prev_snapshot_at")
        current_subs = creator.get("current_subscribers") or 0
        current_views = creator.get("current_view_count") or 0
        current_videos = creator.get("current_video_count") or 0

        if not channel_id:
            raise ValueError(f"Creator {creator_id} has no channel_id set")

        logger.info(f"{job_tag} Creator: {channel_name} ({channel_id})")

        # STAGE 2: Fetch channel data
        logger.info(f"{job_tag} Fetching data from YouTube API...")
        try:
            channel_data = await asyncio.wait_for(
                _fetch_channel_data(channel_id), timeout=SYNC_TIMEOUT
            )
        except asyncio.TimeoutError:
            raise Exception(f"YouTube API timeout after {SYNC_TIMEOUT}s")

        # STAGE 3.5: Recent video intelligence (all optional)
        # Category costs 2 extra quota units — only fetch when primary_category
        # is NULL (never been set). To force a re-fetch, NULL the column in DB.
        # The recent-video sample costs 2 quota units and derives engagement,
        # latest upload, category distribution, and outlier discovery together.
        #
        # IMPORTANT: keep YouTube calls sequential (not via asyncio.gather) because
        # they share the same httplib2-backed YouTube client via run_in_executor.
        # httplib2's C internals are not thread-safe — concurrent executor threads
        # corrupt its heap, producing segfaults and "free(): corrupted unsorted chunks"
        # crashes. Sequential calls are safe; the per-job latency increase is
        # acceptable because EXIT_AFTER_JOB ensures only one job runs per process.
        # If EXIT_AFTER_JOB is ever disabled, consider a per-call YouTube client
        # instance to restore safe concurrency.
        should_fetch_categories = _needs_category_fetch(creator.get("primary_category"))
        snapshot_enabled = snapshot_enrolled or _recent_video_snapshot_enabled(creator_id)
        video_intel = await _fetch_recent_video_intelligence(
            channel_id,
            uploads_playlist_id=channel_data.get("uploads_playlist_id"),
            **({"include_snapshot": True} if snapshot_enabled else {}),
        )
        if not video_intel.get("recent_video_fetch_succeeded"):
            metrics.video_intelligence_fetch_errors += 1
            logger.warning("%s Recent-video fetch failed for %s", job_tag, channel_id)
        video_intel = _preserve_cached_recent_upload_fields(video_intel, creator)
        engagement = video_intel["engagement_score"]
        if should_fetch_categories:
            cat_data = {
                "primary_category": video_intel.get("primary_category"),
                "primary_category_id": video_intel.get("primary_category_id"),
                "category_distribution": video_intel.get("category_distribution") or {},
            }
        else:
            cat_data = {
                "primary_category": creator.get("primary_category"),
                "primary_category_id": None,
                "category_distribution": None,  # None = leave existing DB value as-is
            }
            logger.debug(f"{job_tag} Category already set — skipping fetch")
        hidden_subscriber_count = bool(channel_data.get("hidden_subscriber_count", False))
        reported_subscribers = channel_data["current_subscribers"]
        subs = (
            (creator.get("current_subscribers") or 0)
            if hidden_subscriber_count
            else reported_subscribers
        )
        quality = _compute_quality_grade(engagement, subs)

        views = channel_data["current_view_count"]
        videos = channel_data["current_video_count"]

        # Format topic categories from Wikipedia URLs to readable names
        # This converts URLs like "https://en.wikipedia.org/wiki/Music" to "Music"
        # and stores cleaned names in the database for better filtering/aggregation
        topic_categories = _format_categories(channel_data.get("topic_categories", []))

        primary_category = cat_data.get("primary_category")
        primary_category_id = cat_data.get("primary_category_id")
        category_distribution = cat_data.get("category_distribution", {})

        # Fallback: if video-level category fetch failed, try to map topic categories
        # to official YouTube categories. Topic categories like "Music", "Gaming", "Education"
        # map to official YouTube categoryIds (10, 20, 27, etc.).
        # This ensures primary_category is populated even when the video-level fetch
        # times out or fails, providing a sensible category for stats aggregation.
        if not primary_category and topic_categories:
            primary_category = _map_topic_to_official_category(topic_categories)
            if primary_category:
                logger.debug(
                    f"{job_tag} Video-level category unavailable; "
                    f"mapped topic categories to official category: {primary_category}"
                )

        logger.info(
            f"{job_tag} Stats: subs={subs:,}, views={views:,}, videos={videos:,}, "
            f"engagement={engagement:.2f}%, quality={quality}, "
            f"avg_views_10={video_intel['avg_views_10']}, "
            f"cadence={video_intel['avg_days_between_uploads']}d, "
            f"outliers={video_intel['outlier_count']}"
        )
        if primary_category and category_distribution:
            dist_str = ", ".join(
                f"{name}: {count}"
                for name, count in sorted(
                    category_distribution.items(), key=lambda x: x[1], reverse=True
                )
            )
            logger.info(
                f"{job_tag} Category: primary='{primary_category}' "
                f"(id={primary_category_id}) | "
                f"distribution ({len(category_distribution)} buckets): {dist_str}"
            )
        else:
            logger.debug(f"{job_tag} No video category data available for {channel_id}")
        if topic_categories:
            logger.debug(
                f"{job_tag} Topic categories ({len(topic_categories)}): "
                + ", ".join(topic_categories)
            )

        # STAGE 3.5: Validate stats quality
        is_invalid = False
        sync_status = "synced"
        sync_error = None

        if not hidden_subscriber_count and reported_subscribers == 0 and views == 0:
            is_invalid = True
            sync_status = "invalid"
            sync_error = "Zero subs + zero views — likely invalid/deleted channel"
            logger.warning(
                f"{job_tag} ⚠️  Invalid stats: {channel_id} has 0 subs AND 0 views. "
                "Flagging for retry. (Could be deleted channel or bad channel_id)"
            )

        # STAGE 3.75: Calculate 30-day changes
        # Determine if we should take a new snapshot (every ~30 days)
        now = datetime.now(timezone.utc)
        should_update_snapshot = False
        has_valid_baseline = False  # Track if we have enough data for meaningful deltas
        growth_window_days = None
        prev_dt = None

        if prev_snapshot_at:
            try:
                # Parse the timestamp (handle both with and without timezone)
                if isinstance(prev_snapshot_at, str):
                    # Try parsing with timezone first, then without
                    try:
                        prev_dt = datetime.fromisoformat(prev_snapshot_at.replace("Z", "+00:00"))
                    except ValueError:
                        prev_dt = datetime.fromisoformat(prev_snapshot_at).replace(
                            tzinfo=timezone.utc
                        )
                else:
                    prev_dt = (
                        prev_snapshot_at.replace(tzinfo=timezone.utc)
                        if prev_snapshot_at.tzinfo is None
                        else prev_snapshot_at
                    )

                days_since_snapshot = (now - prev_dt).days
                should_update_snapshot = days_since_snapshot >= 30
                # Only show growth if baseline is at least 7 days old (enough for meaningful change)
                has_valid_baseline = days_since_snapshot >= 7
                if has_valid_baseline and not is_invalid:
                    observed_days = (now - prev_dt).total_seconds() / 86400
                    if observed_days > 0:
                        growth_window_days = round(observed_days, 2)
                logger.debug(
                    f"{job_tag} Days since last snapshot: {days_since_snapshot} "
                    f"(threshold: 30, valid_baseline: {has_valid_baseline})"
                )
            except Exception as e:
                logger.warning(f"{job_tag} Could not parse prev_snapshot_at: {e}, forcing snapshot")
                should_update_snapshot = True
                has_valid_baseline = False
        else:
            # First sync ever - initialize snapshot
            should_update_snapshot = True
            has_valid_baseline = False
            logger.debug(
                f"{job_tag} No previous snapshot - initializing (growth tracking starts now)"
            )

        # Calculate changes based on snapshot values (only if we have valid baseline)
        if has_valid_baseline:
            subs_change_30d = None if hidden_subscriber_count else subs - prev_subs
            views_change_30d = views - prev_views
            videos_change_30d = videos - prev_videos
            logger.info(
                f"{job_tag} 30-day changes: subs="
                f"{'unavailable' if subs_change_30d is None else f'{subs_change_30d:+,}'}, "
                f"views={views_change_30d:+,}, videos={videos_change_30d:+}"
            )
        else:
            # Not enough data yet - use NULL to indicate "tracking in progress"
            subs_change_30d = None
            views_change_30d = None
            videos_change_30d = None
            logger.info(
                f"{job_tag} Growth tracking initializing - changes will be available "
                f"after baseline matures (7+ days)"
            )

        # STAGE 4: Build full update payload
        full_payload = {
            "current_subscribers": subs,
            "current_view_count": views,
            "current_video_count": videos,
            "subscribers_change_30d": subs_change_30d,
            "views_change_30d": views_change_30d,
            "videos_change_30d": videos_change_30d,
            "growth_window_days": growth_window_days,
            "channel_name": channel_data.get("channel_name"),
            "channel_url": channel_data.get("channel_url"),
            "channel_description": channel_data.get("channel_description"),
            "custom_url": channel_data.get("custom_url"),
            "custom_url_available": channel_data.get("custom_url_available", False),
            "uploads_playlist_id": channel_data.get("uploads_playlist_id"),
            "channel_thumbnail_url": channel_data.get("channel_thumbnail_url"),
            "channel_thumbnail_default": channel_data.get("channel_thumbnail_default"),
            **_banner_image_update(channel_data),
            "published_at": channel_data.get("published_at"),
            "country_code": channel_data.get("country_code"),
            "default_language": channel_data.get("default_language"),
            "keywords": channel_data.get("keywords"),
            "featured_channels_count": channel_data.get("featured_channels_count", 0),
            "featured_channels_urls": channel_data.get("featured_channels_urls"),
            "topic_categories": topic_categories,  # Store cleaned category names
            "primary_category": primary_category,
        }
        if video_intel.get("recent_uploads_90d_checked_at"):
            full_payload["recent_uploads_90d_count"] = video_intel["recent_uploads_90d_count"]
            full_payload["recent_uploads_90d_checked_at"] = video_intel[
                "recent_uploads_90d_checked_at"
            ]

        # Update snapshot if enough time has passed
        if should_update_snapshot and not is_invalid and not hidden_subscriber_count:
            if (
                prev_subs > 0
                and subs_change_30d is not None
                and growth_window_days is not None
                and growth_window_days >= 30
            ):
                full_payload["completed_growth_baseline_subscribers"] = prev_subs
                full_payload["completed_subscribers_change_30d"] = subs_change_30d
                full_payload["completed_growth_window_days"] = growth_window_days
            full_payload["prev_subscribers"] = subs
            full_payload["prev_view_count"] = views
            full_payload["prev_video_count"] = videos
            full_payload["prev_snapshot_at"] = now.isoformat()
            logger.debug(f"{job_tag} Updating snapshot baseline")
        elif hidden_subscriber_count:
            full_payload["completed_growth_baseline_subscribers"] = None
            full_payload["completed_subscribers_change_30d"] = None
            full_payload["completed_growth_window_days"] = None

        # Only write category fields when freshly fetched — avoids overwriting
        # the histogram on every routine stats sync.
        if should_fetch_categories and category_distribution is not None:
            full_payload["primary_category_id"] = primary_category_id
            full_payload["category_distribution"] = category_distribution or None

        # Derive monthly_uploads from total video count + channel age.
        # YouTube API does not expose an upload rate directly.
        # Falls back to channel_data value if already computed (future-proof).
        channel_age_days = channel_data.get("channel_age_days")
        _monthly_uploads_api = channel_data.get("monthly_uploads")
        if _monthly_uploads_api is not None:
            computed_monthly_uploads = _monthly_uploads_api
        elif channel_age_days and channel_age_days > 0 and videos > 0:
            months_active = max(channel_age_days / 30.0, 1.0)
            computed_monthly_uploads = round(videos / months_active, 2)
        else:
            computed_monthly_uploads = None

        # Normalize sync_status to a known set before writing to DB.
        # Log the original value if it was invalid, but only write a valid
        # normalized value to Supabase to satisfy DB CHECK constraints.
        VALID_SYNC_STATUSES = {
            "pending",
            "synced",
            "failed",
            "invalid",
            "synced_partial",
            "not_found",
        }
        orig_sync_status = sync_status
        try:
            normalized_sync_status = str(sync_status or "failed").strip().lower()
        except Exception:
            normalized_sync_status = "failed"
        if normalized_sync_status not in VALID_SYNC_STATUSES:
            logger.warning(
                f"{job_tag} Normalizing invalid sync_status value %r -> 'failed'",
                orig_sync_status,
            )
            normalized_sync_status = "failed"

        full_payload.update(
            {
                "official": channel_data.get("official", False),
                "channel_age_days": channel_age_days,
                "monthly_uploads": computed_monthly_uploads,
                "hidden_subscriber_count": channel_data.get("hidden_subscriber_count", False),
                # ── Filterable derived fields ──────────────────────────────
                # quality_grade and engagement_score were previously computed
                # but never written to the DB, making the grade and activity
                # filters return zero results for every value. Fixed here.
                "quality_grade": quality,
                "engagement_score": round(engagement, 4),
                # ── Recent upload (latest video snapshot) ─────────────────
                "recent_upload": video_intel["recent_upload"],
                # ── Tier 1 recent performance ─────────────────────────────
                "avg_views_10": video_intel["avg_views_10"],
                "avg_likes_10": video_intel["avg_likes_10"],
                "avg_comments_10": video_intel["avg_comments_10"],
                "avg_days_between_uploads": video_intel["avg_days_between_uploads"],
                # ── Outlier discovery (viral pattern identification) ──────
                **_recent_video_outlier_fields(video_intel),
                # ── Tier 1 brand safety (from channels.list status part) ───
                "is_made_for_kids": channel_data.get("is_made_for_kids", False),
                "has_long_upload_status": channel_data.get("has_long_upload_status", False),
                # ──────────────────────────────────────────────────────────
                "sync_status": normalized_sync_status,
                "sync_error_message": sync_error,
                "last_updated_at": datetime.now(timezone.utc).isoformat(),
                "last_synced_at": snapshot_started_at.isoformat(),
            }
        )
        try:
            monetization_cache = build_monetization_checker_cache(
                {**full_payload, "channel_id": channel_id}
            )
            if monetization_cache is not None:
                full_payload["monetization_checker_cache"] = monetization_cache
        except Exception:
            logger.exception("%s Monetization cache generation failed; continuing sync", job_tag)
        _discard_failed_recent_video_fields(full_payload, video_intel)

        # STAGE 4.5: Extract and persist contact signals
        # Extract email, website, Instagram, X, TikTok, LinkedIn from channel_description/keywords
        # This enables fast filtering for outreach exports without regex on request path
        try:
            contact_payload = ContactExtractorService.build_db_update_payload(full_payload)
            full_payload.update(contact_payload)
            logger.debug(
                f"{job_tag} Contact signals extracted: "
                f"email={bool(contact_payload.get('extracted_email'))}, "
                f"has_contact={contact_payload.get('has_contact_info')}"
            )
        except Exception as e:
            logger.warning(f"{job_tag} Contact extraction failed (non-critical): {e}")
            # Continue without contact info - not a blocker

        # Filter to available schema columns
        update_payload, missing_fields = schema_detector.filter_payload(full_payload)

        if missing_fields:
            schema_detector.log_schema_mismatch(missing_fields, table_name=CREATOR_TABLE)
            logger.info(
                f"{job_tag} Schema filter: writing {len(update_payload)} fields, "
                f"skipping {len(missing_fields)} unavailable columns: {missing_fields}"
            )

        partial_sync = False
        core_written = False
        # STAGE 4: Write to DB
        try:
            result = _update_creator_snapshot(creator_id, update_payload, snapshot_started_at)

            if not result.data:
                logger.warning(
                    f"{job_tag} Creator snapshot was not written; the row may have been removed "
                    "or a newer sync may already be stored."
                )
            else:
                core_written = True
                logger.info(f"{job_tag} ✅ DB updated ({len(update_payload)} fields written)")

        except Exception as update_error:
            partial_sync = True
            # FALLBACK: Try with minimal core fields
            metrics.db_errors += 1
            logger.warning(f"{job_tag} ⚠️  Full update failed: {update_error}")
            logger.info(f"{job_tag} Attempting fallback with minimal core fields...")

            minimal_payload = {
                "current_subscribers": subs,
                "current_view_count": views,
                "current_video_count": videos,
                "channel_name": full_payload.get("channel_name"),
                "country_code": full_payload.get("country_code"),
                "sync_status": "synced_partial",
                "sync_error_message": _format_partial_sync_error(update_error),
                "last_updated_at": datetime.now(timezone.utc).isoformat(),
                "last_synced_at": snapshot_started_at.isoformat(),
            }

            try:
                fallback_result = _update_creator_snapshot(
                    creator_id, minimal_payload, snapshot_started_at
                )
                core_written = bool(fallback_result.data)
                if core_written:
                    logger.info(f"{job_tag} ✅ Fallback write succeeded (core stats only)")
                else:
                    logger.warning(f"{job_tag} Fallback snapshot was not written")
            except Exception as fallback_error:
                logger.error(f"{job_tag} ❌ Both full and fallback updates failed:")
                logger.error(f"   Full error:     {update_error}")
                logger.error(f"   Fallback error: {fallback_error}")
                raise Exception("DB update completely failed after fallback")

        history_rollout_percent = os.getenv("CREATOR_GROWTH_HISTORY_ROLLOUT_PERCENT", "0")
        if (
            core_written
            and not is_invalid
            and creator_metric_history_in_rollout(creator_id, history_rollout_percent)
        ):
            persist_creator_metric_snapshot(
                supabase_client,
                creator_id=creator_id,
                sampled_at=snapshot_started_at,
                subscriber_count=None if hidden_subscriber_count else subs,
                view_count=views,
                video_count=videos,
            )

        if snapshot_enabled:
            _persist_recent_video_snapshot(
                creator_id,
                video_intel,
                snapshot_started_at,
                **({"enrolled": True} if snapshot_enrolled else {}),
            )
            if (
                video_intel.get("recent_video_snapshot_failed")
                and source == "video_snapshot_refresh"
            ):
                _record_video_snapshot_refresh_failure(job_id, source)

        # STAGE 5: Mark job done
        if is_invalid:
            logger.warning(
                f"{job_tag} Marking job as FAILED (invalid stats) — "
                "will retry with exponential backoff"
            )
            mark_creator_sync_failed(job_id, sync_error or "Invalid stats")
            metrics.syncs_failed += 1
            return False
        else:
            if not mark_creator_sync_completed(job_id):
                logger.error(
                    f"{job_tag} ❌ mark_creator_sync_completed({job_id}) returned False — "
                    "job may remain in 'processing' and require manual review. "
                    "Check SUPABASE_SERVICE_KEY is set and RLS allows UPDATE on creator_sync_jobs."
                )
                metrics.syncs_failed += 1
                return False
            if not core_written:
                metrics.syncs_not_written += 1
                logger.warning("%s Sync completed without a creator snapshot write", job_tag)
            elif partial_sync:
                metrics.syncs_partial += 1
                logger.warning(
                    "%s PARTIAL sync for %s; core fields saved, full update still requires recovery",
                    job_tag,
                    channel_id,
                )
            else:
                logger.info(f"{job_tag} ✅ Sync COMPLETED successfully for {channel_id}")
            metrics.syncs_processed += 1
            return True

    except Exception as e:
        logger.exception(f"{job_tag} ❌ Sync FAILED: {e}")

        metrics.syncs_failed += 1

        # ── Quota exhausted: transient — stop processing, do NOT purge ─────────
        # The daily quota resets at midnight Pacific. Mark the job failed so it
        # re-enters the queue tomorrow; do not touch the creator row.
        # Re-raise to let kaggle_worker.py handle key rotation.
        if isinstance(e, QuotaExceededException):
            logger.error(
                f"{job_tag} ⏸️  YouTube quota exhausted — marking job {job_id} failed "
                "for retry. Creator record preserved."
            )
            try:
                mark_creator_sync_failed(job_id, "YouTube quota exceeded — will retry")
            except Exception as mark_err:
                logger.warning(f"{job_tag} Could not mark job failed: {mark_err}")
            raise

        # ── Failure: schedule exponential backoff retry ───────────────────────
        # Handle retries
        try:
            retry_response = (
                supabase_client.table(CREATOR_SYNC_JOBS_TABLE)
                .select("retry_count")
                .eq("id", job_id)
                .execute()
            )

            if retry_response.data:
                current_retries = retry_response.data[0].get("retry_count", 0) or 0

                if current_retries < MAX_RETRY_ATTEMPTS:
                    backoff = RETRY_BACKOFF_BASE * (2**current_retries)
                    retry_at = datetime.now(timezone.utc) + timedelta(seconds=backoff)
                    logger.info(
                        f"{job_tag} Scheduling retry "
                        f"{current_retries + 1}/{MAX_RETRY_ATTEMPTS} "
                        f"in {backoff}s (at {retry_at.isoformat()})"
                    )
                    supabase_client.table(CREATOR_SYNC_JOBS_TABLE).update(
                        {
                            "status": JobStatus.PENDING.value,
                            "retry_count": current_retries + 1,
                            "retry_at": retry_at.isoformat(),
                            # _fetch_pending_jobs filters on next_retry_at; without this
                            # the backoff window is ignored and retries fire immediately.
                            "next_retry_at": retry_at.isoformat(),
                            "error_message": str(e),
                        }
                    ).eq("id", job_id).execute()
                    metrics.syncs_retried += 1
                else:
                    logger.error(
                        f"{job_tag} Max retries ({MAX_RETRY_ATTEMPTS}) exhausted "
                        "— marking as permanently failed"
                    )
                    mark_creator_sync_failed(job_id, str(e))

        except Exception as retry_e:
            logger.error(f"{job_tag} Failed to update retry status: {retry_e}")
            mark_creator_sync_failed(job_id, f"Sync failed + retry update failed: {e}")

        return False


# =============================================================================
# Init
# =============================================================================


def _warn_processing_jobs() -> None:
    """Report processing jobs without assuming they belong to a crashed worker.

    A crash after a claim can leave a job invisible to pending-job polling.
    The former startup reset also affected jobs owned by other workers and
    could delete rows after a pending-job uniqueness conflict. Until claims
    have ownership and fenced recovery, investigate orphaned jobs manually.
    """
    if not supabase_client:
        return
    try:
        processing = (
            supabase_client.table(CREATOR_SYNC_JOBS_TABLE)
            .select("id")
            .eq("status", JobStatus.PROCESSING.value)
            .limit(1)
            .execute()
        )
        if processing.data:
            logger.warning(
                "Creator jobs are processing. Automatic recovery is disabled because "
                "another worker may own them; inspect the queue before manual recovery."
            )
    except Exception as e:
        logger.error(f"  ❌ Could not inspect processing jobs: {e}")


async def init():
    global youtube_resolver, supabase_client

    logger.info("Initializing worker services...")

    url = os.getenv("NEXT_PUBLIC_SUPABASE_URL")
    key = os.getenv("NEXT_PUBLIC_SUPABASE_ANON_KEY")
    if not url or not key:
        logger.error("❌ NEXT_PUBLIC_SUPABASE_URL or NEXT_PUBLIC_SUPABASE_ANON_KEY not set")
        raise SystemExit(1)

    try:
        client = init_supabase()
        if not client:
            logger.error("❌ Supabase client init returned None")
            raise SystemExit(1)
        supabase_client = client
        logger.info("✅ Supabase initialized")

        detected_columns = schema_detector.detect_schema_sync(
            supabase_client, table_name=CREATOR_TABLE
        )
        status = schema_detector.get_status()
        logger.info(f"📊 DB schema: {status['total_columns']} columns in '{CREATOR_TABLE}'")
        if status["missing_count"] > 0:
            logger.warning(
                f"⚠️  {status['missing_count']} optional columns not in DB "
                "(will be skipped in payloads)"
            )

    except Exception as e:
        logger.error(f"❌ Supabase initialization failed: {e}")
        raise SystemExit(1)

    try:
        api_key = get_creator_worker_api_key()
        youtube_resolver = YouTubeResolver(api_key=api_key)
        logger.info("✅ YouTube resolver initialized")
    except Exception as e:
        logger.error(f"❌ YouTube API key initialization failed: {e}")
        raise SystemExit(1)

    metrics.start_time = time.time()
    logger.info("✅ Worker initialization complete")

    _warn_processing_jobs()

    # Run DB diagnosis on first startup only.
    # When the bash loop restarts the process 500 times, running 4 HTTP
    # queries on every boot wastes ~2,000 DB round trips per workflow run.
    # Set CREATOR_WORKER_SKIP_DIAGNOSIS=true to suppress after first iteration.
    if os.getenv("CREATOR_WORKER_SKIP_DIAGNOSIS", "").lower() != "true":
        _diagnose_creator_db_state()

        if _external_scheduler_enabled():
            logger.info("Startup queue admission skipped; external recovery scheduler is enabled")
        else:
            # Keep legacy startup recovery for local and existing worker deployments.
            logger.info("─" * 60)
            logger.info("🔄 STARTUP: Queuing never-synced creators...")
            unsynced_count = _queue_unsynced_creators(batch_size=500)
            if unsynced_count > 0:
                logger.info(f"✅ Queued {unsynced_count} never-synced creators for first sync")
            else:
                logger.info("✅ All creators have been synced at least once")
    else:
        logger.debug("Skipping DB diagnosis (CREATOR_WORKER_SKIP_DIAGNOSIS=true)")


# =============================================================================
# Main worker loop
# =============================================================================


async def process_creator_syncs():
    global _worker_outcome

    logger.info(
        f"Starting worker loop | "
        f"poll_interval={POLL_INTERVAL}s, batch_size={BATCH_SIZE}, "
        f"max_runtime={MAX_RUNTIME}s, max_retries={MAX_RETRY_ATTEMPTS}, "
        f"empty_backoff_max={EMPTY_QUEUE_BACKOFF_MAX}s"
    )

    start_time = time.time()
    empty_poll_count = 0  # Track consecutive empty polls for backoff
    fetch_failure_count = 0
    # Defer first check/refresh - both run after their respective intervals
    now = time.time()
    last_periodic_check = now
    last_extended_refresh = now
    terminal_archival_failed = False
    last_reported_metrics = (0, 0, 0)  # (processed, failed, retried) at last INFO log
    PERIODIC_CHECK_INTERVAL = 1800  # queue invalid/failed creators every 30 min
    EXTENDED_REFRESH_INTERVAL = 3600  # refresh stale synced creators every 60 min

    while not stop_event.is_set():
        elapsed = time.time() - start_time
        remaining = MAX_RUNTIME - elapsed

        if remaining <= 0:
            logger.info(f"Max runtime ({MAX_RUNTIME}s) exceeded — exiting")
            if fetch_failure_count:
                _worker_outcome = WorkerOutcome.QUEUE_ERROR
            break

        # ── Periodic: legacy queue admission ─────────────────────────────────
        if time.time() - last_periodic_check > PERIODIC_CHECK_INTERVAL:
            if _external_scheduler_enabled():
                logger.info(
                    "Periodic queue admission skipped; external recovery scheduler is enabled"
                )
            else:
                logger.info("─" * 50)
                logger.info("⏰ PERIODIC CHECK: Queuing creators that need sync...")

                if terminal_creator_auto_archive_enabled():
                    try:
                        archived_count = await asyncio.to_thread(
                            archive_permanently_failed_creators
                        )
                        if archived_count:
                            logger.info("Archived %d terminally failed creators", archived_count)
                        terminal_archival_failed = False
                    except Exception:
                        logger.exception(
                            "Terminal creator archival failed; legacy queueing will be skipped"
                        )
                        terminal_archival_failed = True

                if not terminal_archival_failed:
                    invalid_count = queue_invalid_creators_for_retry(hours_since_last_sync=24)
                    logger.info("  queue_invalid_creators_for_retry: %d queued", invalid_count)

                    unsynced_count = _queue_unsynced_creators(batch_size=500)
                    total_queued = invalid_count + unsynced_count
                    logger.info(
                        "✅ Periodic check complete: %d total creators queued "
                        "(%d retry, %d first-time/never-synced)",
                        total_queued,
                        invalid_count,
                        unsynced_count,
                    )
                else:
                    logger.error("Skipping legacy queue admission after archival failure")
            last_periodic_check = time.time()

        # ── Extended: refresh stale but healthy syncs ──────────────────────────
        if time.time() - last_extended_refresh > EXTENDED_REFRESH_INTERVAL:
            if terminal_archival_failed:
                logger.error("Skipping stale creator admission after archival failure")
            elif _external_scheduler_enabled():
                logger.info(
                    "Extended refresh admission skipped; external recovery scheduler is enabled"
                )
            else:
                logger.info("─" * 50)
                logger.info("⏰ EXTENDED REFRESH: Queuing stale synced creators...")
                stale_count = _queue_creators_for_extended_refresh(days_since_last_sync=7)
                logger.info(f"✅ Extended refresh: {stale_count} stale creator(s) queued")
            last_extended_refresh = time.time()

        # ── Progress report — only at INFO when metrics have changed ──────────
        current_metrics = (
            metrics.syncs_processed,
            metrics.syncs_failed,
            metrics.syncs_retried,
        )

        # Build progress status message using cached metrics
        progress_msg = (
            f"-- Worker status | "
            f"{int(elapsed / 60)}m elapsed, {int(remaining / 60)}m remaining | "
            f"Processed: {metrics.syncs_processed}, "
            f"Failed: {metrics.syncs_failed}, "
            f"Retried: {metrics.syncs_retried} | "
            f"API errors: {metrics.api_errors}, "
            f"DB errors: {metrics.db_errors}, "
            f"Timeouts: {metrics.timeout_errors} | "
            f"Success rate: {metrics.success_rate():.1f}% | "
            f"YT Quota: {metrics.youtube_credits_used:,}/{YOUTUBE_DAILY_QUOTA:,} ({metrics.quota_percentage():.1f}%)"
        )
        if current_metrics != last_reported_metrics:
            logger.info(progress_msg)
            last_reported_metrics = current_metrics
        else:
            logger.debug(progress_msg)

        try:
            # ── Fetch pending jobs (respects retry_at) ────────────────────────
            try:
                jobs = _fetch_pending_jobs(BATCH_SIZE, raise_on_error=True)
                fetch_failure_count = 0
            except Exception as error:
                empty_poll_count = 0
                fetch_failure_count += 1
                logger.error("Queue read failed (%d/3): %s", fetch_failure_count, error)
                if fetch_failure_count >= 3:
                    _worker_outcome = WorkerOutcome.QUEUE_ERROR
                    break
                await asyncio.sleep(min(EMPTY_QUEUE_BACKOFF_BASE, EMPTY_QUEUE_BACKOFF_MAX))
                continue

            if not jobs:
                empty_poll_count += 1

                # Exit early if queue stays empty - don't waste time polling
                if empty_poll_count >= 3:
                    logger.info(
                        f"Queue empty for {empty_poll_count} consecutive polls - "
                        "exiting (shell loop will retry)"
                    )
                    break

                backoff = min(
                    EMPTY_QUEUE_BACKOFF_BASE * (2 ** (empty_poll_count - 1)),
                    EMPTY_QUEUE_BACKOFF_MAX,
                )
                # Log at INFO on the first empty poll so it's visible; subsequent
                # ones are DEBUG to avoid flooding logs during long idle periods.
                log = logger.info if empty_poll_count == 1 else logger.debug
                log(
                    f"Queue empty (consecutive empty polls: {empty_poll_count}) | "
                    f"Sleeping {backoff}s before next poll"
                )
                await asyncio.sleep(backoff)
                continue

            if empty_poll_count > 0:
                logger.info(
                    f"Queue is active again after {empty_poll_count} empty polls — "
                    "resetting backoff"
                )
                empty_poll_count = 0

            logger.info(f"Processing {len(jobs)} pending job(s) sequentially...")

            # Process jobs one at a time to avoid httplib2 thread-safety issues
            # Even with internal locking, concurrent tasks can corrupt httplib2 state
            results = []
            for i, job in enumerate(jobs, 1):
                try:
                    job_type = job.get("job_type", "sync_stats")
                    if job_type == "resolve_and_add":
                        coro = handle_resolve_and_add_job(
                            job_id=job["id"],
                            input_query=job.get("input_query", ""),
                            job_number=i,
                        )
                    else:
                        coro = handle_sync_job(
                            job_id=job["id"],
                            creator_id=job["creator_id"],
                            job_number=i,
                            retry_count=job.get("retry_count", 0),
                            source=job.get("source"),
                        )
                    result = await asyncio.wait_for(
                        coro,
                        timeout=SYNC_TIMEOUT + 30,  # Extra buffer for DB ops
                    )
                    results.append(result)
                except asyncio.CancelledError:
                    # Propagate cancellation for clean shutdown
                    raise
                except Exception as e:
                    # Log with full traceback for debuggability
                    logger.exception("Job %s raised exception", i)
                    results.append(e)

            successes = sum(1 for r in results if r is True)
            failures = sum(1 for r in results if r is False or isinstance(r, Exception))
            logger.info(f"Batch done: {successes}/{len(jobs)} succeeded, {failures} failed")

            # Exit after processing job(s) for complete memory isolation
            if EXIT_AFTER_JOB:
                logger.info(
                    "✅ Job processing complete - exiting for fresh process start "
                    "(prevents httplib2 memory corruption)"
                )

                # MV refresh is handled by pg_cron (every 30 min) — no per-job call needed.

                quota_hit = any(
                    isinstance(r, QuotaExceededException)
                    for r in results
                    if isinstance(r, Exception)
                )
                if quota_hit:
                    _worker_outcome = WorkerOutcome.QUOTA_EXHAUSTED
                    logger.warning(
                        "⏸️  Quota exhausted — signalling shell loop to stop "
                        "(exit 3). Jobs scheduled for retry after quota reset."
                    )
                elif failures:
                    _worker_outcome = WorkerOutcome.JOB_FAILED
                else:
                    _worker_outcome = WorkerOutcome.SUCCESS
                break

            await asyncio.sleep(POLL_INTERVAL)

        except asyncio.CancelledError:
            # Propagate cancellation (e.g., SIGTERM/SIGINT during shutdown)
            raise

        except asyncio.TimeoutError:
            logger.warning("⚠️  Batch processing timed out — continuing to next poll")
            await asyncio.sleep(POLL_INTERVAL)

        except Exception as e:
            logger.exception(f"❌ Error in worker loop: {e}")
            await asyncio.sleep(POLL_INTERVAL)


# =============================================================================
# Entry point
# =============================================================================


async def main():
    """Main entry point."""
    logger.info("🚀 Starting ViralVibes Creator Worker (PRODUCTION VERSION)")

    try:
        await init()
        logger.info("Starting worker loop...")
        await process_creator_syncs()
    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received")
    except Exception as e:
        logger.exception(f"Fatal error: {e}")
        raise SystemExit(1)
    else:
        # Signal to the bash loop via exit code (see WorkerOutcome for values).
        # Unset outcome (None) means the queue was empty — no job was attempted.
        raise SystemExit((_worker_outcome or WorkerOutcome.EMPTY_QUEUE).value)
    finally:
        logger.info(
            f"Worker shutdown complete | "
            f"Uptime: {metrics.uptime():.0f}s | "
            f"Processed: {metrics.syncs_processed} | "
            f"Partial: {metrics.syncs_partial} | "
            f"Not written: {metrics.syncs_not_written} | "
            f"Resolved: {metrics.resolves_processed} | "
            f"Failed: {metrics.syncs_failed} | "
            f"Retried: {metrics.syncs_retried} | "
            f"API errors: {metrics.api_errors} | "
            f"DB errors: {metrics.db_errors} | "
            f"Timeouts: {metrics.timeout_errors}"
        )
        logger.info(
            f"YouTube API Quota | "
            f"Used: {metrics.youtube_credits_used:,} units | "
            f"Remaining: {metrics.quota_remaining():,} / {YOUTUBE_DAILY_QUOTA:,} units | "
            f"Consumed: {metrics.quota_percentage():.2f}%"
        )


if __name__ == "__main__":
    asyncio.run(main())
