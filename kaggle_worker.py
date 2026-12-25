"""
kaggle_worker.py — Kaggle Notebook runner for the ViralVibes creator worker.

USAGE — run this entire cell once:

    %run kaggle_worker.py

Or equivalently:
    import kaggle_worker
    await kaggle_worker.run(max_jobs=6000)

WHY THIS EXISTS
───────────────
The production worker (worker/creator_worker.py) uses EXIT_AFTER_JOB=True and
relies on a bash loop that respawns a fresh Python process per job. This gives
httplib2 memory isolation but means each process calls load_secrets() →
UserSecretsClient.get_secret(). Kaggle rate-limits that API — 429 after ~10
calls from the same session — making the subprocess pattern unusable.

This module solves it by:
  1. Fetching secrets ONCE into os.environ before the loop starts
  2. Running the job loop in-process (no subprocess respawning)
  3. Resetting the YouTubeResolver after every N jobs to reclaim httplib2 memory
     (poor man's process isolation without the subprocess overhead)

KAGGLE SECRETS TO ADD (Add-ons → Secrets)
──────────────────────────────────────────
  NEXT_PUBLIC_SUPABASE_URL    (required)
  SUPABASE_SERVICE_KEY        (required)
  YOUTUBE_API_KEY             (required)
  YOUTUBE_DAILY_QUOTA         (optional, default 10000)
"""

from __future__ import annotations

import asyncio
import logging
import os
import math
import sys
import time
import gc
import hashlib
from copy import copy
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional
from uuid import UUID

from supabase import Client

# Kaggle/Jupyter optional imports for visual reporting
try:
    import pandas as pd
    from IPython.display import display, Markdown

    _KAGGLE_MODE = True
except ImportError:
    _KAGGLE_MODE = False

logger = logging.getLogger("kaggle_worker")


# =============================================================================
# Kaggle Jupyter Display Functions
# =============================================================================


def _display_final_report(
    jobs_processed: int, elapsed: float, key_pool, metrics, stop_reason: str = ""
) -> None:
    """
    Renders a clean visual summary in Jupyter cell output (Kaggle only).
    Falls back to logging in non-Kaggle environments.
    """
    if not _KAGGLE_MODE:
        return  # Silent fallback to logging

    try:
        duration_min = elapsed / 60
        outcome_count = metrics.syncs_processed + metrics.syncs_failed
        full_syncs = (
            metrics.syncs_processed
            - metrics.syncs_partial
            - metrics.syncs_not_written
            - metrics.resolves_processed
        )
        success_rate = metrics.success_rate()

        report = f"""
### 📊 Worker Execution Summary
| Metric | Value |
| :--- | :--- |
| **Total Jobs Processed** | {jobs_processed} |
| **Recorded handler success rate** | {success_rate:.1f}% ({metrics.syncs_processed} / {outcome_count} recorded outcomes) |
| **Full core syncs** | {full_syncs} |
| **Partial syncs** | {metrics.syncs_partial} |
| **Creator snapshots not written** | {metrics.syncs_not_written} |
| **Resolved requests** | {metrics.resolves_processed} |
| **Uptime** | {duration_min:.2f} minutes |
| **Quota Used** | {metrics.youtube_credits_used} / {YOUTUBE_DAILY_QUOTA} ({metrics.quota_percentage():.2f}%) |
| **API Errors** | {metrics.api_errors} |
| **Failed Jobs** | {metrics.syncs_failed} |
| **Recent-video fetch errors** | {metrics.video_intelligence_fetch_errors} |
| **Video snapshots saved** | {metrics.video_snapshots_saved} |
| **Video snapshot write errors** | {metrics.video_snapshot_write_errors} |
| **Video snapshot schema skips** | {metrics.video_snapshot_schema_skips} |
| **Stop Reason** | {stop_reason} |
"""
        display(Markdown(report))

        # Create a DataFrame for the key pool for better visibility
        pool_data = [
            {
                "Slot": i,
                "Status": s.status,
                "Jobs": s.jobs_processed,
                "Active": "✅" if i == key_pool._index else "",
            }
            for i, s in enumerate(key_pool.slots)
        ]
        display(pd.DataFrame(pool_data).set_index("Slot"))
    except Exception as e:
        logger.warning("[Display] Failed to render visual report: %s", e)


# ── Module constants ──────────────────────────────────────────────────────────
# Centralized list of YouTube API key environment variable names for round-robin
YOUTUBE_API_KEY_NAMES = [
    "YOUTUBE_API_KEY",
    "YOUTUBE_API_KEY_2",
    "YOUTUBE_API_KEY_3",
    "YOUTUBE_API_KEY_4",
    "YOUTUBE_API_KEY_5",
]

# ── Step 1: fetch secrets once, before any worker import ─────────────────────
# This MUST happen before importing creator_worker, because that module reads
# os.environ at import time for YOUTUBE_DAILY_QUOTA and other constants.
_DEFAULT_KAGGLE_SUPABASE_TIMEOUT_S = 80.0
_MAX_KAGGLE_SUPABASE_TIMEOUT_S = 85.0


def _configure_kaggle_supabase_timeout() -> None:
    raw_timeout = os.environ.get("SUPABASE_TIMEOUT_S")
    try:
        timeout = (
            float(raw_timeout) if raw_timeout is not None else _DEFAULT_KAGGLE_SUPABASE_TIMEOUT_S
        )
    except (TypeError, ValueError):
        timeout = float("nan")

    if not math.isfinite(timeout) or timeout < 0.5 or timeout > _MAX_KAGGLE_SUPABASE_TIMEOUT_S:
        logger.warning(
            "SUPABASE_TIMEOUT_S=%r is invalid for Kaggle; using %.0fs "
            "(maximum %.0fs to stay below the 90s job deadline)",
            raw_timeout,
            _DEFAULT_KAGGLE_SUPABASE_TIMEOUT_S,
            _MAX_KAGGLE_SUPABASE_TIMEOUT_S,
        )
        timeout = _DEFAULT_KAGGLE_SUPABASE_TIMEOUT_S

    os.environ["SUPABASE_TIMEOUT_S"] = str(timeout)

    # Notebook cells may have imported db before kaggle_worker.
    for module_name in ("db", "worker.creator_worker"):
        module = sys.modules.get(module_name)
        if module is None:
            continue
        if module_name == "db":
            module._SUPABASE_TIMEOUT_S = timeout
        client = getattr(module, "supabase_client", None)
        session = getattr(getattr(client, "postgrest", None), "session", None)
        if session is not None:
            session.timeout = timeout


def _bootstrap_kaggle_secrets() -> None:
    """
    Pull secrets from Kaggle UserSecretsClient into os.environ once.
    Loads all YouTube API keys from YOUTUBE_API_KEY_NAMES
    so KeyPool can populate itself with all available keys.
    """
    try:
        from kaggle_secrets import UserSecretsClient  # type: ignore[import]
    except ImportError:
        logger.info("kaggle_secrets not available — assuming env vars already set")
        return

    client = UserSecretsClient()
    required = [
        "NEXT_PUBLIC_SUPABASE_URL",
        "SUPABASE_SERVICE_KEY",
        "YOUTUBE_API_KEY",
    ]
    optional = {
        "YOUTUBE_DAILY_QUOTA": "10000",
        "NEXT_PUBLIC_SUPABASE_ANON_KEY": None,
        "SUPABASE_TIMEOUT_S": None,
    }
    # Add extra API key names as optional secrets
    for key_name in YOUTUBE_API_KEY_NAMES[1:]:  # Skip first one, it's already required
        optional[key_name] = None

    missing = []
    for key in required + list(optional):
        if key in os.environ:
            continue
        try:
            val = client.get_secret(key)
            if val:
                os.environ[key] = val
                logger.info("  ✅ %s loaded", key)
            elif key in optional and optional[key]:
                os.environ[key] = optional[key]
        except KeyError:
            if key in required:
                missing.append(key)
            elif key in optional and optional[key]:
                os.environ[key] = optional[key]
        except Exception as error:
            missing_timeout_secret = (
                key == "SUPABASE_TIMEOUT_S"
                and "no user secrets exist for kernel id" in str(error).lower()
            )
            if not missing_timeout_secret:
                raise
            logger.info("Optional SUPABASE_TIMEOUT_S secret unavailable; using Kaggle default")

    if missing:
        raise ValueError(
            f"Required Kaggle secrets not found: {missing}\n"
            "Add them under Add-ons → Secrets in your notebook."
        )

    # Log which API keys were found
    keys_found = [k for k in YOUTUBE_API_KEY_NAMES if os.environ.get(k)]
    logger.info("✅ Secrets loaded. YouTube API keys available: %d", len(keys_found))

    # Prevent secrets_loader from calling UserSecretsClient a second time
    # when creator_worker.py is imported — the env is already populated.
    import secrets_loader

    secrets_loader.mark_secrets_loaded()


# Run immediately at import — before worker module is imported below
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
_bootstrap_kaggle_secrets()
_configure_kaggle_supabase_timeout()

# ── Step 2: import worker internals (safe now that env is populated) ──────────
from worker.creator_worker import (  # noqa: E402
    _fetch_pending_jobs,
    handle_sync_job,
    init,
    metrics,
    stop_event,
    youtube_resolver,
    POLL_INTERVAL,
    YOUTUBE_DAILY_QUOTA,
)
from services.youtube_config import get_creator_worker_api_key  # noqa: E402
from services.channel_utils import YouTubeResolver  # noqa: E402


# =============================================================================
# KeyPool — round-robin YouTube API key rotation
# =============================================================================


@dataclass
class ApiKeySlot:
    """Single API key with usage tracking."""

    api_key: str
    status: str = "active"  # "active" | "exhausted"
    exhausted_at: Optional[datetime] = None
    jobs_processed: int = 0

    def exhaust(self) -> None:
        self.status = "exhausted"
        self.exhausted_at = datetime.now(timezone.utc)
        key_id = hashlib.sha256(self.api_key.encode("utf-8")).hexdigest()[:12]
        logger.warning(
            "  🔑 Key id=%s exhausted after %d jobs",
            key_id,
            self.jobs_processed,
        )

    @property
    def is_active(self) -> bool:
        return self.status == "active"


class KeyPool:
    """
    Round-robin pool of YouTube API keys.

    On QuotaExceededException:
      1. Mark current slot exhausted
      2. Advance to next active slot
      3. Swap the YouTubeResolver to the new key
      4. If no active slots remain → set all_exhausted_event

    Usage:
        pool = KeyPool.from_env()
        resolver = pool.current_resolver()
        ...
        pool.mark_exhausted_and_rotate()   # on QuotaExceededException
    """

    def __init__(self, api_keys: list[str]) -> None:
        if not api_keys:
            raise ValueError("KeyPool requires at least one API key")
        self.slots: list[ApiKeySlot] = [ApiKeySlot(k) for k in api_keys]
        self._index: int = 0
        self.all_exhausted_event: asyncio.Event = asyncio.Event()
        logger.info("KeyPool initialised with %d key(s)", len(self.slots))

    @classmethod
    def from_env(cls) -> "KeyPool":
        """
        Build pool from all YOUTUBE_API_KEY_* environment variables.
        Any key not present in env is silently skipped.

        Raises:
            ValueError: If no API keys are found in the environment.
        """
        keys = []
        for name in YOUTUBE_API_KEY_NAMES:
            k = os.environ.get(name, "").strip()
            if k:
                keys.append(k)
        if not keys:
            raise ValueError(
                f"No YouTube API keys found in environment. "
                f"Expected at least one of: {', '.join(YOUTUBE_API_KEY_NAMES)}"
            )
        return cls(keys)

    @property
    def current_slot(self) -> ApiKeySlot:
        return self.slots[self._index]

    def current_resolver(self) -> "YouTubeResolver":
        return YouTubeResolver(api_key=self.current_slot.api_key)

    def record_job(self) -> None:
        self.current_slot.jobs_processed += 1

    def mark_exhausted_and_rotate(self) -> bool:
        """
        Exhaust the current slot and advance to the next active one.

        Returns:
            True  — rotated successfully, caller should swap resolver and retry
            False — all slots exhausted, caller should stop
        """
        self.current_slot.exhaust()

        # Find next active slot (wrapping around)
        for offset in range(1, len(self.slots)):
            candidate = (self._index + offset) % len(self.slots)
            if self.slots[candidate].is_active:
                self._index = candidate
                logger.info(
                    "  🔄 Rotated to key slot %d",
                    self._index,
                )
                return True

        # No active slots remain
        logger.error(
            "  ❌ All %d API key(s) exhausted. " "Quota resets at midnight Pacific (08:00 UTC).",
            len(self.slots),
        )
        self.all_exhausted_event.set()
        return False

    def summary(self) -> str:
        parts = []
        for i, slot in enumerate(self.slots):
            marker = "►" if i == self._index else " "
            parts.append(f"  {marker} slot {i} " f"{slot.status} | jobs: {slot.jobs_processed}")
        return "\n".join(parts)


# ── Kaggle-specific loop config ───────────────────────────────────────────────
_DEFAULT_MAX_JOBS = 5000
# Stop after 5 consecutive empty polls instead of 3 — prevents premature exit
# during burst gaps where the queue drains briefly between job submissions.
_DEFAULT_MAX_EMPTY_POLLS = 5
# Reset YouTubeResolver every 100 jobs instead of 50.
# GC + resolver re-init is ~1-2s of dead time; httplib2 only fragments under
# sustained load and is safe well past 50 iterations.
_RESOLVER_RESET_INTERVAL = 100
_MAX_FETCH_FAILURES = 5
_QUEUE_REFILL_BATCH_SIZE = 1000
_AUTO_REFRESH_DRAIN_WAIT_SECONDS = 8 * 60 * 60
_AUTO_REFRESH_DRAIN_POLL_SECONDS = 300
_AUTO_REFRESH_QUEUE_NOT_DRAINED_SQLSTATE = "VQ001"


def _fetch_creator_sync_health(client) -> dict[str, int]:
    response = client.rpc("get_creator_sync_health_v2").execute()
    rows = response.data or []
    if len(rows) != 1:
        raise RuntimeError("Unexpected creator sync health response")

    row = rows[0]
    return {
        "ready_jobs": int(row.get("ready_jobs") or 0),
        "retry_delayed_jobs": int(row.get("retry_delayed_jobs") or 0),
        "processing_jobs": int(row.get("processing_jobs") or 0),
    }


def _refill_creator_sync_queue(client: Client, remaining_jobs: int) -> int:
    limit = min(_QUEUE_REFILL_BATCH_SIZE, remaining_jobs)
    response = client.rpc(
        "enqueue_creator_syncs",
        {
            "p_limit": limit,
            "p_min_subscribers": 10000,
            "p_max_queue": 10000,
            "p_dry_run": False,
        },
    ).execute()
    if not isinstance(response.data, list):
        raise TypeError("Queue refill RPC returned no usable result")

    selected = 0
    for row in response.data:
        if (
            not isinstance(row, dict)
            or type(row.get("selected")) is not int
            or row["selected"] < 0
            or row.get("dry_run") is not False
        ):
            raise RuntimeError("Queue refill RPC returned an invalid admission count")
        selected += row["selected"]
    if selected > limit:
        raise RuntimeError("Queue refill RPC exceeded the remaining admission budget")
    logger.info(
        "Shared scheduler refill: %d queued, batch limit=%d, remaining job budget=%d",
        selected,
        limit,
        remaining_jobs,
    )
    return selected


# ── Main entry point ──────────────────────────────────────────────────────────


async def run(
    max_jobs: int = _DEFAULT_MAX_JOBS,
    max_empty_polls: int = _DEFAULT_MAX_EMPTY_POLLS,
    *,
    refresh_creator_ids: Optional[list[str]] = None,
    refresh_auto: bool = False,
    refresh_dry_run: bool = True,
    availability_doctor: bool = False,
    refill_queue: bool = True,
) -> None:
    """
    Run the creator worker loop in-process for Kaggle.

    Uses KeyPool for round-robin API key rotation on quota exhaustion.
    Resets YouTubeResolver every _RESOLVER_RESET_INTERVAL jobs for
    httplib2 memory management.

    Args:
        max_jobs:        Stop after processing this many jobs.
        max_empty_polls: Stop after this many consecutive empty queue polls.
        refresh_creator_ids: After the normal queue drains, optionally pilot up to five IDs.
        refresh_auto: After pending and processing jobs drain, select a bounded refresh batch.
            Wait up to eight hours for delayed retries before skipping automatic refresh.
        refresh_dry_run: Preview the remaining-capacity pilot unless explicitly False.
        availability_doctor: Check one availability batch after the active queue drains.
        refill_queue: When normal polling finds no ready job, admit eligible 10K+ creators
            through the shared queue-capped scheduler, up to the remaining job budget.
            Explicit refresh pilots disable refills to preserve their preview/apply scope.
    """
    import worker.creator_worker as _cw

    if refresh_creator_ids is not None:
        if refresh_auto:
            raise ValueError("Choose either refresh_creator_ids or refresh_auto, not both")
        if not 1 <= len(refresh_creator_ids) <= 5:
            raise ValueError("Refresh pilot requires one to five creator IDs")
        refresh_creator_ids = list(dict.fromkeys(str(UUID(value)) for value in refresh_creator_ids))
    refresh_enabled = refresh_auto or refresh_creator_ids is not None
    refill_enabled = refill_queue and not refresh_enabled
    starting_metrics = copy(metrics)
    stop_reason = ""

    # ── Build key pool from env ───────────────────────────────────────────────
    key_pool = KeyPool.from_env()
    logger.info("🚀 Kaggle Creator Worker starting")
    logger.info(
        "   max_jobs=%d  max_empty_polls=%d  resolver_reset=%d  keys=%d",
        max_jobs,
        max_empty_polls,
        _RESOLVER_RESET_INTERVAL,
        len(key_pool.slots),
    )
    logger.info(
        "   shared_queue_refills=%s%s",
        refill_enabled,
        " (disabled for explicit refresh pilot)" if refresh_enabled else "",
    )

    # ── Initialise Supabase + resolver ────────────────────────────────────────
    await init()
    _cw.youtube_resolver = key_pool.current_resolver()

    jobs_processed = 0
    empty_polls = 0
    fetch_failures = 0
    refill_attempted = False
    refresh_pilot_active = False
    refresh_pilot_job_ids: list[str] = []
    auto_refresh_drain_started_at: Optional[float] = None
    start_time = time.time()

    while (
        not stop_event.is_set()
        and not key_pool.all_exhausted_event.is_set()
        and jobs_processed < max_jobs
    ):

        # ── Periodic resolver reset (httplib2 memory management) ─────────────
        if jobs_processed > 0 and jobs_processed % _RESOLVER_RESET_INTERVAL == 0:
            logger.info(
                "🔄 Resetting YouTubeResolver after %d jobs (httplib2 flush)", jobs_processed
            )
            _cw.youtube_resolver = None
            gc.collect()
            _cw.youtube_resolver = key_pool.current_resolver()
            logger.info("✅ Memory flushed and Resolver re-initialized")

        # ── Fetch next job ────────────────────────────────────────────────────
        try:
            if refresh_pilot_active:
                jobs = _fetch_pending_jobs(
                    batch_size=1,
                    creator_ids=refresh_pilot_job_ids,
                    source="unknown_activity_refresh",
                    raise_on_error=True,
                )
            else:
                jobs = _fetch_pending_jobs(batch_size=1, raise_on_error=True)
            fetch_failures = 0
        except Exception as error:
            empty_polls = 0
            fetch_failures += 1
            logger.warning(
                "Queue fetch failed (%d/%d): %s",
                fetch_failures,
                _MAX_FETCH_FAILURES,
                error,
            )
            if fetch_failures >= _MAX_FETCH_FAILURES:
                logger.error("Stopping worker because queue reads are unavailable, not empty")
                stop_reason = "Queue reads failed"
                break
            await asyncio.sleep(min(30 * (2 ** (fetch_failures - 1)), 300))
            continue

        if not jobs:
            if (
                refill_enabled
                and not refill_attempted
                and not stop_event.is_set()
                and not key_pool.all_exhausted_event.is_set()
            ):
                refill_attempted = True
                try:
                    if _cw.supabase_client is None:
                        raise RuntimeError("Supabase client is not initialized")
                    queued = _refill_creator_sync_queue(
                        _cw.supabase_client, max_jobs - jobs_processed
                    )
                except Exception:
                    logger.exception(
                        "Queue refill failed; not retrying an uncertain enqueue outcome. "
                        "Inspect recent priority_enqueue jobs before another run."
                    )
                    stop_reason = "Queue refill failed; enqueue outcome may be unknown"
                    break
                if queued:
                    empty_polls = 0
                    continue
            empty_polls += 1
            phase_empty_limit = 1 if refresh_pilot_active else max_empty_polls
            if empty_polls >= phase_empty_limit:
                remaining_jobs = max_jobs - jobs_processed
                if (
                    refresh_auto
                    and not refresh_pilot_active
                    and remaining_jobs > 0
                    and not stop_event.is_set()
                    and not key_pool.all_exhausted_event.is_set()
                ):
                    try:
                        if _cw.supabase_client is None:
                            raise RuntimeError("Supabase client is not initialized")
                        queue_health = _fetch_creator_sync_health(_cw.supabase_client)
                    except Exception as error:
                        logger.error(
                            "Skipping automatic refresh because queue health is unavailable: %s",
                            error,
                        )
                        stop_reason = "Queue health unavailable; automatic refresh skipped"
                        break

                    unfinished_jobs = (
                        queue_health["ready_jobs"]
                        + queue_health["retry_delayed_jobs"]
                        + queue_health["processing_jobs"]
                    )
                    if unfinished_jobs:
                        if auto_refresh_drain_started_at is None:
                            auto_refresh_drain_started_at = time.monotonic()
                        wait_elapsed = time.monotonic() - auto_refresh_drain_started_at
                        if wait_elapsed >= _AUTO_REFRESH_DRAIN_WAIT_SECONDS:
                            logger.warning(
                                "Skipping automatic refresh after %.1f hours; "
                                "%d pending and %d processing jobs remain",
                                wait_elapsed / 3600,
                                queue_health["ready_jobs"] + queue_health["retry_delayed_jobs"],
                                queue_health["processing_jobs"],
                            )
                            stop_reason = "Automatic refresh skipped; creator queue did not drain"
                            break

                        wait_seconds = (
                            _AUTO_REFRESH_DRAIN_POLL_SECONDS
                            if queue_health["retry_delayed_jobs"]
                            else 30
                        )
                        logger.info(
                            "Waiting before automatic refresh: %d ready, %d retry-delayed, "
                            "%d processing; checking again in %ds",
                            queue_health["ready_jobs"],
                            queue_health["retry_delayed_jobs"],
                            queue_health["processing_jobs"],
                            wait_seconds,
                        )
                        empty_polls = phase_empty_limit - 1
                        await asyncio.sleep(wait_seconds)
                        continue

                    auto_refresh_drain_started_at = None

                if (
                    not refresh_pilot_active
                    and refresh_enabled
                    and remaining_jobs > 0
                    and not stop_event.is_set()
                    and not key_pool.all_exhausted_event.is_set()
                ):
                    pilot_ids = (
                        refresh_creator_ids[: min(5, remaining_jobs)]
                        if refresh_creator_ids is not None
                        else None
                    )
                    rpc_name = (
                        "enqueue_unknown_activity_refreshes"
                        if pilot_ids is not None
                        else "enqueue_unknown_activity_refresh_batch_after_drain"
                    )
                    rpc_params = (
                        {
                            "p_creator_ids": pilot_ids,
                            "p_dry_run": refresh_dry_run is not False,
                            "p_max_queue": 1000,
                        }
                        if pilot_ids is not None
                        else {
                            "p_limit": min(5, remaining_jobs),
                            "p_dry_run": refresh_dry_run is not False,
                            "p_max_queue": 1000,
                        }
                    )
                    rpc_started_at = time.monotonic()
                    try:
                        preview = _cw.supabase_client.rpc(rpc_name, rpc_params).execute()
                    except Exception as error:
                        if (
                            refresh_auto
                            and getattr(error, "code", None)
                            == _AUTO_REFRESH_QUEUE_NOT_DRAINED_SQLSTATE
                        ):
                            logger.info(
                                "Creator queue changed before automatic refresh; "
                                "returning to FIFO polling"
                            )
                            empty_polls = 0
                            auto_refresh_drain_started_at = None
                            continue

                        stop_reason = "Refresh enqueue failed; apply outcome may be unknown"
                        logger.warning(
                            "Refresh pilot %s RPC failed after %.1fs; stopping refresh phase "
                            "without retry: %s",
                            "automatic" if refresh_auto else "allowlist",
                            time.monotonic() - rpc_started_at,
                            error,
                        )
                        if refresh_dry_run is False:
                            if refresh_auto:
                                logger.warning(
                                    "Enqueue outcome is unknown; inspect recent jobs with "
                                    "source unknown_activity_refresh before another apply run"
                                )
                            else:
                                logger.warning(
                                    "Enqueue outcome is unknown; inspect creator_sync_jobs for "
                                    "the allowlisted IDs before another apply run"
                                )
                        break
                    logger.info(
                        "Refresh pilot %s RPC completed in %.1fs",
                        "automatic" if refresh_auto else "allowlist",
                        time.monotonic() - rpc_started_at,
                    )
                    pilot_rows = preview.data or []
                    logger.info(
                        "Unknown-activity refresh preview (remaining job budget=%d): %s",
                        remaining_jobs,
                        pilot_rows,
                    )
                    if refresh_dry_run is not False:
                        stop_reason = "Refresh preview completed (dry run)"
                        break
                    refresh_pilot_job_ids = [
                        row["creator_id"] for row in pilot_rows if row.get("creator_id")
                    ]
                    if refresh_pilot_job_ids:
                        refresh_pilot_active = True
                        empty_polls = 0
                        logger.info(
                            "Starting targeted refresh phase for %d creator(s); %d job slots remain",
                            len(refresh_pilot_job_ids),
                            remaining_jobs,
                        )
                        continue
                    logger.info("No eligible unknown-activity pilot jobs were enqueued")
                if availability_doctor and not refresh_pilot_active and not stop_event.is_set():
                    from worker.creator_availability import check_candidates

                    try:
                        if _cw.supabase_client is None or _cw.youtube_resolver is None:
                            raise RuntimeError(
                                "Availability doctor dependencies are not initialized"
                            )
                        checked = await check_candidates(
                            _cw.supabase_client, _cw.youtube_resolver, apply=True, after_drain=True
                        )
                        if checked:
                            metrics.youtube_credits_used += 1
                        logger.info("Availability doctor checked %d creator(s)", len(checked))
                    except Exception:
                        logger.exception("Availability doctor failed; no automatic retry this run")
                stop_reason = (
                    "Refresh pilot has no currently eligible jobs; delayed retries may remain"
                    if refresh_pilot_active
                    else "No currently eligible jobs returned; delayed retries or processing jobs may remain"
                )
                logger.info("%s (after %d polls)", stop_reason, empty_polls)
                break
            backoff = min(30 * (2 ** (empty_polls - 1)), 300)
            logger.info(
                "No currently eligible jobs (%d/%d) - sleeping %ds",
                empty_polls,
                max_empty_polls,
                backoff,
            )
            await asyncio.sleep(backoff)
            continue

        empty_polls = 0
        refill_attempted = False
        job = jobs[0]

        try:
            job_type = job.get("job_type", "sync_stats")
            if job_type == "resolve_and_add":
                job_coro = _cw.handle_resolve_and_add_job(
                    job_id=job["id"],
                    input_query=job.get("input_query") or "",
                    job_number=jobs_processed + 1,
                )
            else:
                job_coro = handle_sync_job(
                    job_id=job["id"],
                    creator_id=job["creator_id"],
                    job_number=jobs_processed + 1,
                    retry_count=job.get("retry_count", 0),
                    source=job.get("source"),
                )
            result = await asyncio.wait_for(
                job_coro,
                timeout=90,
            )
            jobs_processed += 1
            key_pool.record_job()
            status = "✅" if result else "⚠️"
            logger.info(
                "%s Job %d done | key_slot=%d jobs_on_key=%d quota=%d/%d (%.1f%%)",
                status,
                jobs_processed,
                key_pool._index,
                key_pool.current_slot.jobs_processed,
                metrics.youtube_credits_used,
                YOUTUBE_DAILY_QUOTA,
                metrics.quota_percentage(),
            )

        except asyncio.TimeoutError:
            jobs_processed += 1
            # Note: Timeouts are not recorded against the current key's job count,
            # as the timeout represents a network/processing failure, not a successful
            # API call. This avoids penalizing the key pool's rotation logic.
            logger.warning("⏱  Job %d timed out after 90s — continuing", jobs_processed)

        except Exception as e:
            from services.youtube_errors import QuotaExceededException

            if isinstance(e, QuotaExceededException):
                logger.warning(
                    "⏸  Quota exhausted on key slot %d (...%s) — attempting rotation",
                    key_pool._index,
                    key_pool.current_slot.api_key[-6:],
                )
                rotated = key_pool.mark_exhausted_and_rotate()
                if rotated:
                    # Swap resolver to new key
                    _cw.youtube_resolver = None
                    gc.collect()
                    _cw.youtube_resolver = key_pool.current_resolver()
                    logger.info(
                        "  ↩️  Re-queuing job %s for retry on new key",
                        job["id"],
                    )
                    # Don't increment jobs_processed — re-fetch same job next iteration
                    # (it was marked failed with retry_at, bootstrap will re-queue it,
                    #  or we can re-fetch immediately by continuing without incrementing)
                    continue
                else:
                    logger.error("  🛑 All keys exhausted — stopping worker")
                    stop_reason = "All API keys exhausted"
                    break
            else:
                jobs_processed += 1
                logger.exception("❌ Job %d raised: %s", jobs_processed, e)

    # ── Final summary + refresh hero stats ───────────────────────────────────
    elapsed = time.time() - start_time
    if not stop_reason:
        if stop_event.is_set():
            stop_reason = "Stop requested"
        elif key_pool.all_exhausted_event.is_set():
            stop_reason = "All API keys exhausted"
        else:
            stop_reason = "Job limit reached"
    run_metrics = copy(metrics)
    for metric_name in (
        "syncs_processed",
        "syncs_partial",
        "syncs_not_written",
        "resolves_processed",
        "syncs_failed",
        "api_errors",
        "video_intelligence_fetch_errors",
        "video_snapshots_saved",
        "video_snapshot_write_errors",
        "video_snapshot_schema_skips",
    ):
        setattr(
            run_metrics,
            metric_name,
            getattr(metrics, metric_name) - getattr(starting_metrics, metric_name),
        )

    try:
        # The coverage snapshot is a small operational summary. Materialized
        # view refreshes scan large creator datasets and have timed out in the
        # Kaggle run, so keep them out of the normal worker path by default.
        if jobs_processed > 0:
            try:
                from db import refresh_creator_sync_coverage, refresh_hero_stats_cache

                coverage_refreshed = refresh_creator_sync_coverage()
                if coverage_refreshed:
                    logger.info("[Creator Sync Coverage] Snapshot refreshed")
                else:
                    logger.warning("[Creator Sync Coverage] Refresh did not complete")

                refresh_views = os.environ.get(
                    "KAGGLE_REFRESH_MATERIALIZED_VIEWS", "false"
                ).strip().lower() in {"1", "true", "yes", "on"}
                if refresh_views:
                    logger.info("[Hero Stats Cache] Refreshing after %d jobs...", jobs_processed)
                    result = refresh_hero_stats_cache()
                    if result.get("success"):
                        logger.info(
                            "[Hero Stats Cache] ✅ Refreshed: %s",
                            result.get("materialized_views"),
                        )
                    else:
                        logger.warning(
                            "[Hero Stats Cache] ⚠️  Refresh failed: %s",
                            result.get("error"),
                        )
                else:
                    logger.info(
                        "[Hero Stats Cache] Skipping materialized view refresh; "
                        "set KAGGLE_REFRESH_MATERIALIZED_VIEWS=true to opt in"
                    )
            except Exception as e:
                logger.warning("[Worker maintenance] Refresh exception: %s", e)

        if os.environ.get("KAGGLE_REPORT_VIDEO_SNAPSHOT_HEALTH", "").strip().lower() in {
            "1",
            "true",
            "yes",
            "on",
        }:
            try:
                health = _cw.get_recent_video_snapshot_health()
                if health is not None:
                    logger.info(
                        "[Video Snapshot Health] %s (stale means at least 7 days old)", health
                    )
                else:
                    logger.info(
                        "[Video Snapshot Health] No report available; inspect warnings and allowlist"
                    )
            except Exception as error:
                logger.warning("[Video Snapshot Health] Report failed: %s", error)

        # Log text summary
        logger.info("=" * 60)
        logger.info("Kaggle worker finished")
        logger.info("  Stop reason    : %s", stop_reason)
        logger.info("  Jobs processed : %d", jobs_processed)
        logger.info("  Uptime         : %.0fs (%.1f min)", elapsed, elapsed / 60)
        logger.info(
            "  Full core syncs : %d",
            run_metrics.syncs_processed
            - run_metrics.syncs_partial
            - run_metrics.syncs_not_written
            - run_metrics.resolves_processed,
        )
        logger.info("  Partial syncs  : %d", run_metrics.syncs_partial)
        logger.info("  Creator snapshots not written : %d", run_metrics.syncs_not_written)
        logger.info("  Resolved requests : %d", run_metrics.resolves_processed)
        logger.info("  Failed         : %d", run_metrics.syncs_failed)
        logger.info("  API errors     : %d", run_metrics.api_errors)
        logger.info("  Recent-video fetch errors : %d", run_metrics.video_intelligence_fetch_errors)
        logger.info("  Video snapshots saved : %d", run_metrics.video_snapshots_saved)
        logger.info("  Video snapshot write errors : %d", run_metrics.video_snapshot_write_errors)
        logger.info("  Video snapshot schema skips : %d", run_metrics.video_snapshot_schema_skips)
        logger.info(
            "  YT Quota used  : %d / %d (%.2f%%)",
            metrics.youtube_credits_used,
            YOUTUBE_DAILY_QUOTA,
            metrics.quota_percentage(),
        )
        logger.info("Key pool summary:\n%s", key_pool.summary())
        logger.info("=" * 60)
    finally:
        # Always display visual report if in Kaggle, even if logging failed
        _display_final_report(jobs_processed, elapsed, key_pool, run_metrics, stop_reason)


# ── Notebook convenience: run directly with %run kaggle_worker.py ─────────────
if __name__ == "__main__":
    asyncio.run(run(max_jobs=6000))
