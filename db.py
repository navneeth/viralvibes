"""
Database operations module.
Handles Supabase client initialization, logging setup, and caching functionality.
"""

from __future__ import annotations

import io
import json
import logging
import os
import random
import re
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Literal, NamedTuple, Optional, Protocol, Tuple

from supabase import Client, create_client
from supabase.client import ClientOptions
from tenacity import (
    before_sleep_log,
    retry,
    retry_if_exception,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
    wait_exponential_jitter,
)

from constants import (
    BROWSEABLE_SYNC_STATUSES,
    CREATOR_REDISCOVERY_THRESHOLD_DAYS,
    CREATOR_SYNC_JOBS_TABLE,
    CREATOR_TABLE,
    CREATOR_UPDATE_INTERVAL_DAYS,
    CREATOR_WORKER_MAX_RETRIES,
    CREATOR_WORKER_RETRY_BASE,
    PLAYLIST_JOBS_TABLE,
    PLAYLIST_STATS_TABLE,
    SIGNUPS_TABLE,
    USER_FAVOURITE_CREATORS_TABLE,
    USER_FAVOURITE_LISTS_TABLE,
    JobStatus,
)
from utils import (
    compute_dashboard_id,
    deserialize_dataframe,
    normalize_category_name,
    safe_get_value,
)
from validators import ChannelIDValidator

# Use a dedicated DB logger
logger = logging.getLogger("vv_db")
CREATOR_SYNC_ACTIVE_LOOKUP_BATCH_SIZE = 100
CREATOR_SYNC_TERMINAL_COOLDOWN = timedelta(days=7)


# ==============================================================
# 🔄 Transient-error retry helpers
# ==============================================================
# Supabase runs over HTTP/2 with keep-alive.  In serverless environments the
# peer can close idle sockets between invocations; the client discovers the
# dead connection only on the next send() and raises a transport error.
#
# We split the retry policy into two tiers:
#
#   _is_transient_disconnect  — errors proven to occur BEFORE dispatch.
#     Safe to retry for reads AND writes because the server never processed
#     the request.  Wrapped by _db_execute() and used everywhere by default.
#
#   _is_transient_transport_readonly  — broader transport failures that may
#     have partially reached the server (WriteError, ReadTimeout, etc.).
#     Only safe to retry for idempotent reads.  Wrapped by
#     _db_execute_readonly() and used at explicit call sites.
#
# Non-transport exceptions (PostgREST errors, auth failures, application
# bugs) are NEVER retried so we don't mask genuine failures.  Matching is
# by class name to survive vendored httpx/httpcore differences across
# deploy targets.


def _is_transient_disconnect(exc: BaseException) -> bool:
    """Match errors that are provably pre-dispatch — safe for reads AND writes."""

    def _matches(e: BaseException) -> bool:
        # httpx.RemoteProtocolError: server closed the connection during a
        # keep-alive idle window before receiving our request.
        if type(e).__name__ == "RemoteProtocolError" or "Server disconnected" in str(e):
            return True
        # ConnectError / ConnectTimeout: TCP connection never established,
        # by definition nothing reached the server.
        if type(e).__name__ in ("ConnectError", "ConnectTimeout"):
            return True
        # h2 concurrent-stream thread-safety errors: the vendored h2 library
        # mutates its stream dict while another thread is iterating it.  These
        # RuntimeErrors are NOT wrapped into RemoteProtocolError so they bypass
        # the check above.  After such a failure httpcore drops the broken
        # connection; a retry gets a fresh one.
        # Also covers hpack/table.py: the HPACK dynamic table is a deque shared
        # across multiplexed HTTP/2 streams; concurrent header encoding produces
        # "deque mutated during iteration" — same class of bug, same fix.
        if (
            isinstance(e, RuntimeError)
            and "iteration" in str(e)
            and ("dictionary" in str(e) or "deque" in str(e))
        ):
            return True
        # httpcore HTTP/2 stream-bookkeeping bug: a non-200 response (e.g.
        # 206 Partial Content) can cause _response_closed() to try to delete
        # a stream_id that was already removed from self._events, raising
        # KeyError(<stream_id>).  RFC 7540 §5.1.1: client-initiated HTTP/2
        # stream IDs are always positive ODD integers (1, 3, 5, …).  No
        # application dict key produced by our own code fits that shape, so
        # the check is specific to httpcore's stream state machine.  The
        # connection is corrupt after this; treat it as a transient disconnect
        # so the retry opens a fresh connection.
        if (
            isinstance(e, KeyError)
            and e.args
            and isinstance(e.args[0], int)
            and e.args[0] > 0
            and e.args[0] % 2 == 1  # HTTP/2 client stream IDs are always odd
        ):
            return True
        return False

    return _matches(exc) or (exc.__cause__ is not None and _matches(exc.__cause__))


def _is_read_timeout_error(exc: BaseException) -> bool:
    """Return True for an HTTP client read timeout, including wrapped causes."""
    current: BaseException | None = exc
    while current is not None:
        if type(current).__name__ == "ReadTimeout":
            return True
        current = current.__cause__ or current.__context__
    return False


def _is_transient_transport_readonly(exc: BaseException) -> bool:
    """Broader transport-error match — ONLY safe for idempotent reads.

    Includes WriteError / ReadError / ReadTimeout on top of the pre-dispatch
    set.  A WriteError can fire after some bytes reached the server, so a
    blind retry on a mutation could duplicate rows; callers must guarantee
    the operation is a pure read (SELECT, GET, RPC without side effects).

    Also matches transient upstream-gateway errors wrapped in postgrest.APIError
    (Cloudflare 520-524 when Supabase origin is unreachable, Kong 502/503/504
    when Supabase's own gateway times out to PostgREST/Postgres).  postgrest-py
    can't parse the non-JSON error body and wraps it as APIError with the
    numeric status in .code.
    """
    if _is_transient_disconnect(exc):
        return True
    if _is_transient_upstream_gateway_error(exc):
        return True

    def _matches(e: BaseException) -> bool:
        return type(e).__name__ in (
            "WriteError",
            "WriteTimeout",
            "ReadError",
            "ReadTimeout",
        )

    return _matches(exc) or (exc.__cause__ is not None and _matches(exc.__cause__))


def _is_transient_readonly_without_read_timeout(exc: BaseException) -> bool:
    """Retry transient read failures except client read timeouts on listings."""
    return not _is_read_timeout_error(exc) and _is_transient_transport_readonly(exc)


# HTTP status codes returned by an upstream gateway (Supabase's Kong or
# Cloudflare in front of it) when the request never got a normal response
# from Postgres:
#   502  Bad Gateway            (Kong ↔ PostgREST)
#   503  Service Unavailable    (Supabase overload)
#   504  Gateway Timeout        (Kong timed out waiting for PostgREST)
#   520  Unknown Error          (Cloudflare)
#   521  Web Server Is Down     (Cloudflare)
#   522  Connection Timed Out   (Cloudflare)
#   523  Origin Is Unreachable  (Cloudflare)
#   524  A Timeout Occurred     (Cloudflare)
#
# All of these are transient upstream failures worth a small retry.  They can
# happen post-dispatch (esp. 503/504/520/524), so callers must guarantee the
# operation is idempotent; use with _db_execute_readonly, never _db_execute.
_TRANSIENT_UPSTREAM_HTTP_CODES = frozenset({502, 503, 504, 520, 521, 522, 523, 524})


def _is_transient_upstream_gateway_error(exc: BaseException) -> bool:
    """True for postgrest.APIError wrapping a transient upstream 5xx.

    postgrest-py raises APIError with the raw non-JSON body in .details and
    the numeric HTTP status in .code.  Application-level PostgREST errors
    (bad SQL, missing column, RLS denial) use string codes like 'PGRST116'
    or Postgres SQL states like '42883' — never these HTTP status codes —
    so matching on the numeric code range is precise and won't retry
    genuine bugs.
    """
    if type(exc).__name__ != "APIError":
        return False
    code = getattr(exc, "code", None)
    try:
        return int(code) in _TRANSIENT_UPSTREAM_HTTP_CODES
    except (TypeError, ValueError):
        return False


# Backwards-compatible alias for external callers (db_lists._rpc_with_retry).
_is_cf_upstream_5xx = _is_transient_upstream_gateway_error


# ---------------------------------------------------------------------------
# HTTP/2 disconnect retry configuration
# Extracted as constants so the policy can be tuned without code changes if
# Supabase connection-pool behaviour or service latency characteristics change.
# ---------------------------------------------------------------------------
_DISCONNECT_RETRY_ATTEMPTS = 3  # 1 original attempt + 2 retries
_DISCONNECT_RETRY_INITIAL_S = 0.5  # min wait — gives httpcore time to evict the stale connection
_DISCONNECT_RETRY_MAX_S = 2.0  # upper cap per retry interval
_DISCONNECT_RETRY_JITTER_S = 0.5  # random addend to spread retries and avoid synchronized spikes

# ---------------------------------------------------------------------------
# Client-side request timeout
# ---------------------------------------------------------------------------
# Without an explicit timeout, postgrest-py/httpx will happily wait on a slow
# or hung upstream far longer than any user is willing to stare at a page.
# Observed incident: a single get_creators() call took 362s to fail because
# each of the 3 retry attempts was allowed to hang indefinitely before the
# transport finally raised ReadTimeout. Capping this at the client means the
# *worst case* total time for a call that retries 3x is roughly
# 3 * _SUPABASE_TIMEOUT_S + backoff (~30-40s) instead of unbounded — the
# frontend/reverse-proxy timeout should still be set shorter than that so the
# user gets a fast, honest error rather than a hung page.
_DEFAULT_SUPABASE_TIMEOUT_S = 10.0
_DEFAULT_SUPABASE_MAX_CONCURRENT_REQUESTS = 20


def _read_positive_env(
    var_name: str, default: float, *, cast: type = float, min_value: float = 0.1
) -> float:
    """Parse a positive numeric env var, falling back to default on any error.

    Returning to a sane default (with a WARNING) is preferable to raising at
    module import — bad config would otherwise take the whole app down
    instead of surfacing as a controlled error at query time.
    """
    raw = os.environ.get(var_name)
    if raw is None:
        return default
    try:
        parsed = cast(raw)
    except (TypeError, ValueError):
        logger.warning(
            "%s=%r is not a valid %s; using default %s",
            var_name,
            raw,
            cast.__name__,
            default,
        )
        return default
    if parsed < min_value:
        logger.warning(
            "%s=%s is below the safe minimum %s; using default %s",
            var_name,
            parsed,
            min_value,
            default,
        )
        return default
    return parsed


_SUPABASE_TIMEOUT_S = _read_positive_env(
    "SUPABASE_TIMEOUT_S", _DEFAULT_SUPABASE_TIMEOUT_S, cast=float, min_value=0.5
)

# ---------------------------------------------------------------------------
# Outbound request concurrency limiter
# ---------------------------------------------------------------------------
# Vercel Fluid compute can route many concurrent requests into the same warm
# process, and all of them share the single module-level `supabase_client`
# (and therefore a small number of underlying HTTP/2 connections). Without a
# cap, a burst of concurrent page loads (or a scraper hitting many distinct
# filter combinations at once) can exceed the HTTP/2 client's own concurrent
# stream ceiling (httpcore's "Max outbound streams is 100, 100 open"), which
# then cascades into dropped connections and a retry storm for every other
# in-flight request on the same instance.
#
# This semaphore caps how many Supabase calls this *process* may have
# in-flight at once, regardless of how many concurrent page requests land on
# it. Tune via SUPABASE_MAX_CONCURRENT_REQUESTS; keep it comfortably below
# the HTTP/2 stream ceiling (100) to leave headroom for retries. db_lists.py
# imports this same semaphore so facet/list RPCs count against one shared cap.
#
# The semaphore is acquired PER RETRY ATTEMPT (inside _db_execute) so a
# request sleeping in tenacity backoff does not hold a slot — an earlier
# design that wrapped the whole retry() in `with _supabase_request_semaphore`
# would let sleeping retries starve fresh healthy requests.
_SUPABASE_MAX_CONCURRENT_REQUESTS = int(
    _read_positive_env(
        "SUPABASE_MAX_CONCURRENT_REQUESTS",
        _DEFAULT_SUPABASE_MAX_CONCURRENT_REQUESTS,
        cast=int,
        min_value=1,
    )
)
_supabase_request_semaphore = threading.BoundedSemaphore(_SUPABASE_MAX_CONCURRENT_REQUESTS)

_with_disconnect_retry = retry(
    retry=retry_if_exception(_is_transient_disconnect),
    stop=stop_after_attempt(_DISCONNECT_RETRY_ATTEMPTS),
    # Jittered exponential backoff: initial * 2^attempt + random(0, jitter).
    # The 0.5 s floor gives the httpcore connection pool enough time to evict
    # a broken HTTP/2 connection before the next attempt reuses the same pool.
    wait=wait_exponential_jitter(
        initial=_DISCONNECT_RETRY_INITIAL_S,
        max=_DISCONNECT_RETRY_MAX_S,
        jitter=_DISCONNECT_RETRY_JITTER_S,
    ),
    before_sleep=before_sleep_log(logger, logging.WARNING),
    reraise=True,
)

_with_readonly_retry = retry(
    retry=retry_if_exception(_is_transient_transport_readonly),
    stop=stop_after_attempt(_DISCONNECT_RETRY_ATTEMPTS),
    wait=wait_exponential_jitter(
        initial=_DISCONNECT_RETRY_INITIAL_S,
        max=_DISCONNECT_RETRY_MAX_S,
        jitter=_DISCONNECT_RETRY_JITTER_S,
    ),
    before_sleep=before_sleep_log(logger, logging.WARNING),
    reraise=True,
)

_with_readonly_retry_without_read_timeout = retry(
    retry=retry_if_exception(_is_transient_readonly_without_read_timeout),
    stop=stop_after_attempt(_DISCONNECT_RETRY_ATTEMPTS),
    wait=wait_exponential_jitter(
        initial=_DISCONNECT_RETRY_INITIAL_S,
        max=_DISCONNECT_RETRY_MAX_S,
        jitter=_DISCONNECT_RETRY_JITTER_S,
    ),
    before_sleep=before_sleep_log(logger, logging.WARNING),
    reraise=True,
)


def _db_execute(fn):
    """Invoke a zero-arg callable that runs a postgrest-py query, retrying
    once on transient HTTP/2 server-disconnect errors.  Always returns the
    query result directly — never a callable.

    Safe for reads AND writes: only retries errors proven to occur before
    the server dispatched the request.

    Usage::

        _db_execute(lambda: supabase_client.rpc("my_rpc").execute())
    """

    def _attempt():
        # Acquire per-attempt so tenacity's backoff sleep does NOT hold a
        # concurrency slot; sleeping retries would otherwise starve fresh
        # healthy requests when the DB is under load.
        with _supabase_request_semaphore:
            return fn()

    return _with_disconnect_retry(_attempt)()


def _db_execute_readonly(fn):
    """Like _db_execute() but with a broader transient-error match.

    ONLY use for idempotent reads (SELECT, RPC without side effects).  Also
    retries on WriteError / ReadError / ReadTimeout which may fire after the
    server already received some of the request bytes — retrying such an
    operation would be unsafe for INSERT / UPDATE / UPSERT.
    """

    def _attempt():
        with _supabase_request_semaphore:
            return fn()

    return _with_readonly_retry(_attempt)()


def _db_execute_readonly_without_read_timeout(fn):
    """Retry transient idempotent reads except client read timeouts.

    Listing queries can be expensive on a large table. Retrying a client
    read timeout can leave overlapping work on the database, so those are
    handled as degraded results by the caller instead.
    """

    def _attempt():
        with _supabase_request_semaphore:
            return fn()

    return _with_readonly_retry_without_read_timeout(_attempt)()


# ==============================================================
# 🧩 Protocol-based Dependency Injection
# ==============================================================


class SupabaseLike(Protocol):
    """Protocol to allow fake/mocked Supabase clients in tests."""

    def table(self, name: str) -> Any: ...


# Global Supabase client# Global Supabase client
supabase_client: Optional[SupabaseLike] = None


def set_supabase_client(client: SupabaseLike) -> None:
    """Dependency injection hook for tests."""
    global supabase_client
    supabase_client = client
    logger.info("[DB] Supabase client overridden")


def setup_logging():
    """Configure logging for the application.

    This function should be called at application startup.
    It configures the logging format and level.
    """
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=4, max=10),
    reraise=True,
)
def init_supabase() -> Optional[Client]:
    """Initialize Supabase client with retry logic and proper error handling.

    Returns:
        Optional[Client]: Supabase     Credential resolution order (first non-empty value wins):
        1. SUPABASE_SERVICE_KEY        — worker / Kaggle context (broader permissions)
        2. NEXT_PUBLIC_SUPABASE_ANON_KEY — web-app / GitHub Actions fallback

    Both paths normalise into os.environ *before* this function is called.
    Use ``secrets_loader.load_secrets()`` at your entry-point to ensure that.

    Returns:
        Optional[Client]: Supabase client if initialization succeeds, None otherwise

    Note:
        - Retries up to 3 times with exponential backoff
        - Returns None instead of raising exceptions
        - Logs errors for debugging
    """
    global supabase_client

    # Return existing client if already initialized
    if supabase_client is not None:
        return supabase_client

    _url_names = ["NEXT_PUBLIC_SUPABASE_URL", "SUPABASE_URL"]
    url = next((os.environ[n] for n in _url_names if os.environ.get(n)), "")

    # Prefer the service key (worker / Kaggle / Vercel); fall back to the anon key
    # (local dev / CI).  Two naming conventions are in use across environments:
    #   SUPABASE_SERVICE_KEY       — legacy name used by secrets_loader.py / Kaggle
    #   SUPABASE_SERVICE_ROLE_KEY  — standard Supabase / Vercel dashboard name
    _key_names = [
        "SUPABASE_SERVICE_KEY",
        "SUPABASE_SERVICE_ROLE_KEY",
        "NEXT_PUBLIC_SUPABASE_ANON_KEY",
        "SUPABASE_ANON_KEY",
    ]
    key = key_source = ""
    for _name in _key_names:
        if _val := os.environ.get(_name, ""):
            key, key_source = _val, _name
            break

    if not url or not key:
        logger.warning(
            "Missing Supabase environment variables. Need URL "
            "(NEXT_PUBLIC_SUPABASE_URL or SUPABASE_URL) and key "
            "(SUPABASE_SERVICE_ROLE_KEY, SUPABASE_SERVICE_KEY, "
            "NEXT_PUBLIC_SUPABASE_ANON_KEY, or SUPABASE_ANON_KEY) "
            "- running without Supabase"
        )
        return None

    try:
        client = create_client(
            url,
            key,
            options=ClientOptions(
                postgrest_client_timeout=_SUPABASE_TIMEOUT_S,
                storage_client_timeout=_SUPABASE_TIMEOUT_S,
                schema="public",
            ),
        )

        # Test the connection
        client.auth.get_session()

        supabase_client = client
        logger.info("Supabase client initialized successfully (key source: %s)", key_source)
        return client

    except Exception as e:
        logger.error(f"Failed to initialize Supabase client: {e}")
        return None


def _is_empty_json(json_str: Optional[str]) -> bool:
    """Check if JSON string represents empty/null data."""
    if not json_str:
        return True

    stripped = json_str.strip()
    if stripped in ("[]", "{}", "null", '""'):
        return True

    # Additional check: try parsing and check if actually empty
    try:
        parsed = json.loads(stripped)
        if isinstance(parsed, (list, dict)) and len(parsed) == 0:
            return True
    except json.JSONDecodeError:
        pass

    return False


# --- General DB Helpers ---
def upsert_row(table: str, payload: dict, conflict_fields: List[str] = None) -> bool:
    """Inserts or updates a row in a given table.

    Args:
        table (str): The name of the table.
        payload (dict): The data to insert or update.
        conflict_fields (List[str], optional): Columns to use for conflict resolution.

    Returns:
        bool: True if the operation was successful, False otherwise.
    """
    if not supabase_client:
        logger.warning("Supabase client not available for upsert")
        return False
    try:
        query = supabase_client.table(table)
        if conflict_fields:
            logger.debug(f"[DB] Upserting to {table} with conflict resolution on {conflict_fields}")
            query = query.upsert(payload, on_conflict=",".join(conflict_fields))
        else:
            logger.debug(f"[DB] Inserting to {table} (no conflict resolution)")
            query = query.insert(payload)
        response = query.execute()
        logger.debug(f"[DB] Upsert response for table {table}: {response.data}")
        return bool(response.data)
    except Exception as e:
        logger.exception(f"Error upserting row in {table}: {e}")
        return False


# --- Playlist Caching and Job Management ---
def get_cached_playlist_stats(
    playlist_url: str, user_id: Optional[str] = None, check_date: bool = True
) -> Optional[Dict[str, Any]]:
    """
    Fetch the most recent cached playlist stats for a given playlist URL,
    scoped to a specific user (or anonymous if user_id is None).

    - If user_id is None: only anonymous rows (shared across all users) are considered
    - If user_id is provided: only that user's rows are considered
    - If check_date is True: restrict to today's snapshot

    Args:
        playlist_url (str): The YouTube playlist URL to check.
        check_date (bool): If True, only returns today's cache.

    Returns:
        Optional[Dict[str, Any]]: Cached stats if found, None otherwise.
    """
    if not supabase_client:
        logger.warning("Supabase client not available for caching")
        return None

    try:
        query = (
            supabase_client.table(PLAYLIST_STATS_TABLE).select("*").eq("playlist_url", playlist_url)
        )

        # scope cache by ownership
        if user_id is None:
            query = query.is_("user_id", None)  # anonymous cache only
        else:
            query = query.eq("user_id", user_id)  # user-specific cache only

        # Optional same-day cache restriction
        if check_date:
            query = query.eq("processed_date", datetime.now(timezone.utc).date().isoformat())

        response = query.order("processed_on", desc=True).limit(1).execute()

        if response.data and len(response.data) > 0:
            row = response.data[0]

            # --- Validate the integrity of the cached data ---
            df_json = row.get("df_json")
            # Check if df_json is missing, empty, or represents an empty list/object.
            if _is_empty_json(df_json):
                logger.warning(
                    f"[Cache] Found invalid/empty cache entry for {playlist_url}"
                    f"(user={user_id}). Treating as miss."
                )
                return None

            logger.info(f"[Cache] Hit for playlist: {playlist_url} (user={user_id})")

            # Deserialize JSON fields
            try:
                row["df"] = deserialize_dataframe(df_json)
            except Exception as e:
                logger.error(f"[Cache] Failed to deserialize DataFrame for {playlist_url}: {e}")
                return None

            if row.get("summary_stats"):
                try:
                    row["summary_stats"] = json.loads(row["summary_stats"])
                except json.JSONDecodeError as e:
                    logger.error(f"[Cache] Failed to parse summary_stats for {playlist_url}: {e}")
                    row["summary_stats"] = {}

            return row
        else:
            logger.info(f"[Cache] Miss for playlist: {playlist_url} (user={user_id})")
            return None

    except Exception as e:
        logger.exception(f"Error checking cache for playlist {playlist_url} (user={user_id}): {e}")
        return None


@dataclass
class UpsertResult:
    """Result of upserting playlist stats to the database."""

    source: str  # 'cache', 'fresh', 'error'
    df_json: Optional[str] = None
    summary_stats_json: Optional[str] = None
    error: Optional[str] = None
    raw_row: Optional[Dict[str, Any]] = None

    @property
    def success(self) -> bool:
        """Check if operation was successful."""
        return self.source in ("cache", "fresh")


def upsert_playlist_stats(stats: Dict[str, Any]) -> UpsertResult:
    """
    Main entrypoint for playlist stats caching:
    - Return cached stats if they exist for today.
    - Otherwise insert fresh stats and return an UpsertResult.

    Note: This function intentionally does NOT return a Polars DataFrame.

    Required in stats:
    - playlist_url: str
    - user_id: Optional[str] (None for anonymous)
    """
    playlist_url = stats.get("playlist_url")
    if not playlist_url:
        logger.error("No playlist_url provided in stats")
        return UpsertResult(source="error", error="Missing playlist_url")

    # --- Prevent caching empty DataFrames ---
    df = stats.get("df")
    if df is None or getattr(df, "is_empty", lambda: True)():
        logger.warning(
            f"Attempted to cache empty or missing DataFrame for {playlist_url}. Aborting cache."
        )
        return UpsertResult(source="error", error="Empty DataFrame provided")

    # Extract user_id from stats (can be None)
    user_id = stats.get("user_id")

    # --- Check for existing cache ---
    cached = get_cached_playlist_stats(playlist_url, user_id=user_id, check_date=True)

    if cached:
        logger.info(f"[Cache] Returning cached stats for {playlist_url} (user={user_id})")
        # Prefer any stored df_json present in the raw row, otherwise reserialize the in-memory df
        cached_df_json = cached.get("df_json")
        if not cached_df_json and cached.get("df") is not None:
            try:
                cached_df_json = cached["df"].write_json()
            except Exception as e:
                logger.exception(f"[Cache] Failed to re-serialize df for {playlist_url}: {e}")
                cached_df_json = None

        # Ensure summary_stats is returned as JSON string when possible
        summary_stats_json = cached.get("summary_stats")
        if isinstance(summary_stats_json, dict):
            try:
                summary_stats_json = json.dumps(summary_stats_json)
            except Exception as e:
                logger.exception(
                    f"[Cache] Failed to serialize summary_stats for {playlist_url}: {e}"
                )
                summary_stats_json = None

        return UpsertResult(
            source="cache",
            df_json=cached_df_json,
            summary_stats_json=summary_stats_json,
            raw_row=cached,
        )

    # --- Prepare for fresh insert ---
    try:
        df_json = df.write_json() if df is not None else None
    except Exception as e:
        logger.exception(f"Error serializing df for {playlist_url}: {e}")
        df_json = None

    try:
        summary_stats_json = json.dumps(stats.get("summary_stats", {}))
    except Exception as e:
        logger.exception(f"Error serializing summary_stats for {playlist_url}: {e}")
        summary_stats_json = None

    # If serialization failed, do not insert an incomplete row; return error result
    if not df_json or not summary_stats_json:
        err_msg = (
            f"[DB] Serialization failed for {playlist_url}. "
            f"df_json present: {bool(df_json)}, "
            f"summary_stats_json present: {bool(summary_stats_json)}"
        )
        logger.error(err_msg)
        return UpsertResult(source="error", error=err_msg)

    user_id = stats.get("user_id")

    stats_to_insert = {
        **stats,
        "user_id": user_id,
        "processed_date": datetime.now(timezone.utc).date().isoformat(),
        "df_json": df_json,
        "summary_stats": summary_stats_json,
        "dashboard_id": compute_dashboard_id(playlist_url),
    }

    # Remove Polars DataFrame before inserting
    stats_to_insert.pop("df", None)

    logger.debug(
        f"[DB] Upserting stats for {playlist_url} (user={user_id}): "
        f"keys={list(stats_to_insert.keys())}"
    )

    success = upsert_row(
        PLAYLIST_STATS_TABLE,
        stats_to_insert,
        # Conflict on (playlist_url, user_id) tuple
        conflict_fields=["playlist_url", "user_id"],
    )

    if success:
        logger.info(f"[DB] Returning fresh stats for {playlist_url} (user={user_id})")
        return UpsertResult(
            source="fresh",
            df_json=df_json,
            summary_stats_json=summary_stats_json,
        )
    else:
        logger.error(f"[DB] Failed to insert fresh stats for {playlist_url} (user={user_id})")
        return UpsertResult(source="error", error="DB insert failed")


def fetch_playlists(
    user_id: Optional[str] = None,
    max_items: int = 10,
    randomize: bool = False,
) -> List[Dict[str, Any]]:
    """
    Fetch playlists analyzed by a specific user (or anonymous).
    If randomize=True, returns a random subset (non-deterministic).
    Otherwise, returns the most recent playlists (deterministic).

    Args:
        user_id: User ID (None for anonymous playlists)
        max_items: Maximum number of playlists to return
        randomize: If True, returns random subset
    """
    if not supabase_client:
        logger.warning("Supabase client not available to fetch playlists")
        return []

    try:
        pool_size = max_items * 5 if randomize else max_items
        query = supabase_client.table(PLAYLIST_STATS_TABLE).select(
            "playlist_url, title, processed_date"
        )
        # Filter by user_id
        if user_id is None:
            query = query.is_("user_id", None)  # Anonymous playlists
        else:
            query = query.eq("user_id", user_id)  # User-specific playlists

        response = query.order("processed_date", desc=True).limit(pool_size).execute()

        seen = set()
        playlists = []
        for row in response.data:
            url = row.get("playlist_url")
            if not url or url in seen:
                continue
            seen.add(url)
            playlists.append({"url": url, "title": row.get("title") or "Untitled Playlist"})
            if not randomize and len(playlists) >= max_items:
                break

        if not playlists:
            return []

        if randomize:
            return random.sample(playlists, k=min(max_items, len(playlists)))
        else:
            return playlists

    except Exception as e:
        logger.error(f"Error fetching playlists for user {user_id}: {e}")
        return []


def get_latest_playlist_job(playlist_url: str) -> Optional[Dict[str, Any]]:
    """
    Returns the most recent job record for a given playlist URL.
    """
    if not supabase_client:
        logger.warning("Supabase client not available to fetch job")
        return None
    try:
        response = (
            supabase_client.table(PLAYLIST_JOBS_TABLE)
            .select("*")  # Select all columns
            .eq("playlist_url", playlist_url)
            .order("created_at", desc=True)
            .limit(1)
            .execute()
        )
        if response.data:
            return response.data[0]
        return None
    except Exception as e:
        logger.error(f"Error fetching latest job for {playlist_url}: {e}")
        return None


def get_playlist_job_status(playlist_url: str) -> Optional[str]:
    """
    Returns the status of a playlist analysis job.
    Possible statuses: 'pending', 'processing', 'complete', 'failed', or None if not submitted.
    """
    if not supabase_client:
        logger.warning("Supabase client not available to fetch job status")
        return None

    try:
        response = (
            supabase_client.table(PLAYLIST_JOBS_TABLE)
            .select("status, created_at")
            .eq("playlist_url", playlist_url)
            .order("created_at", desc=True)
            .limit(1)
            .execute()
        )
        if response.data:
            return response.data[0].get("status")
        return None
    except Exception as e:
        logger.error(f"Error fetching job status for {playlist_url}: {e}")
        return None


def get_playlist_preview_info(
    playlist_url: str,
    user_id: Optional[str] = None,
    *,
    scope_to_user: bool = False,
) -> Dict[str, Any]:
    """
    Returns minimal info about a playlist for preview.
    Flattens `summary_stats` JSON into usable front-end fields.
    """
    default = {
        "title": "YouTube Playlist",
        "channel": "Unknown Channel",
        "thumbnail": "/static/favicon.jpeg",
        "video_count": 0,
        "description": "",
    }

    if not supabase_client:
        logger.warning("Supabase client not available to fetch preview info")
        return default

    try:
        query = (
            supabase_client.table(PLAYLIST_STATS_TABLE)
            .select("title, channel_name, channel_thumbnail, summary_stats")
            .eq("playlist_url", playlist_url)
        )

        if scope_to_user:
            if user_id is None:
                query = query.is_("user_id", None)
            else:
                query = query.or_(f"user_id.eq.{user_id},user_id.is.null")

        response = query.order("processed_on", desc=True).limit(1).execute()

        if not response.data:
            logger.warning(f"No playlist stats found for {playlist_url}")
            return default

        data = response.data[0]
        preview_info = {
            "title": data.get("title") or default["title"],
            "channel_name": data.get("channel_name") or default["channel"],
            "thumbnail": data.get("channel_thumbnail") or default["thumbnail"],
            "video_count": 0,
            "description": "",
        }

        summary_stats_raw = data.get("summary_stats") or {}
        if summary_stats_raw:
            # Parse JSON if it's a string
            if isinstance(summary_stats_raw, str):
                try:
                    summary_stats = json.loads(summary_stats_raw)
                except json.JSONDecodeError:
                    logger.warning(f"Invalid JSON in summary_stats for {playlist_url}")
                    summary_stats = {}
            else:
                summary_stats = summary_stats_raw

            # Fill in video_count if missing
            preview_info["video_count"] = summary_stats.get(
                "actual_playlist_count", default["video_count"]
            )
            # Optional: include other summary stats for future use
            preview_info.update(
                {
                    "total_views": summary_stats.get("total_views"),
                    "total_likes": summary_stats.get("total_likes"),
                    "total_dislikes": summary_stats.get("total_dislikes"),
                    "total_comments": summary_stats.get("total_comments"),
                    "avg_engagement": summary_stats.get("avg_engagement"),
                    "processed_video_count": summary_stats.get("processed_video_count"),
                }
            )

        logger.info(
            f"Retrieved preview info for {playlist_url}: {preview_info.get('title')}, "
            f"videos: {preview_info.get('video_count')}"
        )
        return preview_info

    except Exception as e:
        logger.error(f"Error fetching preview info for {playlist_url}: {e}")
        return {}


def submit_playlist_job(
    playlist_url: str,
    user_id: Optional[str] = None,  # ✅ Add user_id parameter
) -> bool:
    """
    Insert a new playlist analysis job into the playlist_jobs table,
    but only if one is not already pending or in progress.

    ✅ Now scoped to user_id for proper job ownership.

    Args:
        playlist_url: YouTube playlist URL
        user_id: User ID (None for anonymous jobs)

    Returns:
        bool: True if a new or already-active job is available for this user.
    """
    if not supabase_client:
        logger.warning("Supabase client not available to submit job")
        return False

    # Check for existing jobs scoped to user
    try:
        query = (
            supabase_client.table(PLAYLIST_JOBS_TABLE)
            .select("status, created_at")
            .eq("playlist_url", playlist_url)
            .not_.eq("status", JobStatus.COMPLETE)
            .not_.eq("status", JobStatus.FAILED)
        )

        # ✅ Scope check to user
        if user_id is None:
            query = query.is_("user_id", None)
        else:
            query = query.eq("user_id", user_id)

        response = query.order("created_at", desc=True).limit(1).execute()

        # An unfinished job already fulfills this request; don't enqueue a duplicate.
        if response.data:
            job_status = response.data[0].get("status")
            logger.info(
                f"Skipping job submission for {playlist_url} (user={user_id}). "
                f"Job with status '{job_status}' already exists."
            )
            return True

    except Exception as e:
        logger.error(f"Error checking for existing jobs: {e}")
        # Continue to submit the job in case of an error

    # No existing job found, so submit a new one
    payload = {
        "playlist_url": playlist_url,
        "user_id": user_id,  # ✅ Store user ownership
        "status": JobStatus.PENDING,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "retry_count": 0,
    }

    # Use insert instead of upsert to avoid conflicts on non-unique columns
    success = upsert_row(PLAYLIST_JOBS_TABLE, payload)
    if success:
        logger.info(f"Submitted job for {playlist_url} (user={user_id})")
    else:
        logger.error(f"Failed to submit job for {playlist_url} (user={user_id})")

    return success


# =============================================================================
# 🎬 Creator Sync Queue Management (NEW - Added for creator infrastructure)
# =============================================================================
# Manages the creator_sync_jobs queue for background processing


def queue_invalid_creators_for_retry(
    hours_since_last_sync: int = 24,
    force_resync_all: bool = False,
    batch_size: int = 50,
) -> int:
    """
    Queue creators with invalid/failed/partial sync status for retry.

    This function finds creators marked as 'invalid', 'failed', or 'synced_partial'
    and queues them for another sync attempt. When force_resync_all=True, it will
    also queue creators with 'synced' status to refresh all fields (useful after
    schema updates).

    Args:
        hours_since_last_sync: Only retry if last sync was N hours ago (default 24)
        force_resync_all: If True, also queue creators with 'synced' status (default False)
        batch_size: Maximum number of creators to queue per call (default 50)

    Returns:
        Number of creators queued for retry
    """
    if not supabase_client:
        logger.warning("Supabase client not available")
        return 0

    try:
        cutoff_time = datetime.now(timezone.utc) - timedelta(hours=hours_since_last_sync)

        # Statuses to retry:
        # - 'invalid': Zero subs/views, likely bad channel_id
        # - 'failed': Sync errors
        # - 'synced_partial': Missing columns, partial data
        # - 'synced': (optional) Force refresh all data
        cutoff_iso = cutoff_time.isoformat()

        # Query 1: creators that previously failed and whose last sync is old enough.
        # Note: 'not_found' channels are hard-deleted by the worker, so they won't
        # appear here. The .in_() filter already restricts to specific statuses.
        # Reduced batch size to avoid statement timeouts on large datasets.
        # archived_at IS NULL: archive_permanently_failed_creators() writes
        # sync_status='failed' with a non-NULL archived_at as a terminal state
        # (see PR #635); without this filter archived creators would be requeued.
        failed_resp = (
            supabase_client.table(CREATOR_TABLE)
            .select("id,channel_id,sync_status,sync_error_message,last_synced_at")
            .filter("channel_id", "match", r"^UC[a-zA-Z0-9_-]{22}$")
            .in_("sync_status", ["invalid", "failed", "synced_partial"])
            .is_("archived_at", "null")
            .not_.is_("last_synced_at", "null")  # ← only rows where value exists
            .lt("last_synced_at", cutoff_iso)
            .limit(batch_size)
            .execute()
        )

        # Query 2: creators that have NEVER been synced (last_synced_at IS NULL)
        # These were being silently excluded by the original .lt() filter.
        # Includes NULL sync_status (creators inserted without a status).
        # Note: .neq() would exclude NULLs due to SQL NULL behavior, so we omit it.
        # 'not_found' channels are hard-deleted by worker anyway.
        # archived_at IS NULL: defence-in-depth so a future path that archives a
        # never-synced creator can't be requeued through this query.
        never_synced_resp = (
            supabase_client.table(CREATOR_TABLE)
            .select("id,channel_id,sync_status,sync_error_message,last_synced_at")
            .filter("channel_id", "match", r"^UC[a-zA-Z0-9_-]{22}$")
            .is_("last_synced_at", "null")
            .is_("archived_at", "null")
            .limit(batch_size)
            .execute()
        )

        creators = (failed_resp.data or []) + (never_synced_resp.data or [])

        # Deduplicate by id (shouldn't overlap, but be safe)
        seen_ids = set()
        unique_creators = []
        for c in creators:
            if c["id"] not in seen_ids:
                seen_ids.add(c["id"])
                unique_creators.append(c)
        creators = unique_creators
        valid_creators = [
            creator
            for creator in creators
            if isinstance(creator.get("channel_id"), str)
            and ChannelIDValidator.is_valid(creator["channel_id"])
        ]
        invalid_count = len(creators) - len(valid_creators)
        if invalid_count:
            logger.warning(
                "Auto-retry skipped %d creator(s) with invalid channel IDs",
                invalid_count,
            )

        logger.info(
            f"[queue_invalid_creators_for_retry] "
            f"Found {len(valid_creators)} queueable creators; "
            f"skipped {invalid_count} with invalid channel IDs"
        )

        creator_ids = [c["id"] for c in valid_creators]
        queued_count, skipped_count = queue_creator_sync_bulk(creator_ids, source="auto_retry")

        if queued_count > 0:
            logger.info(
                f"Auto-retry: queued {queued_count} creators ({skipped_count} already active)"
            )

        return queued_count

    except Exception as e:
        logger.exception(f"Error queuing invalid creators for retry: {e}")
        return 0


def queue_creator_sync(
    creator_id: str,
    source: str = "scheduled",
) -> bool:
    """
    Queue a creator for stats sync.

    Treats pending and processing jobs as already queued. The database's active
    job unique index closes the race between the check and insert; a uniqueness
    conflict is therefore also treated as an already-queued result.

    Args:
        creator_id: Creator UUID from creators table
        source: How it got queued ('discovered', 'manual', 'scheduled',
            'monetization_checker')

    Returns:
        True if queued successfully or already active, False otherwise
    """
    if not supabase_client:
        logger.warning("Supabase client not available to queue creator sync")
        return False

    try:
        creator = (
            supabase_client.table(CREATOR_TABLE)
            .select("archived_at")
            .eq("id", creator_id)
            .limit(1)
            .execute()
        )
        creator_rows = creator.data or []
        if not creator_rows or creator_rows[0].get("archived_at") is not None:
            logger.info("Creator %s is missing or archived; refusing to queue sync", creator_id)
            return False

        # A processing job is active too: adding a pending job for the same
        # creator would cause duplicate worker calls after the active-job index
        # is installed.
        existing = (
            supabase_client.table(CREATOR_SYNC_JOBS_TABLE)
            .select("id")
            .eq("creator_id", creator_id)
            .in_("status", ["pending", "processing"])
            .limit(1)
            .execute()
        )

        if existing.data:
            logger.debug(f"Creator {creator_id} already has an active sync job, skipping")
            return True  # Already queued or being processed

        if source == "monetization_checker":
            window_start = (
                datetime.now(timezone.utc) - timedelta(hours=_PUBLIC_ADD_REQUEST_WINDOW_HOURS)
            ).isoformat()
            recent = (
                supabase_client.table(CREATOR_SYNC_JOBS_TABLE)
                .select("id", count="exact")
                .eq("source", source)
                .gte("created_at", window_start)
                .execute()
            )
            if (recent.count or 0) >= _PUBLIC_ADD_REQUEST_LIMIT:
                logger.info("Public monetization checker sync limit reached")
                return False

        payload = {
            "creator_id": creator_id,
            "status": "pending",
            "source": source,
            "job_type": "sync_stats",
        }

        # Plain insert (no upsert semantics - we checked for duplicates above)
        response = supabase_client.table(CREATOR_SYNC_JOBS_TABLE).insert(payload).execute()

        if response.data:
            logger.info(f"Queued creator {creator_id} for sync (source={source})")
            return True
        else:
            logger.error(f"Failed to queue creator {creator_id}")
            return False

    except Exception as e:
        if getattr(e, "code", None) == "23505":
            # The active-job unique index may win a race with the preflight
            # query. That means the creator is already queued/processing.
            logger.debug("Creator %s already has an active sync job", creator_id)
            return True
        logger.exception(f"Error queuing creator sync: {e}")
        return False


def queue_creator_sync_bulk(
    creator_ids: List[str],
    source: str = "scheduled",
    *,
    client: Optional[Client] = None,
) -> tuple[int, int]:
    """
    Bulk-queue a list of creators for stats sync.

    Replaces the N+1 pattern of calling queue_creator_sync() in a loop.
    Uses bounded SELECT batches to find creators with active jobs, then one
    bulk INSERT for the remaining IDs. Bounded query-string size avoids gateway
    URL limits on large bootstrap batches.
    If the active-job index catches a race during the bulk insert, retries the
    batch one creator at a time so one conflict does not discard other jobs.

    Args:
        creator_ids: List of creator UUIDs to enqueue
        source:      Job source label (e.g. 'bootstrap_unsynced', 'scheduled_refresh')
        client:      Optional Supabase client; defaults to the module client.

    Returns:
        (queued, skipped) — skipped includes already-active jobs and recent terminal failures
    """
    client = client if client is not None else supabase_client
    if not client or not creator_ids:
        return 0, 0

    try:
        # 1. Find active jobs without placing an oversized ID list in one URL.
        already_active = set()
        recently_exhausted = set()
        legacy_sources = {"auto_retry", "bootstrap_unsynced", "scheduled_refresh"}
        terminal_cutoff = datetime.now(timezone.utc) - CREATOR_SYNC_TERMINAL_COOLDOWN
        for offset in range(0, len(creator_ids), CREATOR_SYNC_ACTIVE_LOOKUP_BATCH_SIZE):
            id_batch = creator_ids[offset : offset + CREATOR_SYNC_ACTIVE_LOOKUP_BATCH_SIZE]
            existing_resp = (
                client.table(CREATOR_SYNC_JOBS_TABLE)
                .select("creator_id")
                .in_("creator_id", id_batch)
                .in_("status", ["pending", "processing"])
                .execute()
            )
            already_active.update(row["creator_id"] for row in (existing_resp.data or []))

            # Legacy maintenance paths do not use the shared SQL scheduler, so
            # keep them from resetting retries for recently exhausted jobs.
            if source in legacy_sources:
                failed_resp = (
                    client.table(CREATOR_SYNC_JOBS_TABLE)
                    .select("creator_id,completed_at,started_at,created_at")
                    .in_("creator_id", id_batch)
                    .eq("status", "failed")
                    .eq("job_type", "sync_stats")
                    .gte("retry_count", CREATOR_WORKER_MAX_RETRIES)
                    .or_("source.is.null,source.neq.video_snapshot_refresh")
                    .execute()
                )
                for job in failed_resp.data or []:
                    attempted_at = None
                    for field in ("completed_at", "started_at", "created_at"):
                        raw_timestamp = job.get(field)
                        if not raw_timestamp:
                            continue
                        try:
                            attempted_at = (
                                raw_timestamp
                                if isinstance(raw_timestamp, datetime)
                                else datetime.fromisoformat(
                                    str(raw_timestamp).replace("Z", "+00:00")
                                )
                            )
                        except ValueError:
                            continue
                        if attempted_at.tzinfo is None:
                            attempted_at = attempted_at.replace(tzinfo=timezone.utc)
                        break
                    if attempted_at is None or attempted_at >= terminal_cutoff:
                        recently_exhausted.add(job["creator_id"])

        # Preserve input order while removing duplicate IDs from the batch.
        to_insert = list(
            dict.fromkeys(
                cid
                for cid in creator_ids
                if cid not in already_active and cid not in recently_exhausted
            )
        )
        skipped = len(creator_ids) - len(to_insert)

        if not to_insert:
            logger.debug(
                "queue_creator_sync_bulk: all %d creator(s) already active or terminally failed",
                skipped,
            )
            return 0, skipped

        # 2. One bulk INSERT for the remainder
        payload = [
            {
                "creator_id": cid,
                "status": "pending",
                "source": source,
                "job_type": "sync_stats",
            }
            for cid in to_insert
        ]
        try:
            insert_resp = client.table(CREATOR_SYNC_JOBS_TABLE).insert(payload).execute()
            queued = len(insert_resp.data or [])
        except Exception as insert_error:
            if getattr(insert_error, "code", None) != "23505":
                raise

            # A job may become processing after the preflight SELECT. Retry
            # individually so that a single uniqueness conflict does not make
            # the database reject the entire bulk insert.
            queued = 0
            raced_conflicts = 0
            for item in payload:
                try:
                    row_resp = client.table(CREATOR_SYNC_JOBS_TABLE).insert(item).execute()
                    queued += len(row_resp.data or [])
                except Exception as row_error:
                    if getattr(row_error, "code", None) == "23505":
                        raced_conflicts += 1
                        continue
                    raise
            skipped += raced_conflicts
        logger.info(
            "queue_creator_sync_bulk: %d queued, %d skipped (source=%s)",
            queued,
            skipped,
            source,
        )
        return queued, skipped

    except Exception as e:
        logger.exception("Error in queue_creator_sync_bulk: %s", e)
        return 0, 0


# ============================================================================
# � Creator add-by-handle/ID request queue  (migration 018)
# ============================================================================

# Regex patterns for input validation — compiled once at module load
_HANDLE_RE = re.compile(r"^@[a-zA-Z0-9._-]{1,100}$")

# Per-user rate limit: max requests per window
_ADD_REQUEST_LIMIT = int(os.getenv("CREATOR_ADD_REQUEST_LIMIT", "5"))
_ADD_REQUEST_WINDOW_HOURS = int(os.getenv("CREATOR_ADD_REQUEST_WINDOW_HOURS", "1"))
_PUBLIC_ADD_REQUEST_LIMIT = int(os.getenv("PUBLIC_CREATOR_ADD_REQUEST_LIMIT", "30"))
_PUBLIC_ADD_REQUEST_WINDOW_HOURS = int(os.getenv("PUBLIC_CREATOR_ADD_REQUEST_WINDOW_HOURS", "24"))


def _validate_creator_input(q: str) -> tuple[bool, str]:
    """
    Validate a raw user input string as a YouTube channel identifier.

    Accepts:
        - Canonical channel ID: UC followed by exactly 22 base64url chars
        - @handle: starting with @ followed by 1–100 alphanumeric/._- chars

    Returns:
        (is_valid, normalised_input)  — normalised lowercases handles, leaves UC IDs as-is.
    """
    q = q.strip()
    if ChannelIDValidator.is_valid(q):
        return True, q
    # Strings that start with "UC" but fail the strict regex are malformed
    # channel IDs — reject them rather than silently treating as a handle.
    if q.upper().startswith("UC") and not q.startswith("@"):
        return False, q
    handle = q if q.startswith("@") else f"@{q}"
    if _HANDLE_RE.match(handle):
        return True, handle.lower()
    return False, q


def queue_creator_add_request(
    input_query: str,
    user_id: str | None,
    *,
    source: str = "user_add",
) -> tuple[bool, str, Optional[str]]:
    """
    Submit a user request to add a creator by @handle or channel ID.

    This writes a ``job_type='resolve_and_add'`` row to ``creator_sync_jobs``
    with ``creator_id=NULL``.  The worker resolves the input to a real channel,
    upserts the creator row, then converts the job to ``job_type='sync_stats'``
    so the normal pipeline takes over.

    Validations performed (all enforced before any DB write):
        1. Input matches UC ID or @handle format.
        2. Creator not already in ``creators`` table (by channel_id or custom_url).
        3. No pending ``resolve_and_add`` job for the same ``input_query`` exists
           (enforced by partial unique index). A duplicate pending job is treated
           as success so the UI can keep polling the existing request.
        4. Authenticated requests retain the per-user limit configured by
           ``CREATOR_ADD_REQUEST_LIMIT`` requests per
           ``CREATOR_ADD_REQUEST_WINDOW_HOURS`` hours. Anonymous monetization
           checker requests use the global limit configured by
           ``PUBLIC_CREATOR_ADD_REQUEST_LIMIT`` jobs per
           ``PUBLIC_CREATOR_ADD_REQUEST_WINDOW_HOURS`` hours.

    Args:
        input_query: Raw user input — "@MrBeast" or "UCX6OQ3DkcsbYNE6H8uQQuVA".
        user_id:     Authenticated user UUID, or None for a bounded public flow.
        source:      Job source; public callers must use a dedicated source.

    Returns:
        ``(True, "queued", None)`` on success or when an identical request is
        already pending (the UI polls the existing job).
        ``(False, message, None)`` on validation or DB failure.
        ``(False, message, creator_id)`` when the creator already exists in the DB.
    """
    if not supabase_client:
        return False, "Database unavailable", None

    # ── 1. Validate format ────────────────────────────────────────────────────
    is_valid, normalised = _validate_creator_input(input_query)
    if not is_valid:
        return (
            False,
            (
                "Invalid input — please enter a YouTube @handle (e.g. @MrBeast) "
                "or a channel ID starting with UC."
            ),
            None,
        )

    try:
        # ── 2. Already in DB? ─────────────────────────────────────────────────
        if normalised.startswith("UC"):
            existing = (
                supabase_client.table(CREATOR_TABLE)
                .select("id")
                .eq("channel_id", normalised)
                .limit(1)
                .execute()
            )
            if existing.data:
                creator_id = existing.data[0]["id"]
                return False, "This creator is already in the database.", creator_id
        else:
            existing_creator = _find_creator_by_normalized_handle(normalised, select="id")
            if existing_creator:
                creator_id = existing_creator["id"]
                return False, "This creator is already in the database.", creator_id

        # ── 3. Duplicate pending resolve_and_add? ────────────────────────────
        dup = (
            supabase_client.table(CREATOR_SYNC_JOBS_TABLE)
            .select("id")
            .eq("input_query", normalised)
            .eq("job_type", "resolve_and_add")
            .eq("status", "pending")
            .limit(1)
            .execute()
        )
        if dup.data:
            logger.info(
                "Creator add request already pending: input=%s user=%s",
                normalised,
                user_id,
            )
            return True, "queued", None

        # ── 4. Rate limit ─────────────────────────────────────────────────────
        if user_id is None:
            if source != "monetization_checker":
                return False, "Anonymous creator requests are not enabled for this source.", None
            window_hours = _PUBLIC_ADD_REQUEST_WINDOW_HOURS
            request_limit = _PUBLIC_ADD_REQUEST_LIMIT
        else:
            window_hours = _ADD_REQUEST_WINDOW_HOURS
            request_limit = _ADD_REQUEST_LIMIT

        window_start = (datetime.now(timezone.utc) - timedelta(hours=window_hours)).isoformat()
        recent_query = supabase_client.table(CREATOR_SYNC_JOBS_TABLE).select("id", count="exact")
        if user_id is None:
            recent_query = recent_query.eq("source", source)
        else:
            recent_query = recent_query.eq("requested_by", user_id).eq(
                "job_type", "resolve_and_add"
            )
        recent = recent_query.gte("created_at", window_start).execute()
        recent_count = recent.count or 0
        if recent_count >= request_limit:
            if user_id is None:
                return (
                    False,
                    "The public checker has reached its daily request limit. Please try again tomorrow.",
                    None,
                )
            return (
                False,
                (
                    f"You can submit up to {_ADD_REQUEST_LIMIT} creator requests per "
                    f"{_ADD_REQUEST_WINDOW_HOURS}h. Please try again later."
                ),
                None,
            )

        # ── 5. Insert the job ─────────────────────────────────────────────────
        payload = {
            "job_type": "resolve_and_add",
            "status": "pending",
            "source": source,
            "input_query": normalised,
            "requested_by": user_id,
            # creator_id intentionally NULL — filled in by the worker
        }
        resp = supabase_client.table(CREATOR_SYNC_JOBS_TABLE).insert(payload).execute()

        if resp.data:
            logger.info(
                "Creator add request queued: input=%s user=%s job_id=%s",
                normalised,
                user_id,
                resp.data[0].get("id"),
            )
            return True, "queued", None

        logger.error("Insert returned no data for creator add request: %s", normalised)
        return False, "Failed to queue request — please try again.", None

    except Exception as e:
        error_text = str(e).lower()
        if "idx_creator_sync_jobs_pending_resolve" in error_text:
            try:
                pending = (
                    supabase_client.table(CREATOR_SYNC_JOBS_TABLE)
                    .select("id")
                    .eq("input_query", normalised)
                    .eq("job_type", "resolve_and_add")
                    .eq("status", "pending")
                    .limit(1)
                    .execute()
                )
            except Exception:
                logger.debug(
                    "Could not confirm pending creator add request for %s",
                    normalised,
                    exc_info=True,
                )
            else:
                if pending.data:
                    logger.info(
                        "Creator add request won by concurrent submission: input=%s user=%s",
                        normalised,
                        user_id,
                    )
                    return True, "queued", None

        logger.exception("Error queuing creator add request for %s: %s", normalised, e)
        return False, "An unexpected error occurred — please try again.", None


def get_creator_add_request_status(
    input_query: str,
    *,
    if_missing: Literal["processing", "none"] = "processing",
) -> Optional[dict]:
    """
    Return the status of the most recent resolve_and_add job for *input_query*.

    The worker converts the job to job_type='sync_stats' once a creator row
    exists, so we query by input_query alone (no job_type filter). A non-NULL
    creator_id means resolution completed; callers that need synced data must
    separately verify the creator row and its freshness.

    Returns a dict with keys status and creator_id, or None
    if no matching job is found or the input is invalid.

    ``if_missing`` controls the empty-row case:
      - ``"processing"`` (default) — poll path; a missing row is treated as a
        submit/read race so HTMX keeps polling.
      - ``"none"`` — search path; a missing row means the handle was never
        queued, so callers can show the add CTA instead of a spinner.
    """
    if not supabase_client:
        return None

    is_valid, normalised = _validate_creator_input(input_query)
    if not is_valid:
        return None

    try:
        resp = _db_execute_readonly(
            lambda: (
                supabase_client.table(CREATOR_SYNC_JOBS_TABLE)
                .select("status,creator_id,created_at,started_at,completed_at,error_message")
                .eq("input_query", normalised)
                .order("created_at", desc=True)
                .limit(1)
                .execute()
            )
        )
        if not resp.data:
            # Poll path: row may not be visible yet right after insert.
            # Search path: no job exists — caller should show the add CTA.
            if if_missing == "none":
                return None
            return {
                "status": "processing",
                "creator_id": None,
                "created_at": None,
                "started_at": None,
                "completed_at": None,
            }

        row = resp.data[0]
        creator_id = row.get("creator_id")

        metadata = {
            "creator_id": creator_id,
            "created_at": row.get("created_at"),
            "started_at": row.get("started_at"),
            "completed_at": row.get("completed_at"),
        }
        raw_status = row.get("status", "")
        if raw_status == "failed":
            return {"status": "failed", **metadata}
        if creator_id:
            return {"status": "completed", **metadata}

        return {"status": "processing", **metadata}

    except Exception:
        logger.exception("get_creator_add_request_status read failed for %s", normalised)
        if if_missing == "none":
            return None
        return {
            "status": "processing",
            "creator_id": None,
            "created_at": None,
            "started_at": None,
            "completed_at": None,
        }


def get_creator_sync_job_status(creator_id: str) -> Optional[dict]:
    """Return the latest sync job state and timestamps for a creator."""
    if not supabase_client or not creator_id:
        return None
    try:
        response = _db_execute_readonly(
            lambda: (
                supabase_client.table(CREATOR_SYNC_JOBS_TABLE)
                .select("status,created_at,started_at,completed_at,error_message")
                .eq("creator_id", creator_id)
                .order("created_at", desc=True)
                .limit(1)
                .execute()
            )
        )
        return response.data[0] if response.data else None
    except Exception as e:
        logger.exception("Error fetching creator sync status for %s: %s", creator_id, e)
        return None


# ============================================================================
# �💳 Stripe / Subscription helpers
# ============================================================================

SUBSCRIPTIONS_TABLE = "subscriptions"


def get_stripe_customer_id(user_id: str) -> str | None:
    """Return the Stripe customer_id for a given user, or None."""
    if not supabase_client or not user_id:
        return None
    try:
        resp = (
            supabase_client.table("users")
            .select("stripe_customer_id")
            .eq("id", user_id)
            .limit(1)
            .execute()
        )
        rows = resp.data or []
        return rows[0].get("stripe_customer_id") if rows else None
    except Exception as exc:
        logger.exception("[DB] get_stripe_customer_id failed: %s", exc)
        return None


def link_stripe_customer(user_id: str, stripe_customer_id: str) -> bool:
    """Write stripe_customer_id onto the users row (called once at checkout)."""
    if not supabase_client:
        logger.warning("[DB] Supabase not available for link_stripe_customer")
        return False
    try:
        supabase_client.table("users").update({"stripe_customer_id": stripe_customer_id}).eq(
            "id", user_id
        ).execute()
        return True
    except Exception as exc:
        logger.exception("[DB] link_stripe_customer failed: %s", exc)
        return False


def get_user_id_by_stripe_customer(stripe_customer_id: str) -> Optional[str]:
    """Return the ViralVibes user_id for a given Stripe customer_id, or None."""
    if not supabase_client or not stripe_customer_id:
        return None
    try:
        resp = (
            supabase_client.table("users")
            .select("id")
            .eq("stripe_customer_id", stripe_customer_id)
            .limit(1)
            .execute()
        )
        rows = resp.data or []
        return rows[0]["id"] if rows else None
    except Exception as exc:
        logger.exception("[DB] get_user_id_by_stripe_customer failed: %s", exc)
        return None


def upsert_subscription(
    user_id: str,
    stripe_subscription_id: str,
    stripe_price_id: str,
    plan: str,
    interval: str,
    status: str,
    current_period_end_ts: int,
) -> bool:
    """
    Insert or update a subscription row for a user.

    Uses on_conflict on stripe_subscription_id (UNIQUE column) so re-delivered
    webhook events are idempotent.
    """
    if not supabase_client:
        logger.warning("[DB] Supabase not available for upsert_subscription")
        return False

    period_end_iso = (
        datetime.fromtimestamp(current_period_end_ts, tz=timezone.utc).isoformat()
        if current_period_end_ts
        else None
    )

    payload = {
        "user_id": user_id,
        "stripe_subscription_id": stripe_subscription_id,
        "stripe_price_id": stripe_price_id,
        "plan": plan,
        "interval": interval,
        "status": status,
        "current_period_end": period_end_iso,
    }

    try:
        supabase_client.table(SUBSCRIPTIONS_TABLE).upsert(
            payload,
            on_conflict="stripe_subscription_id",
        ).execute()
        return True
    except Exception as exc:
        logger.exception("[DB] upsert_subscription failed: %s", exc)
        return False


def get_subscription_plan_by_stripe_id(stripe_subscription_id: str) -> Dict[str, Any] | None:
    """Return the last persisted plan and interval for a Stripe subscription."""
    if not supabase_client or not stripe_subscription_id:
        return None
    try:
        resp = (
            supabase_client.table(SUBSCRIPTIONS_TABLE)
            .select("plan, interval, stripe_price_id")
            .eq("stripe_subscription_id", stripe_subscription_id)
            .limit(1)
            .execute()
        )
        rows = resp.data or []
        return rows[0] if rows else None
    except Exception as exc:
        logger.exception("[DB] get_subscription_plan_by_stripe_id failed: %s", exc)
        return None


def get_user_plan(user_id: str) -> Dict[str, Any]:
    """
    Return the active subscription info for a user.

    Returns a dict with keys: plan, interval, status, current_period_end.
    Defaults to {'plan': 'free', 'interval': None, 'status': 'inactive',
    'current_period_end': None} when no active subscription exists.
    """
    default: Dict[str, Any] = {
        "plan": "free",
        "interval": None,
        "status": "inactive",
        "current_period_end": None,
    }

    if not supabase_client or not user_id:
        return default

    try:
        resp = (
            supabase_client.table(SUBSCRIPTIONS_TABLE)
            .select("plan, interval, status, current_period_end")
            .eq("user_id", user_id)
            .in_("status", ["active", "trialing", "past_due"])
            .order("current_period_end", desc=True)
            .limit(1)
            .execute()
        )
        rows = resp.data or []
        return rows[0] if rows else default
    except Exception as exc:
        logger.exception("[DB] get_user_plan failed: %s", exc)
        return default


def get_latest_canceled_subscription(user_id: str) -> Dict[str, Any] | None:
    """Return the latest canceled subscription for billing display only."""
    if not supabase_client or not user_id:
        return None

    try:
        resp = (
            supabase_client.table(SUBSCRIPTIONS_TABLE)
            .select("plan, interval, status, current_period_end")
            .eq("user_id", user_id)
            .eq("status", "canceled")
            .order("current_period_end", desc=True)
            .limit(1)
            .execute()
        )
        rows = resp.data or []
        return rows[0] if rows else None
    except Exception as exc:
        logger.exception("[DB] get_latest_canceled_subscription failed: %s", exc)
        return None


def get_pending_creator_syncs(batch_size: int = 1) -> List[Dict[str, Any]]:
    """
    Get pending creator syncs from queue.

    Args:
        batch_size: How many pending jobs to retrieve (default 1 for frugal)

    Returns:
        List of pending sync job dicts
    """
    if not supabase_client:
        logger.warning("Supabase client not available to get pending creator syncs")
        return []

    try:
        response = (
            supabase_client.table(CREATOR_SYNC_JOBS_TABLE)
            .select("id, creator_id, source, created_at")
            .eq("status", "pending")
            .order("created_at", desc=False)
            .limit(batch_size)
            .execute()
        )

        jobs = response.data if response.data else []

        if jobs:
            logger.info(f"Found {len(jobs)} pending creator syncs")
        else:
            logger.debug("No pending creator syncs")

        return jobs

    except Exception as e:
        logger.exception(f"Error getting pending creator syncs: {e}")
        return []


def mark_creator_sync_processing(job_id: int) -> bool:
    """Mark a creator sync job as currently processing."""
    if not supabase_client:
        logger.warning("Supabase client not available")
        return False

    try:
        response = (
            supabase_client.table(CREATOR_SYNC_JOBS_TABLE)
            .update(
                {
                    "status": "processing",
                    "started_at": datetime.now(timezone.utc).isoformat(),
                },
                returning="representation",
            )
            .eq("id", job_id)
            .eq("status", "pending")
            .execute()
        )

        return bool(response.data)

    except Exception as e:
        logger.exception(f"Error marking creator sync {job_id} as processing: {e}")
        return False


def mark_creator_sync_completed(job_id: int) -> bool:
    """Mark a creator sync job as completed."""
    if not supabase_client:
        logger.warning("Supabase client not available")
        return False

    try:
        response = (
            supabase_client.table(CREATOR_SYNC_JOBS_TABLE)
            .update(
                {
                    "status": "completed",
                    "completed_at": datetime.now(timezone.utc).isoformat(),
                }
            )
            .eq("id", job_id)
            .execute()
        )

        return bool(response.data)

    except Exception as e:
        logger.exception(f"Error marking creator sync {job_id} as completed: {e}")
        return False


def mark_creator_sync_failed(job_id: int, error: str) -> bool:
    """Mark a creator sync job as failed with retry logic."""
    if not supabase_client:
        logger.warning("Supabase client not available")
        return False

    try:
        resp = (
            supabase_client.table(CREATOR_SYNC_JOBS_TABLE)
            .select("retry_count")
            .eq("id", job_id)
            .single()
            .execute()
        )

        retry_count = resp.data.get("retry_count", 0) if resp.data else 0

        if retry_count >= CREATOR_WORKER_MAX_RETRIES:
            status = "failed"
            next_retry = None
            # Rewrite the error message to make clear no more retries are scheduled
            error = f"{error} (permanent — max retries reached)"
            logger.warning(f"Creator sync job {job_id} exhausted retries")
        else:
            status = "pending"
            backoff_seconds = CREATOR_WORKER_RETRY_BASE * (2**retry_count)
            next_retry = (
                datetime.now(timezone.utc) + timedelta(seconds=backoff_seconds)
            ).isoformat()
            logger.info(f"Creator sync job {job_id} will retry in {backoff_seconds}s")

        update_payload = {
            "status": status,
            "retry_count": retry_count + 1,
            "error_message": error,
            "retry_at": next_retry,
            "next_retry_at": next_retry,
        }
        if status == "failed":
            update_payload["completed_at"] = datetime.now(timezone.utc).isoformat()

        response = (
            supabase_client.table(CREATOR_SYNC_JOBS_TABLE)
            .update(update_payload)
            .eq("id", job_id)
            .execute()
        )

        return bool(response.data)

    except Exception as e:
        logger.exception(f"Error marking creator sync {job_id} as failed: {e}")
        return False


def archive_permanently_failed_creators(max_retries: int = 3, limit: int = 100) -> int:
    """Atomically archive exhausted syncs; archived_at is the terminal marker.

    The SQL RPC keeps sync_status within its allowed values, skips recovered or
    active creators, and serializes with enqueueing. Errors propagate so callers
    can fail closed instead of queueing more work after an uncertain cleanup.
    """
    if not supabase_client:
        raise RuntimeError("Supabase client not available for terminal creator archival")

    try:
        response = supabase_client.rpc(
            "archive_terminal_creator_syncs",
            {"p_max_retries": max_retries, "p_limit": limit},
        ).execute()
        archived_count = response.data
        if isinstance(archived_count, bool) or not isinstance(archived_count, int):
            raise RuntimeError(f"Unexpected terminal creator archival response: {archived_count!r}")
        if archived_count:
            logger.warning("Archived %d permanently failed creators", archived_count)
        return archived_count
    except Exception:
        logger.exception("Error archiving terminally failed creators")
        raise


def terminal_creator_auto_archive_enabled() -> bool:
    """Return whether scheduled workers may archive exhausted creators.

    Deliberately opt-in: archived creators disappear from browse and country
    listings even though their database rows remain available for recovery.
    """
    return os.getenv("CREATOR_WORKER_AUTO_ARCHIVE_TERMINAL_FAILURES", "").strip().lower() == "true"


# =============================================================================
# 📊 Creator Stats Management (NEW - Added for creator infrastructure)
# =============================================================================


def update_creator_stats(
    creator_id: str,
    stats: Dict[str, Any],
    job_id: int,
) -> bool:
    """
    Update creator stats after successful sync.

    Updates the creators table with current stats from YouTube API.
    Schema fields: current_subscribers, current_view_count, current_video_count, last_updated_at
    """
    if not supabase_client:
        logger.warning("Supabase client not available to update creator stats")
        return False

    try:
        # Update creators table with current stats
        # Match actual DB schema: current_subscribers, current_view_count, current_video_count
        payload = {
            "current_subscribers": stats.get("subscriber_count", 0),
            "current_view_count": stats.get("view_count", 0),
            "current_video_count": stats.get("video_count", 0),
            "last_updated_at": datetime.now(timezone.utc).isoformat(),
            "channel_name": stats.get("channel_name"),
            "channel_thumbnail_url": stats.get("channel_thumbnail"),
            "channel_url": f"https://www.youtube.com/channel/{stats.get('channel_id')}",
        }

        # Conditionally add optional fields if they exist in stats
        if "engagement_score" in stats:
            payload["engagement_score"] = stats.get("engagement_score")
        if "quality_grade" in stats:
            payload["quality_grade"] = stats.get("quality_grade")

        response = (
            supabase_client.table(CREATOR_TABLE).update(payload).eq("id", creator_id).execute()
        )

        if response.data:
            logger.info(f"Updated creator stats for {creator_id}")
        else:
            logger.error(f"Failed to update creator stats for {creator_id}")
            return False

        # Mark sync job complete
        if not mark_creator_sync_completed(job_id):
            logger.error(f"Failed to mark job {job_id} as completed")
            return False

        logger.info(f"Successfully updated stats for creator {creator_id}")
        return True

    except Exception as e:
        logger.exception(f"Error updating creator stats: {e}")
        return False


def get_creator_stats(creator_id: str) -> Optional[Dict[str, Any]]:
    """Get the current stats from the creators table."""
    if not supabase_client:
        logger.warning("Supabase client not available to get creator stats")
        return None

    # Guard against string "null" / empty strings that crash the UUID column
    if not creator_id or str(creator_id).strip().lower() in ("null", "none", ""):
        logger.warning("get_creator_stats called with invalid creator_id: %r", creator_id)
        return None

    try:
        # Use .limit(1) + list check rather than .single() — the latter sends
        # Accept: application/vnd.pgrst.object+json which PostgREST answers
        # with 406/PGRST116 when 0 rows are returned, causing a noisy
        # exception log for every legitimate "creator not found" case.
        response = _db_execute(
            lambda: (
                supabase_client.table(CREATOR_TABLE)
                .select("*")
                .eq("id", creator_id)
                .limit(1)
                .execute()
            )
        )

        if response.data:
            logger.info(f"Retrieved stats for creator {creator_id}")
            return response.data[0]
        else:
            logger.debug(f"No stats found for creator {creator_id}")
            return None

    except Exception as e:
        logger.exception(f"Error getting creator stats: {e}")
        return None


def get_category_peer_benchmarks(category: str) -> dict[str, float]:
    """
    Return p75 views-per-video and viral-coeff for all synced creators
    in ``category``.  Used by the Growth Blueprint scorer to contextualise
    a single creator against its cohort.

    Fetches only the four numeric columns needed; typically <200 rows per
    category so the PostgREST default limit (1 000) is not a concern.

    Returns:
        {"peer_vpv_p75": float, "peer_vc_p75": float}
        Both values are 0.0 when the category has no synced peers.
    """
    _default = {"peer_vpv_p75": 0.0, "peer_vc_p75": 0.0, "peer_engagement_p75": 0.0}

    if not supabase_client or not category:
        return _default

    try:
        resp = _db_execute(
            lambda: (
                supabase_client.table(CREATOR_TABLE)
                .select(
                    "current_view_count,"
                    "current_video_count,"
                    "views_change_30d,"
                    "current_subscribers,"
                    "engagement_score"
                )
                .eq("sync_status", "synced")
                .eq("primary_category", category)
                .gt("current_video_count", 0)
                .gt("current_subscribers", 0)
                .execute()
            )
        )
        rows = resp.data or []
        if not rows:
            return _default

        vpvs: list[float] = [
            r["current_view_count"] / r["current_video_count"]
            for r in rows
            if (r.get("current_view_count") or 0) > 0
        ]
        vcs: list[float] = [
            (r.get("views_change_30d") or 0) / r["current_subscribers"]
            for r in rows
            if (r.get("views_change_30d") or 0) >= 0
        ]

        eng_scores: list[float] = [
            float(val) for r in rows if (val := r.get("engagement_score")) and float(val) > 0
        ]

        def _p75(lst: list[float]) -> float:
            if not lst:
                return 0.0
            s = sorted(lst)
            return s[min(int(len(s) * 0.75), len(s) - 1)]

        return {
            "peer_vpv_p75": _p75(vpvs),
            "peer_vc_p75": _p75(vcs),
            "peer_engagement_p75": _p75(eng_scores),
        }

    except Exception as exc:
        # Log and swallow only network/transport and Supabase API errors so that
        # the caller always gets a usable default instead of a 500 page.
        # Programming errors (AttributeError, TypeError, etc.) are re-raised so
        # they surface in logs and are not silently swallowed as "empty data".
        try:
            import httpx

            _SWALLOWED = (httpx.TransportError, httpx.TimeoutException)
        except ImportError:
            _SWALLOWED = ()
        _SWALLOWED = _SWALLOWED + (TimeoutError, ConnectionError, OSError)
        if isinstance(exc, _SWALLOWED):
            logger.warning(
                "get_category_peer_benchmarks: transient error for '%s': %s",
                category,
                exc,
            )
            return _default
        # postgrest.exceptions.APIError carries a .code attribute (e.g. 400,
        # 500).  Match by type name — consistent with the _is_transient_disconnect
        # pattern — so only PostgREST errors are swallowed, not any exception
        # that happens to have a .code attribute.
        if type(exc).__name__ == "APIError" and getattr(exc, "code", None) is not None:
            logger.warning(
                "get_category_peer_benchmarks: API error for '%s': %s",
                category,
                exc,
            )
            return _default
        # Unexpected programming error — re-raise so it's caught in tests.
        logger.exception("get_category_peer_benchmarks: unexpected error for '%s'", category)
        raise


def get_category_leaderboard(category: str, limit: int = 5) -> list[dict]:
    """
    Return the top-N synced creators in ``category`` ranked by engagement score
    descending.  Used to render the Niche Leaderboard widget on creator profiles.

    Args:
        category: Primary category string (e.g. "Gaming", "Tech").
        limit:    Number of rows to return (default 5, max 10).

    Returns:
        List of dicts with keys: id, channel_name, channel_thumbnail_url,
        custom_url, engagement_score, current_subscribers.
        Empty list when the category is unknown or DB is unavailable.
    """
    if not supabase_client or not category:
        return []

    safe_limit = max(1, min(10, limit))
    try:
        resp = _db_execute(
            lambda: (
                supabase_client.table(CREATOR_TABLE)
                .select(
                    "id,"
                    "channel_name,"
                    "channel_thumbnail_url,"
                    "custom_url,"
                    "engagement_score,"
                    "current_subscribers"
                )
                .eq("sync_status", "synced")
                .eq("primary_category", category)
                .gt("engagement_score", 0)
                .order("engagement_score", desc=True)
                .limit(safe_limit)
                .execute()
            )
        )
        return resp.data or []
    except Exception:
        logger.exception("get_category_leaderboard: error for '%s'", category)
        return []


def get_country_creator_rank(creator_id: str) -> int | None:
    """Return an exact, list-eligible country rank, or None when unavailable.

    Migration 098 owns target eligibility and deterministic subscriber/ID
    ordering. Never fall back to the legacy count: it can badge a creator
    excluded from the country list.
    """
    if not supabase_client or not creator_id:
        return None
    try:
        response = _db_execute_readonly_without_read_timeout(
            lambda: supabase_client.rpc(
                "get_country_creator_rank", {"p_creator_id": creator_id}
            ).execute()
        )
        return int(response.data) if response.data is not None else None
    except Exception:
        logger.exception("Error computing country rank for creator %s", creator_id)
        return None


def get_country_creator_rank_snapshot(creator_id: str) -> tuple[int, str] | None:
    """Return a fresh country-rank snapshot and its timestamp, or None."""
    if not supabase_client or not creator_id:
        return None
    try:
        response = _db_execute_readonly_without_read_timeout(
            lambda: supabase_client.rpc(
                "get_country_creator_rank_snapshot", {"p_creator_id": creator_id}
            ).execute()
        )
        rows = response.data or []
        if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
            return None
        rank = rows[0].get("country_rank")
        sampled_at = rows[0].get("sampled_at")
        if (
            isinstance(rank, bool)
            or not isinstance(rank, int)
            or rank <= 0
            or not isinstance(sampled_at, str)
        ):
            return None
        timestamp = datetime.fromisoformat(sampled_at.replace("Z", "+00:00"))
        if timestamp.tzinfo is None:
            return None
        return rank, sampled_at
    except Exception:
        logger.exception("Error reading country-rank snapshot for creator %s", creator_id)
        return None


def get_creator_rank(
    current_subscribers: int,
    filter_key: str,
    filter_val: str,
) -> int | None:
    """
    Return this creator's 1-based subscriber rank within a filtered segment.

    Uses a server-side COUNT — zero rows transferred to the application.
    Rank = COUNT(synced creators in segment with MORE subscribers) + 1

    Args:
        current_subscribers: This creator's current subscriber count.
        filter_key:  Column to filter on. Validated against allowlist.
        filter_val:  Value to match (e.g. "US", "en", "Gaming").

    Returns:
        Integer rank (1 = top of segment) or None on any error.
    """
    # Allowlist prevents column injection via dynamic filter_key
    _ALLOWED = frozenset({"country_code", "default_language", "primary_category"})
    if not supabase_client or not current_subscribers or not filter_val:
        return None
    if filter_key not in _ALLOWED:
        logger.warning("[DB] get_creator_rank: disallowed filter_key %s", filter_key)
        return None

    def _is_transient(exc: BaseException) -> bool:
        """Retry only on network/transport failures and Supabase 5xx responses."""
        # httpx transport errors (connection reset, timeout, etc.)
        try:
            import httpx

            if isinstance(exc, (httpx.TransportError, httpx.TimeoutException)):
                return True
        except ImportError:
            pass
        # stdlib network errors
        if isinstance(exc, (TimeoutError, ConnectionError, OSError)):
            return True
        # PostgREST APIError / supabase-py errors carry a .code (PG error code)
        # or a .status_code attribute; retry only on 5xx backend failures
        status_code = getattr(exc, "status_code", None) or getattr(exc, "code", None)
        if isinstance(status_code, int) and 500 <= status_code < 600:
            return True
        # PG error code 57014 = query_canceled (statement timeout)
        pg_code = getattr(exc, "code", None)
        if pg_code == "57014":
            return True
        return False

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=4),
        retry=retry_if_exception(_is_transient),
        reraise=False,
        before_sleep=before_sleep_log(logger, logging.WARNING),
    )
    def _fetch_rank():
        try:
            resp = (
                supabase_client.table(CREATOR_TABLE)
                .select("id", count="estimated")
                .eq("sync_status", "synced")
                .gt("current_subscribers", current_subscribers)
                .eq(filter_key, filter_val)
                .limit(1)
                .execute()
            )
        except Exception as exc:
            # Narrow to PostgREST APIError only (matched by class name, consistent
            # with the _is_transient_disconnect pattern used elsewhere in this file)
            # so unexpected programming errors still surface via re-raise.
            # 400 = Cloudflare WAF rejection — triggered by the now-removed
            # `channel_name=not.is.null` PostgREST pattern and by values like
            # "Film & Animation" whose URL-encoded %26 trips parameter-pollution
            # WAF rules. Not retryable; return None for this non-critical field.
            if type(exc).__name__ == "APIError" and getattr(exc, "code", None) == 400:
                logger.debug(
                    "[DB] get_creator_rank: 400 for %s=%r — skipping rank (%s)",
                    filter_key,
                    filter_val,
                    exc,
                )
                return None
            raise
        above = getattr(resp, "count", None)
        return int(above) + 1 if above is not None else None

    try:
        return _fetch_rank()
    except Exception:
        logger.exception("Error computing rank for %s=%s after retries", filter_key, filter_val)
        return None


def get_top_creators_by_growth(limit: int = 20) -> List[Dict[str, Any]]:
    """
    Get top creators by subscriber count.

    Note: Growth rates require historical data tables (not yet implemented).
    For now, sort by current_subscribers as a proxy.
    """
    if not supabase_client:
        logger.warning("Supabase client not available to fetch top creators")
        return []

    try:
        response = (
            supabase_client.table(CREATOR_TABLE)
            .select(
                "id, channel_id, channel_name, channel_url, "
                "channel_thumbnail_url, current_subscribers, "
                "current_view_count, current_video_count, last_updated_at"
            )
            .order("current_subscribers", desc=True)
            .limit(limit)
            .execute()
        )

        creators = response.data if response.data else []
        logger.info(f"Retrieved {len(creators)} top creators by subscriber count")
        return creators

    except Exception as e:
        logger.exception(f"Error getting top creators: {e}")
        return []


def get_top_creators_by_engagement(limit: int = 20) -> List[Dict[str, Any]]:
    """
    Get top creators by view count.

    Note: Engagement metrics require additional data (not in current schema).
    For now, sort by current_view_count as a proxy.
    """
    if not supabase_client:
        logger.warning("Supabase client not available to fetch top creators")
        return []

    try:
        response = (
            supabase_client.table(CREATOR_TABLE)
            .select(
                "id, channel_id, channel_name, channel_url, "
                "channel_thumbnail_url, current_subscribers, "
                "current_view_count, current_video_count, last_updated_at"
            )
            .order("current_view_count", desc=True)
            .limit(limit)
            .execute()
        )

        creators = response.data if response.data else []
        logger.info(f"Retrieved {len(creators)} top creators by view count")
        return creators

    except Exception as e:
        logger.exception(f"Error getting top creators: {e}")
        return []
        return creators

    except Exception as e:
        logger.exception(f"Error getting top creators by engagement: {e}")
        return []


def get_job_progress(playlist_url: str) -> Dict[str, Any]:
    """
    Fetch job progress for polling updates.

    Always returns a dictionary. If no job exists, returns default values.

    Returns:
        Dict with keys:
        - job_id: int | None (renamed from 'id')
        - status: str | None
        - progress: float (0.0-1.0, guaranteed non-null)
        - started_at: str (ISO) | None
        - error: str | None
    """
    # ✅ Define default response for "no job found" case
    default_response = {
        "job_id": None,
        "status": None,
        "progress": 0.0,
        "started_at": None,
        "error": None,
    }

    if not supabase_client:
        logger.warning("Supabase client not available to fetch job progress")
        return {**default_response, "error": "Database unavailable"}

    try:
        response = (
            supabase_client.table(PLAYLIST_JOBS_TABLE)
            .select("id, status, progress, started_at, error, retry_count")
            .eq("playlist_url", playlist_url)
            .order("created_at", desc=True)
            .limit(1)
            .execute()
        )

        if not response.data:
            logger.debug(f"No job found for playlist: {playlist_url}")
            return default_response

        job = response.data[0]

        # ✅ Normalize field names
        job["job_id"] = job.pop("id", None)

        # ✅ Include retry_count
        job["retry_count"] = job.get("retry_count", 0)

        # ✅ Ensure progress is float and clamped to [0.0, 1.0]
        raw_progress = job.get("progress")

        if raw_progress is None:
            job["progress"] = 0.0
        else:
            try:
                progress = float(raw_progress)
                # Clamp to valid range
                job["progress"] = max(0.0, min(1.0, progress))
            except (TypeError, ValueError):
                logger.warning(
                    f"Invalid progress value for {playlist_url}: {raw_progress!r}. "
                    f"Defaulting to 0.0"
                )
                job["progress"] = 0.0

        return job

    except Exception as e:
        logger.exception(f"Error fetching job progress for {playlist_url}: {e}")
        return {**default_response, "error": str(e)}


def get_estimated_stats(video_count: int) -> Dict[str, Any]:
    """
    Generate rough estimates for stats based on video count.
    Used to show user "what they'll discover" during processing.

    These are intentionally conservative estimates.
    """
    # Assumptions:
    # - Average video: 50K views, 1.5K likes, 150 comments
    # - Variance by channel type (music, vlog, tutorial, etc.)

    avg_views_per_video = 50_000
    avg_likes_per_video = 1_500
    avg_comments_per_video = 150

    return {
        "estimated_total_views": video_count * avg_views_per_video,
        "estimated_total_likes": video_count * avg_likes_per_video,
        "estimated_total_comments": video_count * avg_comments_per_video,
        "note": "These are rough estimates and will be refined during processing",
    }


# =============================================================================
# Dashboard events (views / shares)
# =============================================================================


def record_dashboard_event(
    supabase: Optional[SupabaseLike] = None,
    dashboard_id: str = "",
    event_type: str = "view",
) -> None:
    """
    Record a dashboard event (view, share, etc) in the dashboard_events table.

    Args:
        supabase: Supabase client (uses global if not provided)
        dashboard_id: Dashboard ID to record event for
        event_type: Type of event ('view', 'share', etc)
    """
    client = supabase or supabase_client
    if not client:
        logger.warning("Supabase client not available to record event")
        return

    # ✅ Validate event_type
    if event_type not in ("view", "share"):
        logger.warning(f"Invalid event_type: {event_type}. Must be 'view' or 'share'")
        return

    try:
        # ✅ Insert into dashboard_events table (NOT playlist_stats)
        payload = {
            "dashboard_id": dashboard_id,
            "event_type": event_type,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }

        client.table("dashboard_events").insert(payload).execute()

        logger.debug(f"Recorded {event_type} event for dashboard {dashboard_id}")

    except Exception as e:
        logger.warning(f"Failed to record dashboard event: {e}")
        # Don't raise - event tracking is non-critical


def get_dashboard_event_counts(
    supabase: Optional[SupabaseLike] = None, dashboard_id: str = ""
) -> dict:
    """
    Get event counts for a dashboard by aggregating from dashboard_events table.

    Args:
        supabase: Supabase client (uses global if not provided)
        dashboard_id: Dashboard ID to fetch events for

    Returns:
        dict with event_type -> count mapping (e.g., {"view": 5, "share": 2})
    """
    client = supabase or supabase_client
    if not client:
        logger.warning("Supabase client not available to fetch event counts")
        return {"view": 0, "share": 0}

    try:
        # ✅ Query dashboard_events table (NOT playlist_stats)
        response = (
            client.table("dashboard_events")
            .select("event_type")
            .eq("dashboard_id", dashboard_id)
            .execute()
        )

        # ✅ Aggregate counts by event_type
        counts = {"view": 0, "share": 0}

        if response.data:
            for event in response.data:
                event_type = event.get("event_type")
                if event_type in counts:
                    counts[event_type] += 1

        logger.debug(f"Event counts for {dashboard_id}: {counts}")
        return counts

    except Exception as e:
        logger.warning(f"Failed to get event counts for {dashboard_id}: {e}")
        return {"view": 0, "share": 0}


def get_dashboard_stats_by_id(
    dashboard_id: str,
    user_id: Optional[str] = None,
) -> Optional[Dict[str, Any]]:
    """
    Fetch complete playlist stats directly by dashboard_id.

    This function is used for loading existing dashboards and does NOT filter by date,
    ensuring that dashboards created on previous days are still accessible.

    Args:
        dashboard_id: The dashboard ID (MD5 hash of playlist URL)
        user_id: Optional user_id for ownership filtering

    Returns:
        Complete stats dict with df_json, summary_stats, etc., or None if not found
    """
    if not supabase_client:
        logger.warning("Supabase client not available")
        return None

    try:
        query = (
            supabase_client.table(PLAYLIST_STATS_TABLE).select("*").eq("dashboard_id", dashboard_id)
        )

        # Filter by user if provided
        if user_id is not None:
            query = query.eq("user_id", user_id)

        response = query.order("processed_on", desc=True).limit(1).execute()

        if response.data and len(response.data) > 0:
            row = response.data[0]

            # Validate df_json
            df_json = row.get("df_json")
            if _is_empty_json(df_json):
                logger.warning(
                    f"[Dashboard] Found invalid/empty data for dashboard_id={dashboard_id}"
                )
                return None

            logger.info(f"[Dashboard] Loaded dashboard: {dashboard_id} (user={user_id})")

            # Deserialize JSON fields
            if row.get("summary_stats"):
                try:
                    row["summary_stats"] = json.loads(row["summary_stats"])
                except json.JSONDecodeError as e:
                    logger.error(f"Failed to parse summary_stats: {e}")
                    row["summary_stats"] = {}

            return row
        else:
            logger.warning(f"[Dashboard] Not found: {dashboard_id} (user={user_id})")
            return None

    except Exception as e:
        logger.exception(f"Failed to fetch dashboard {dashboard_id}: {e}")
        return None


def resolve_playlist_url_from_dashboard_id(
    dashboard_id: str,
    user_id: Optional[str] = None,
) -> Optional[str]:
    """
    Resolve playlist_url from dashboard_id, optionally scoped to a user.

    Note: Uses 64-bit MD5 hash. Collision probability:
    - 100K playlists: ~0.00003%
    - 1M playlists: ~0.003%
    - 10M playlists: ~0.3%

    If collision occurs, returns most recent playlist for that user (or any user if user_id=None)
    """
    if not supabase_client:
        return None

    try:
        query = (
            supabase_client.table(PLAYLIST_STATS_TABLE)
            .select("playlist_url")
            .eq("dashboard_id", dashboard_id)
        )

        # Filter by user if provided
        if user_id is not None:
            query = query.eq("user_id", user_id)

        response = query.order("processed_on", desc=True).limit(1).execute()

        return response.data[0]["playlist_url"] if response.data else None

    except Exception as e:
        logger.exception(f"Failed to resolve dashboard_id={dashboard_id} (user={user_id}): {e}")
        return None


def get_user_dashboards(
    user_id: str,
    search: str = "",
    sort: str = "recent",
    limit: Optional[int] = None,
    offset: int = 0,
) -> list[dict]:
    """
    Get all dashboards owned by a user with optional filtering and sorting.

    Args:
        user_id: User ID from session
        search: Optional search query for title/channel (sanitized)
        sort: Sort option ('recent', 'views', 'videos', 'title')
        limit: Optional maximum number of rows to return
        offset: Optional number of rows to skip when paginating

    Returns:
        List of dashboard metadata dicts sorted according to sort parameter
    """
    if not supabase_client:
        logger.warning("Supabase client not available for get_user_dashboards")
        return []

    try:
        # Build base query
        query = (
            supabase_client.table(PLAYLIST_STATS_TABLE)
            .select(
                "dashboard_id, playlist_url, title, channel_name, "
                "channel_thumbnail, video_count, view_count, processed_on, "
                "summary_stats, processed_date"
            )
            .eq("user_id", user_id)
        )

        # ✅ SECURITY: Escape wildcards in search input
        if search:
            # Escape PostgreSQL ILIKE wildcards
            escaped_search = (
                search.replace("\\", "\\\\")  # Escape backslash first
                .replace("%", "\\%")  # Escape percent (any chars)
                .replace("_", "\\_")  # Escape underscore (single char)
            )

            search_pattern = f"%{escaped_search}%"

            query = query.or_(f"title.ilike.{search_pattern},channel_name.ilike.{search_pattern}")

        # Apply sorting
        if sort == "views":
            query = query.order("view_count", desc=True)
        elif sort == "videos":
            query = query.order("video_count", desc=True)
        elif sort == "title":
            query = query.order("title", desc=False)
        else:  # recent
            query = query.order("processed_on", desc=True)

        if offset:
            query = query.offset(max(offset, 0))
        if limit is not None:
            query = query.limit(limit)

        # Execute query
        response = query.execute()
        dashboards = response.data or []

        logger.info(
            f"✅ Found {len(dashboards)} dashboards for user {user_id} "
            f"(search='{search}', sort='{sort}')"
        )

        return dashboards

    except Exception as e:
        logger.exception(f"Failed to fetch dashboards for user {user_id}: {e}")
        return []


# ============================================================================
# ❤️  User Favourite Creators
# ============================================================================

_USER_FAVOURITE_CREATORS_TABLE = USER_FAVOURITE_CREATORS_TABLE


def add_favourite_creator(user_id: str, creator_id: str) -> bool:
    """
    Mark a creator as a favourite for a user.

    Uses upsert so the call is idempotent — calling it twice does not
    raise an error or duplicate the row.

    Returns True on success, False on failure.
    """
    if not supabase_client or not user_id or not creator_id:
        return False
    try:
        supabase_client.table(_USER_FAVOURITE_CREATORS_TABLE).upsert(
            {"user_id": user_id, "creator_id": creator_id},
            on_conflict="user_id,creator_id",
        ).execute()
        logger.info("[Favourites] Added creator %s for user %s", creator_id, user_id)
        return True
    except Exception as exc:
        logger.exception("[Favourites] add_favourite_creator failed: %s", exc)
        return False


def add_favourite_creators_bulk(user_id: str, creator_ids: list[str]) -> int:
    """
    Mark many creators as favourites for a user.

    This powers the outreach harness: curated lists are bulk-saved into the
    existing saved-creators pool, which the outreach export already understands.

    Returns the number of unique creator IDs attempted. Upsert makes existing
    favourites a no-op.
    """
    unique_ids = [cid for cid in dict.fromkeys(creator_ids) if cid]
    if not supabase_client or not user_id or not unique_ids:
        return 0
    try:
        payload = [{"user_id": user_id, "creator_id": creator_id} for creator_id in unique_ids]
        supabase_client.table(_USER_FAVOURITE_CREATORS_TABLE).upsert(
            payload,
            on_conflict="user_id,creator_id",
        ).execute()
        logger.info("[Favourites] Bulk-added %d creators for user %s", len(unique_ids), user_id)
        return len(unique_ids)
    except Exception as exc:
        logger.exception("[Favourites] add_favourite_creators_bulk failed: %s", exc)
        return 0


def remove_favourite_creator(user_id: str, creator_id: str) -> bool:
    """
    Remove a creator from a user's favourites.

    Returns True on success (including when the row did not exist),
    False if the delete raised an unexpected error.
    """
    if not supabase_client or not user_id or not creator_id:
        return False
    try:
        supabase_client.table(_USER_FAVOURITE_CREATORS_TABLE).delete().eq("user_id", user_id).eq(
            "creator_id", creator_id
        ).execute()
        logger.info("[Favourites] Removed creator %s for user %s", creator_id, user_id)
        return True
    except Exception as exc:
        logger.exception("[Favourites] remove_favourite_creator failed: %s", exc)
        return False


def is_creator_favourited(user_id: str, creator_id: str) -> bool:
    """
    Return True if the user has favourited this creator, False otherwise.

    Performs a lightweight COUNT query so it works even when the creator
    row has been deleted (returns False in that case too).
    """
    if not supabase_client or not user_id or not creator_id:
        return False
    try:
        resp = (
            supabase_client.table(_USER_FAVOURITE_CREATORS_TABLE)
            .select("id", count="exact")
            .eq("user_id", user_id)
            .eq("creator_id", creator_id)
            .limit(1)
            .execute()
        )
        return (resp.count or 0) > 0
    except Exception as exc:
        logger.exception("[Favourites] is_creator_favourited failed: %s", exc)
        return False


def get_user_favourite_creator_ids(user_id: str) -> set[str]:
    """
    Return the set of creator UUIDs the user has favourited.

    Fetches only the creator_id column so the query is lightweight even
    when a user has many favourites.  Used by list/browse views to render
    heart icons without an extra per-creator query.
    """
    if not supabase_client or not user_id:
        return set()
    try:
        resp = (
            supabase_client.table(_USER_FAVOURITE_CREATORS_TABLE)
            .select("creator_id")
            .eq("user_id", user_id)
            .execute()
        )
        return {row["creator_id"] for row in (resp.data or [])}
    except Exception as exc:
        logger.exception("[Favourites] get_user_favourite_creator_ids failed: %s", exc)
        return set()


def get_user_favourite_creators(user_id: str, limit: int = 50) -> List[Dict[str, Any]]:
    """
    Return full creator rows for all creators the user has favourited,
    ordered by most-recently-favourited first.

    Performs an explicit join via two queries:
      1. Fetch creator_id list (ordered by fav.created_at DESC)
      2. Fetch full creator rows for those IDs

    This avoids requiring a Supabase foreign-table join and works with the
    existing supabase-py query builder.

    Returns a list of creator dicts (same shape as get_creators() rows)
    ordered by when the user favourited them, newest first.
    """
    if not supabase_client or not user_id:
        return []
    try:
        # Step 1: get ordered creator_id list
        fav_resp = (
            supabase_client.table(_USER_FAVOURITE_CREATORS_TABLE)
            .select("creator_id, created_at")
            .eq("user_id", user_id)
            .order("created_at", desc=True)
            .limit(limit)
            .execute()
        )
        rows = fav_resp.data or []
        if not rows:
            return []

        creator_ids = [r["creator_id"] for r in rows]

        # Step 2: fetch full creator rows for those IDs
        creators_resp = (
            supabase_client.table(CREATOR_TABLE).select("*").in_("id", creator_ids).execute()
        )
        creators_by_id = {c["id"]: c for c in (creators_resp.data or [])}

        # Re-order to match the fav order (most recently favourited first)
        return [creators_by_id[cid] for cid in creator_ids if cid in creators_by_id]

    except Exception as exc:
        logger.exception("[Favourites] get_user_favourite_creators failed: %s", exc)
        return []


def get_favourite_creators_with_stats(user_id: str, limit: int = 50) -> List[Dict[str, Any]]:
    """
    Return a bounded set of saved creators and the fields needed for Watchlist Pulse.

    Fetches a focused set of columns needed for the Watchlist Pulse card:
        channel_name, channel_thumbnail_url, current_subscribers,
        subscribers_change_30d, growth_window_days, engagement_score,
        quality_grade, country_code, primary_category

    Two-query pattern (same as get_user_favourite_creators) because supabase-py
    does not support cross-table ORDER BY in a single .select() call. The caller
    ranks the bounded set using normalized growth, not raw deltas.
    """
    if not supabase_client or not user_id:
        return []
    try:
        fav_resp = (
            supabase_client.table(_USER_FAVOURITE_CREATORS_TABLE)
            .select("creator_id")
            .eq("user_id", user_id)
            .order("created_at", desc=True)
            .limit(limit)
            .execute()
        )
        rows = fav_resp.data or []
        if not rows:
            return []

        creator_ids = [r["creator_id"] for r in rows]

        creator_columns = (
            "id, channel_name, channel_thumbnail_url, current_subscribers, "
            "subscribers_change_30d, growth_window_days, hidden_subscriber_count, "
            "sync_status, engagement_score, quality_grade, country_code, "
            "primary_category, category"
        )
        try:
            creators_resp = (
                supabase_client.table(CREATOR_TABLE)
                .select(creator_columns)
                .in_("id", creator_ids)
                .execute()
            )
        except Exception as exc:
            # Migration 075 adds growth_window_days. During a rolling deploy, keep
            # saved creators visible and mark their growth unavailable until the
            # schema is ready. Do not retry unrelated database failures.
            message = str(exc).lower()
            missing_growth_window = "growth_window_days" in message and (
                "does not exist" in message
                or "schema cache" in message
                or getattr(exc, "code", None) in {"42703", "PGRST204"}
            )
            if not missing_growth_window:
                raise
            logger.warning(
                "[Favourites] growth_window_days is unavailable; returning saved creators "
                "without normalized growth during schema rollout"
            )
            creators_resp = (
                supabase_client.table(CREATOR_TABLE)
                .select(
                    "id, channel_name, channel_thumbnail_url, current_subscribers, "
                    "subscribers_change_30d, hidden_subscriber_count, sync_status, "
                    "engagement_score, quality_grade, country_code, primary_category, category"
                )
                .in_("id", creator_ids)
                .execute()
            )
        return creators_resp.data or []

    except Exception as exc:
        logger.exception("[Favourites] get_favourite_creators_with_stats failed: %s", exc)
        return []


# ============================================================================
# 🤝  Creator Peers  (embedding-based similarity)
# ============================================================================

_CREATOR_PEERS_TABLE = "creator_peers"

# Maximum number of IDs to include in a single PostgREST IN() query.
# Cloudflare's WAF rejects long URLs (~2 kB limit), but the Supabase SDK
# automatically switches to POST for large IN() queries, which have no such limit.
# Set to 100 to minimize database round-trips. Requires Supabase SDK >= 2.0.0.
# Testing confirms 50-100 UUIDs in a single POST request is fast and reliable.
_HYDRATION_BATCH_SIZE = 100

# Fields fetched for each peer creator — same subset used by the similar-rail tiles
_PEER_CREATOR_FIELDS = (
    "id, channel_name, channel_thumbnail_url, "
    "current_subscribers, quality_grade, primary_category, country_code"
)

# Extended fields for the /creators/like/{handle} lookalike page display
# (not the CSV export). Includes engagement metrics and contact flags but
# excludes extracted contact columns to keep queries smaller and faster.
# Used for the rendered HTML page (user-facing peer cards).
_PEER_CREATOR_FIELDS_FOR_DISPLAY = (
    "id, channel_name, channel_url, custom_url, "
    "channel_thumbnail_url, channel_description, "
    "current_subscribers, current_view_count, current_video_count, "
    "subscribers_change_30d, views_change_30d, growth_window_days, channel_age_days, "
    "topic_categories, is_made_for_kids, hidden_subscriber_count, sync_status, availability_status, "
    "engagement_score, quality_grade, primary_category, "
    "country_code, default_language, "
    "has_contact_info, contact_signals_extracted_at, last_synced_at"
)

# Extended fields for the /creators/like/{handle}/export CSV download — adds the
# columns ContactExtractorService.build_creator_contact_row needs (channel_id,
# extracted_* contact columns from migration 040). Only fetched when exporting to
# avoid bloating every page render with data that won't be displayed.
_PEER_CREATOR_FIELDS_WITH_CONTACT = (
    "id, channel_id, channel_name, channel_url, custom_url, "
    "channel_thumbnail_url, channel_description, keywords, "
    "current_subscribers, current_view_count, current_video_count, "
    "subscribers_change_30d, views_change_30d, growth_window_days, channel_age_days, "
    "topic_categories, is_made_for_kids, hidden_subscriber_count, sync_status, "
    "engagement_score, quality_grade, primary_category, "
    "country_code, default_language, "
    "has_contact_info, contact_signals_extracted_at, "
    "extracted_email, extracted_website, extracted_instagram, "
    "extracted_x, extracted_tiktok, extracted_linkedin, "
    "transcript_keywords, transcript_keywords_metadata, transcript_keywords_updated_at"
)


def get_embedding_peers(
    creator_id: str,
    peer_type: str = "embedding_v1",
    limit: int = 20,
    *,
    hydrate_limit: Optional[int] = None,
    include_contacts: bool = False,
) -> Optional[Tuple[List[Dict[str, Any]], int]]:
    """Return hydrated creator dicts for the embedding-based peer list.

    Two-query pattern:
      1. Fetch the peer_list (ordered UUID array) from creator_peers.
      2. Fetch the matching creator rows in batches, then re-order to match
         the ranked list.

    Args:
        creator_id:    Seed creator UUID.
        peer_type:     Which embedding bucket to look up (default ``embedding_v1``).
        limit:         Maximum peers counted / returned.
        hydrate_limit: When set, only this many peers are fetched from the DB
                       in step 2 (useful when the caller only needs a small rail
                       but still wants ``total`` for CTA copy).  Defaults to
                       ``limit`` (hydrate everything counted).
        include_contacts: When True, fetches the wider field set that
                       ``ContactExtractorService.build_creator_contact_row``
                       needs (extracted_* contact columns + growth deltas).
                       Used by ``/creators/like/{handle}``.

    Returns:
        ``(creators, total)`` tuple where ``creators`` is the hydrated list in
        similarity order and ``total`` is the count of available peers (up to
        ``limit``) before the ``hydrate_limit`` slice is applied.
        Returns ``None`` when creator_id has no peer row for this peer_type so
        callers can suppress the section entirely.
    """
    if not supabase_client or not creator_id:
        return None
    try:
        # Step 1: fetch the full ranked peer_list (one lightweight JSONB read).
        resp = _db_execute(
            lambda: (
                supabase_client.table(_CREATOR_PEERS_TABLE)
                .select("peer_list")
                .eq("creator_id", creator_id)
                .eq("peer_type", peer_type)
                .limit(1)
                .execute()
            )
        )
        rows = resp.data or []
        if not rows:
            return None  # caller must hide the section

        all_peer_ids: list[str] = (rows[0].get("peer_list") or [])[:limit]
        if not all_peer_ids:
            return None

        total = len(all_peer_ids)  # count before the hydrate_limit slice

        # Clamp hydrate_limit to a valid range so unexpected inputs don't
        # cause confusing behaviour or unnecessary extra batching work.
        effective_hydrate = (
            max(0, min(hydrate_limit, total)) if hydrate_limit is not None else total
        )
        fetch_ids = all_peer_ids[:effective_hydrate]

        # Step 2: hydrate creator rows for the IDs we actually need to display.
        # Batched in chunks of _HYDRATION_BATCH_SIZE (Supabase SDK uses POST for
        # large IN() queries, which have no URL length limit).
        if include_contacts:
            fields = _PEER_CREATOR_FIELDS_WITH_CONTACT  # CSV export: full contact data
        else:
            fields = _PEER_CREATOR_FIELDS_FOR_DISPLAY  # Page display: lighter payload
        creators_by_id: dict[str, dict] = {}
        for i in range(0, len(fetch_ids), _HYDRATION_BATCH_SIZE):
            batch = fetch_ids[i : i + _HYDRATION_BATCH_SIZE]

            def fetch_batch(columns):
                return _db_execute(
                    lambda: (
                        supabase_client.table(CREATOR_TABLE)
                        .select(columns)
                        .in_("id", batch)
                        .execute()
                    )
                )

            try:
                batch_resp = fetch_batch(fields)
            except Exception as exc:
                if not _is_missing_growth_window_error(exc):
                    raise
                fields = _without_growth_window(fields)
                batch_resp = fetch_batch(fields)
            for c in batch_resp.data or []:
                creators_by_id[c["id"]] = c

        # Re-order to preserve similarity ranking from peer_list.
        creators = [creators_by_id[pid] for pid in fetch_ids if pid in creators_by_id]
        return creators, total

    except Exception as exc:
        logger.exception("[EmbeddingPeers] get_embedding_peers failed for %s: %s", creator_id, exc)
        return None


# ============================================================================
# 🔖  User Favourite Lists
# ============================================================================

_USER_FAVOURITE_LISTS_TABLE = USER_FAVOURITE_LISTS_TABLE

# Allowlist of valid list_key formats (checked on write)
_LIST_KEY_RE = re.compile(
    r"^(top-rated|global|most-active|rising|veterans|new-channels|by-country|by-category|by-language"
    r"|country:[A-Z]{2}"
    r"|category:[^:]{1,80}"
    r"|language:[a-z]{2,10})$"
)


def add_favourite_list(
    user_id: str,
    list_key: str,
    list_label: str,
    list_url: str,
) -> bool:
    """
    Bookmark a curated list for a user.

    Uses upsert on (user_id, list_key) so the call is idempotent.
    Validates list_key against an allowlist and list_url as an internal path.

    Returns True on success, False on failure.
    """
    if not supabase_client or not user_id:
        return False
    if not _LIST_KEY_RE.match(list_key):
        logger.warning("[FavLists] Rejected invalid list_key: %r", list_key)
        return False
    if not list_url.startswith("/lists"):
        logger.warning("[FavLists] Rejected non-internal list_url: %r", list_url)
        return False
    # Sanitise label: strip leading/trailing whitespace, cap length
    list_label = list_label.strip()[:100]
    try:
        supabase_client.table(_USER_FAVOURITE_LISTS_TABLE).upsert(
            {
                "user_id": user_id,
                "list_key": list_key,
                "list_label": list_label,
                "list_url": list_url,
            },
            on_conflict="user_id,list_key",
        ).execute()
        logger.info("[FavLists] Added list %s for user %s", list_key, user_id)
        return True
    except Exception as exc:
        logger.exception("[FavLists] add_favourite_list failed: %s", exc)
        return False


def remove_favourite_list(user_id: str, list_key: str) -> bool:
    """
    Remove a bookmarked list for a user.

    Returns True on success (including when the row did not exist).
    """
    if not supabase_client or not user_id or not list_key:
        return False
    try:
        supabase_client.table(_USER_FAVOURITE_LISTS_TABLE).delete().eq("user_id", user_id).eq(
            "list_key", list_key
        ).execute()
        logger.info("[FavLists] Removed list %s for user %s", list_key, user_id)
        return True
    except Exception as exc:
        logger.exception("[FavLists] remove_favourite_list failed: %s", exc)
        return False


def get_user_favourite_lists(user_id: str, limit: int = 50) -> List[Dict[str, Any]]:
    """
    Return all bookmarked lists for a user, ordered by most recently saved first.

    Each item has keys: list_key, list_label, list_url, created_at.
    """
    if not supabase_client or not user_id:
        return []
    try:
        resp = (
            supabase_client.table(_USER_FAVOURITE_LISTS_TABLE)
            .select("list_key, list_label, list_url, created_at")
            .eq("user_id", user_id)
            .order("created_at", desc=True)
            .limit(limit)
            .execute()
        )
        return resp.data or []
    except Exception as exc:
        logger.exception("[FavLists] get_user_favourite_lists failed: %s", exc)
        return []


def get_user_favourite_list_keys(user_id: str) -> frozenset:
    """
    Return the set of list_key strings the user has bookmarked.

    Lightweight: fetches only list_key column.  Used by list renderers to
    decide filled vs. outline heart icons without per-item DB queries.
    """
    if not supabase_client or not user_id:
        return frozenset()
    try:
        resp = (
            supabase_client.table(_USER_FAVOURITE_LISTS_TABLE)
            .select("list_key")
            .eq("user_id", user_id)
            .execute()
        )
        return frozenset(row["list_key"] for row in (resp.data or []))
    except Exception as exc:
        logger.exception("[FavLists] get_user_favourite_list_keys failed: %s", exc)
        return frozenset()


def get_or_create_creator_from_playlist(
    channel_id: str,
    channel_name: str,
    channel_url: str,
    channel_thumbnail_url: str | None = None,
    user_id: str | None = None,
) -> Optional[str]:
    """
    Get or create a creator row based on YouTube channel identity.

    ✅ UPDATED: Returns creator UUID, auto-queues for sync.

    Args:
        channel_id: YouTube channel ID (e.g., "UCxxxxx")
        channel_name: Creator's channel name
        channel_url: YouTube channel URL
        channel_thumbnail_url: Channel avatar URL
        user_id: Optional user who discovered (for future ownership)

    Returns:
        Creator UUID (id) if successful, None if error
    """
    if not isinstance(channel_id, str) or not ChannelIDValidator.is_valid(channel_id):
        logger.warning("Skipping playlist creator with invalid channel ID")
        return None

    if not supabase_client:
        logger.warning("Supabase client not available for creator discovery")
        return None

    try:
        # 1️⃣ Try to fetch existing creator
        response = (
            supabase_client.table(CREATOR_TABLE)
            .select("id")
            .eq("channel_id", channel_id)
            .limit(1)
            .execute()
        )

        if response.data:
            creator_id = response.data[0]["id"]
            logger.info(f"Creator {channel_id} already exists (id={creator_id})")

            # Opportunistic metadata refresh (update basic fields only)
            # Note: Stats (country_code, video_count, subscribers) are updated by creator_worker
            try:
                update_payload = {
                    "channel_name": channel_name,
                    "channel_url": channel_url,
                    "last_updated_at": datetime.now(timezone.utc).isoformat(),
                }
                # Only update thumbnail if we have a new value (avoid overwriting with None)
                if channel_thumbnail_url:
                    update_payload["channel_thumbnail_url"] = channel_thumbnail_url

                supabase_client.table(CREATOR_TABLE).update(update_payload).eq(
                    "id", creator_id
                ).execute()
                logger.debug(
                    f"Refreshed metadata for creator {channel_id} (last_updated_at updated)"
                )
            except Exception as e:
                logger.debug(f"Metadata refresh failed (non-critical): {e}")

            # Queue for sync if not recently synced (intelligent deduplication)
            try:
                creator_resp = (
                    supabase_client.table(CREATOR_TABLE)
                    .select("last_synced_at")
                    .eq("id", creator_id)
                    .single()
                    .execute()
                )

                last_synced = creator_resp.data.get("last_synced_at") if creator_resp.data else None
                should_queue = True
                # Use shorter interval for rediscovered creators vs scheduled syncs
                sync_threshold = CREATOR_REDISCOVERY_THRESHOLD_DAYS

                if last_synced:
                    last_synced_dt = datetime.fromisoformat(last_synced)
                    days_since_sync = (datetime.now(timezone.utc) - last_synced_dt).days
                    should_queue = days_since_sync >= sync_threshold

                    if not should_queue:
                        logger.debug(
                            f"Skipping sync queue for {channel_id} - synced {days_since_sync} days ago "
                            f"(threshold: {sync_threshold} days)"
                        )
                    else:
                        logger.info(
                            f"Re-queuing {channel_id} for sync - last synced {days_since_sync} days ago"
                        )

                if should_queue:
                    if not queue_creator_sync(creator_id, source="rediscovered"):
                        logger.warning(f"Failed to queue existing creator {creator_id} for sync")

            except Exception as e:
                logger.debug(f"Sync queuing check failed (non-critical): {e}", exc_info=True)

            return creator_id

        # 2️⃣ Create new creator
        insert_payload = {
            "channel_id": channel_id,
            "channel_name": channel_name,
            "channel_url": channel_url,
            "channel_thumbnail_url": channel_thumbnail_url,
            # Ensure these essential fields have default values
            "current_subscribers": 0,
            "current_view_count": 0,
            "current_video_count": 0,
            # Country code can be null initially (will be filled by sync worker)
        }

        insert_resp = supabase_client.table(CREATOR_TABLE).insert(insert_payload).execute()

        if not insert_resp.data:
            logger.error(f"Failed to insert creator {channel_id}")
            return None

        creator_id = insert_resp.data[0]["id"]
        logger.info(f"Discovered new creator {channel_id} (id={creator_id})")

        # 3️⃣ Queue for immediate sync (high priority for new creators)
        if not queue_creator_sync(creator_id, source="discovered"):
            logger.warning(f"Failed to queue creator {creator_id} for sync")
        else:
            logger.debug(f"Queued creator {creator_id} for immediate sync")

        return creator_id

    except Exception as e:
        logger.exception(f"Error getting/creating creator {channel_id}: {e}")
        return None


def add_creator_manually(
    channel_id: str,
    channel_name: str,
    channel_url: str,
) -> Optional[str]:
    """
    Manual creator addition from UI endpoint.

    Args:
        channel_id: YouTube channel ID
        channel_name: Creator's name
        channel_url: YouTube URL

    Returns:
        Creator UUID if successful
    """
    if not supabase_client:
        logger.warning("Supabase client not available for manual creator add")
        return None

    try:
        # Check if already exists
        response = (
            supabase_client.table(CREATOR_TABLE)
            .select("id")
            .eq("channel_id", channel_id)
            .limit(1)
            .execute()
        )

        if response.data:
            creator_id = response.data[0]["id"]
            logger.info(f"Creator {channel_id} already exists")
            return creator_id

        # Create new
        insert_payload = {
            "channel_id": channel_id,
            "channel_name": channel_name,
            "channel_url": channel_url,
        }

        insert_resp = supabase_client.table(CREATOR_TABLE).insert(insert_payload).execute()

        if not insert_resp.data:
            logger.error(f"Failed to insert creator {channel_id}")
            return None

        creator_id = insert_resp.data[0]["id"]

        # Queue for sync
        queue_creator_sync(creator_id, source="manual")

        logger.info(f"Manually added creator {channel_id} (id={creator_id})")
        return creator_id

    except Exception as e:
        logger.exception(f"Error adding creator manually: {e}")
        return None


def find_creator_by_handle(handle: str) -> Optional[Dict[str, Any]]:
    """
    Find creator by YouTube handle (@username) or custom_url.

    Uses the normalized-handle RPC when available so both historical storage
    shapes (``mrbeast`` and ``@MrBeast``) resolve to the same creator.

    Args:
        handle: YouTube handle (e.g., "@MrBeast" or "MrBeast")

    Returns:
        Creator dict if found, None otherwise
    """
    if not supabase_client:
        logger.warning("Supabase client not available for handle search")
        return None

    creator = _find_creator_by_normalized_handle(handle)
    if creator:
        logger.info(f"Found creator by handle: {handle}")
        return creator

    logger.debug(f"No creator found with handle: {handle}")
    return None


def find_creator_by_channel_id(channel_id: str) -> Optional[Dict[str, Any]]:
    """Find a stored creator row by its canonical YouTube channel ID."""
    if not supabase_client or not ChannelIDValidator.is_valid(channel_id):
        return None
    try:
        response = _db_execute_readonly(
            lambda: (
                supabase_client.table(CREATOR_TABLE)
                .select("*")
                .eq("channel_id", channel_id)
                .limit(1)
                .execute()
            )
        )
        return response.data[0] if response.data else None
    except Exception:
        logger.exception("Creator lookup by channel ID failed")
        return None


def find_creator_by_id(creator_id: str) -> Optional[Dict[str, Any]]:
    """Find a stored creator row by its database ID."""
    if not supabase_client or not creator_id:
        return None
    try:
        response = _db_execute_readonly(
            lambda: (
                supabase_client.table(CREATOR_TABLE)
                .select("*")
                .eq("id", creator_id)
                .limit(1)
                .execute()
            )
        )
        return response.data[0] if response.data else None
    except Exception:
        logger.exception("Creator lookup by ID failed")
        return None


def add_creator_by_handle(
    handle: str,
    channel_id: str,
    channel_name: str,
    custom_url: str,
    channel_thumbnail_url: Optional[str] = None,
) -> Optional[str]:
    """
    Add creator to database by YouTube handle with metadata.

    This is called after fetching basic channel info from YouTube API.
    Automatically queues the creator for full stats sync.

    Args:
        handle: YouTube handle (e.g., "@MrBeast")
        channel_id: YouTube channel ID (UCxxxxx)
        channel_name: Creator's display name
        custom_url: Custom URL slug (without @)
        channel_thumbnail_url: Avatar/thumbnail URL

    Returns:
        Creator UUID if successful, None otherwise
    """
    if not isinstance(channel_id, str) or not ChannelIDValidator.is_valid(channel_id):
        logger.warning("Skipping creator addition with invalid channel ID for handle %s", handle)
        return None

    if not supabase_client:
        logger.warning("Supabase client not available for creator addition")
        return None

    try:
        # Check if already exists by channel_id (more reliable than handle)
        response = (
            supabase_client.table(CREATOR_TABLE)
            .select("id")
            .eq("channel_id", channel_id)
            .limit(1)
            .execute()
        )

        if response.data:
            creator_id = response.data[0]["id"]
            logger.info(f"Creator {channel_id} already exists with id={creator_id}")

            # Update handle/custom_url if it's changed
            try:
                supabase_client.table(CREATOR_TABLE).update(
                    {
                        "custom_url": custom_url.lstrip("@").lower(),
                        "channel_name": channel_name,
                        "channel_thumbnail_url": channel_thumbnail_url,
                        "last_updated_at": datetime.now(timezone.utc).isoformat(),
                    }
                ).eq("id", creator_id).execute()
                logger.debug(f"Updated metadata for creator {channel_id}")
            except Exception as e:
                logger.debug(f"Metadata update failed (non-critical): {e}")

            return creator_id

        # Create new creator
        insert_payload = {
            "channel_id": channel_id,
            "channel_name": channel_name,
            "channel_url": f"https://www.youtube.com/channel/{channel_id}",
            "channel_thumbnail_url": channel_thumbnail_url,
            "custom_url": custom_url.lstrip("@").lower(),
            "current_subscribers": 0,
            "current_view_count": 0,
            "current_video_count": 0,
        }

        insert_resp = supabase_client.table(CREATOR_TABLE).insert(insert_payload).execute()

        if not insert_resp.data:
            logger.error(f"Failed to insert creator with handle {handle}")
            return None

        creator_id = insert_resp.data[0]["id"]
        logger.info(f"Added creator {handle} (channel_id={channel_id}, id={creator_id})")

        # Queue for immediate stats sync
        if not queue_creator_sync(creator_id, source="handle_search"):
            logger.warning(f"Failed to queue creator {creator_id} for sync")
        else:
            logger.info(f"Queued creator {creator_id} for stats sync")

        return creator_id

    except Exception as e:
        logger.exception(f"Error adding creator by handle {handle}: {e}")
        return None


# =============================================================================
# 📊 Creator Discovery & Listing (Frontend API)
# =============================================================================


class CreatorsResult(NamedTuple):
    """Result from get_creators with pagination metadata.

    ``degraded`` is True when the empty result is a fallback from a statement
    timeout, client read timeout, or connection-pool exhaustion, not a genuine
    zero-match query. Routes surface this to the UI instead of showing a
    misleading "no creators match" state.
    """

    creators: list[dict]
    total_count: int
    degraded: bool = False


class CreatorListResult(list[dict]):
    """List-compatible result that records a degraded listing timeout."""

    def __init__(self, creators: list[dict], *, degraded: bool = False):
        super().__init__(creators)
        self.degraded = degraded


# Sort keys grouped by which composite index migration covers them.  Used by
# get_creators() to point operators at the correct migration when the query
# times out (57014) — a wrong hint here led to migration 048 being applied
# for a newest_channel timeout that only migration 058 fixes.
_SORT_MIGRATION_HINT: dict[str, str] = {
    "views": "048",
    "subscribers": "048",
    "engagement": "048",
    "recent": "064",
    "newest_channel": "058",
    "oldest_channel": "058",
}

# Explicit column list for get_creators() listing queries.  Replaces the
# previous SELECT *, which shipped ~100 columns per row (including large
# JSONB / TEXT payloads) even though the /creators card + downstream callers
# only read the fields enumerated below.  Cuts payload size and server
# serialisation cost roughly in half, and lets us grep views/routes for new
# field reads that need to be added here explicitly instead of coming
# through silently on a wildcard.
#
# CRITICAL: only add columns that actually exist on the creators table
# (cross-check against worker/creator_worker.py write payloads).  A column
# name that grep finds in view code but that is not a real DB column will
# silently .get(...)-default under SELECT * but will produce a PostgREST
# 42703 "column X does not exist" 500 error under this explicit list.
# Ghost columns removed after production incident: `thumbnail_url`, `bio`.
#
# When adding a caller that reads a NEW column, add the column name here
# AND to tests/test_creators_select_columns.py so the omission is caught.
_CREATORS_LIST_COLUMNS = (
    # Identity / routing
    "id,channel_id,custom_url,"
    # Display
    "channel_name,channel_url,channel_thumbnail_url,banner_image_url,"
    "channel_description,keywords,"
    # Categorisation
    "primary_category,topic_categories,country_code,default_language,"
    # Stats (subs / views / videos + 30-day deltas)
    "current_subscribers,current_view_count,current_video_count,"
    "subscribers_change_30d,views_change_30d,videos_change_30d,growth_window_days,"
    # Engagement / quality
    "engagement_score,quality_grade,monthly_uploads,"
    "avg_views_10,avg_days_between_uploads,"
    # Age / time
    "channel_age_days,published_at,last_updated_at,last_synced_at,"
    # Flags
    "is_made_for_kids,has_long_upload_status,hidden_subscriber_count,official,"
    # Bookkeeping
    "sync_status,availability_status"
)


# Prefix used for every structured metrics line so operators can grep by it,
# e.g. `grep '\[Metrics\] op=get_creators' | awk ...` to feed a dashboard.
_METRICS_PREFIX = "[Metrics]"


def _escape_for_metric_field(value: str, max_len: int = 64) -> str:
    """Truncate + escape a string for safe embedding in a metric log line.

    Metric lines are one line each so aggregators can parse ``key="value"``
    fields without multi-line stitching.  User-supplied strings (``search``,
    ``category_filter``) may contain newlines, quotes, or backslashes that
    would either split the line or invalidate the quote escaping.  Order
    matters: escape backslashes FIRST so subsequent escape sequences aren't
    double-escaped when consumers unescape the value.
    """
    truncated = value[:max_len]
    return (
        truncated.replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\n", "\\n")
        .replace("\r", "\\r")
        .replace("\t", "\\t")
    )


def _log_get_creators_metrics(
    *,
    req_id: str,
    status: str,
    duration_ms: int,
    sort: str,
    limit: int,
    offset: int,
    return_count: bool,
    search: str,
    grade_filter: str,
    language_filter: str,
    activity_filter: str,
    age_filter: str,
    country_filter: str,
    category_filter: str,
    rows: int = 0,
    total_count: int | None = None,
    degraded: bool = False,
) -> None:
    """Emit a single-line grep-able metric for a get_creators() invocation.

    Format::

        [Metrics] op=get_creators req_id=... status=ok|timeout_57014|read_timeout|pool_exhausted
              |timeout_57014_handle_fallback|timeout_57014_handle_empty|error_<type>
                  dur_ms=... sort=... limit=... offset=... return_count=1|0 rows=...
                  [total=N] [degraded=1] [search="q"] [grade=A+] [country=US] ...

    Only non-default filters are included so lines stay short.  The columns
    field is always ``columns=list`` because the query does
    ``.select(_CREATORS_LIST_COLUMNS, ...)`` — a narrowed column list rather than
    a wildcard.  Documented explicitly so future changes (e.g. re-widening back
    to ``*`` for a specific caller) can be correlated with a duration change.
    """
    parts: list[str] = [
        _METRICS_PREFIX,
        "op=get_creators",
        f"req_id={req_id}",
        f"status={status}",
        f"dur_ms={duration_ms}",
        "columns=list",
        f"sort={sort}",
        f"limit={limit}",
        f"offset={offset}",
        f"return_count={1 if return_count else 0}",
        f"rows={rows}",
    ]
    if total_count is not None:
        parts.append(f"total={total_count}")
    if degraded:
        parts.append("degraded=1")
    if search:
        parts.append(f'search="{_escape_for_metric_field(search)}"')
    if grade_filter and grade_filter != "all":
        parts.append(f"grade={grade_filter}")
    if language_filter and language_filter != "all":
        parts.append(f"lang={language_filter}")
    if activity_filter and activity_filter != "all":
        parts.append(f"activity={activity_filter}")
    if age_filter and age_filter != "all":
        parts.append(f"age={age_filter}")
    if country_filter and country_filter != "all":
        parts.append(f"country={country_filter}")
    if category_filter and category_filter != "all":
        parts.append(f'category="{_escape_for_metric_field(category_filter)}"')
    logger.info(" ".join(parts))


def _normalize_creator_handle(handle: str) -> str:
    """Normalize a YouTube handle for exact DB lookup."""
    return (handle or "").strip().lstrip("@").lower()


def _find_creator_by_normalized_handle(
    handle: str,
    *,
    select: str = "*",
) -> Optional[Dict[str, Any]]:
    """
    Find a creator by exact normalized handle.

    Primary path uses the Supabase RPC backed by the normalized expression
    index. The fallback handles older local/test DBs that do not have the RPC
    yet and also covers both historical storage shapes: ``mrbeast`` and
    ``@mrbeast``.
    """
    if not supabase_client:
        return None

    normalized_handle = _normalize_creator_handle(handle)
    if not normalized_handle:
        return None

    if hasattr(supabase_client, "rpc"):
        try:
            resp = _db_execute_readonly(
                lambda: supabase_client.rpc(
                    "find_creator_by_normalized_handle",
                    {"p_handle": normalized_handle},
                ).execute()
            )
            if resp.data:
                return resp.data[0]
            return None
        except Exception:
            logger.warning(
                "find_creator_by_normalized_handle RPC failed; falling back to custom_url lookup",
                exc_info=True,
            )

    for candidate in (normalized_handle, f"@{normalized_handle}"):
        try:
            resp = _db_execute_readonly(
                lambda c=candidate: (
                    supabase_client.table(CREATOR_TABLE)
                    .select(select)
                    .ilike("custom_url", c)
                    .limit(1)
                    .execute()
                )
            )
            if resp.data:
                return resp.data[0]
        except Exception:
            logger.exception("Fallback handle lookup failed for %s", candidate)
            continue

    return None


def _is_missing_growth_window_error(exc: Exception) -> bool:
    text = str(exc).lower()
    return "growth_window_days" in text and (
        str(getattr(exc, "code", "")) in ("42703", "PGRST204")
        or "42703" in text
        or "pgrst204" in text
        or "does not exist" in text
        or ("could not find" in text and "schema cache" in text)
    )


def _without_growth_window(columns: str) -> str:
    return ",".join(
        column for column in columns.split(",") if column.strip() != "growth_window_days"
    )


def _is_statement_timeout_error(exc: Exception) -> bool:
    """Return True when Postgres canceled a query with statement timeout."""
    text = str(exc).lower()
    return "57014" in text or "statement timeout" in text


def _is_connection_pool_timeout(exc: Exception) -> bool:
    """Return True for PostgREST PGRST003 connection-pool exhaustion errors.

    Occurs when all PgBouncer / PostgREST connections are in use and the
    request waits longer than the pool timeout.  Transient under load;
    the same graceful-empty degradation applied to 57014 timeouts applies.
    """
    text = str(exc).lower()
    return "pgrst003" in text or "timed out acquiring connection from connection pool" in text


def _is_handle_like_search(search: str) -> bool:
    """Return True for single-token searches that look like YouTube handles."""
    return bool(_HANDLE_RE.match(f"@{_normalize_creator_handle(search)}"))


def _get_category_count_from_mv(normalized_category: str) -> int | None:
    """
    Sub-millisecond count lookup from mv_category_counts for a single topic category.

    Used by get_creators() to avoid the slow COUNT(*) that PostgREST runs
    alongside the paged SELECT when count="exact" is set.  Popular topic
    categories (e.g. "Action game", 81k rows) spread across 57k heap pages
    can take ~10s for a COUNT — far exceeding the statement timeout.

    The materialized view is pre-computed by the worker and refreshed each
    sync cycle (refresh_mv_category_counts RPC).  It stores ONLY topic-category
    values (from the topic_categories column), so:
      - Topic categories ("Action game", "Jazz"):  accurate, fast
      - Primary categories ("Howto & Style"):       not in MV → returns None
                                                     → caller falls back to live COUNT
                                                     (primary_category counts are fast)

    Args:
        normalized_category: Already-normalized category name
            (e.g. "Action game", not "Action_game").

    Returns:
        Integer count, or None if the category is not in the MV.
    """
    if not supabase_client or not normalized_category:
        return None
    try:
        resp = _db_execute(
            lambda: (
                supabase_client.table("mv_category_counts")
                .select("creator_count")
                .eq("category", normalized_category)
                .maybe_single()
                .execute()
            )
        )
        if resp and resp.data:
            return int(resp.data.get("creator_count", 0))
        return None
    except Exception:
        logger.debug(
            "_get_category_count_from_mv: MV lookup failed for %r, falling back to live COUNT",
            normalized_category,
            exc_info=True,
        )
        return None


def _get_ranked_creator_search(
    *,
    search: str,
    sort: str,
    limit: int,
    offset: int,
    return_count: bool,
) -> tuple[bool, list[dict] | CreatorsResult]:
    """
    Use the ranked search RPC for unfiltered text search when available.

    Returns ``(True, result)`` when the RPC succeeded, returned no matches, or
    timed out. Timeouts return a degraded result and do not trigger the slower
    legacy search. Other RPC errors return ``False`` so callers can fall back.

    Perf note: the ``search_creators_ranked`` RPC currently returns ``c.*`` as a
    JSONB payload (see db/migrations/038_ranked_creator_search_rpc.sql), so this
    path bypasses the explicit ``_CREATORS_LIST_COLUMNS`` projection applied on
    the direct-query path.  Follow-up SQL migration should narrow the RPC's
    SELECT to the same columns for consistent /creators payload size.
    """
    if not supabase_client or not hasattr(supabase_client, "rpc"):
        return False, CreatorsResult([], 0) if return_count else []

    try:
        resp = _db_execute(
            lambda: supabase_client.rpc(
                "search_creators_ranked",
                {
                    "p_search": search,
                    "p_sort": sort,
                    "p_limit": limit,
                    "p_offset": offset,
                },
            ).execute()
        )
    except Exception as exc:
        if (
            _is_statement_timeout_error(exc)
            or _is_connection_pool_timeout(exc)
            or _is_read_timeout_error(exc)
            or _is_transient_upstream_gateway_error(exc)
        ):
            logger.warning(
                "search_creators_ranked timed out for %r; skipping the slower legacy search fallback",
                search,
                exc_info=True,
            )
            if return_count:
                return True, CreatorsResult([], 0, degraded=True)
            return True, CreatorListResult([], degraded=True)
        logger.warning("search_creators_ranked RPC failed; falling back", exc_info=True)
        return False, CreatorsResult([], 0) if return_count else []

    rows = resp.data or []
    creators: list[dict] = []
    total_count = 0
    for idx, row in enumerate(rows, 1):
        creator = row.get("creator") or {}
        if not isinstance(creator, dict):
            continue
        creator["_rank"] = offset + idx
        creators.append(creator)
        if not total_count:
            total_count = int(row.get("total_count") or 0)

    if return_count:
        return True, CreatorsResult(creators, total_count)
    return True, creators


def get_creator_search_suggestions(search: str, limit: int = 8) -> list[dict[str, Any]]:
    """Return a small, ranked set of name/handle matches for search typeahead.

    This deliberately uses a separate RPC from ``get_creators``: suggestions
    need neither the broad profile-text search nor its full-match count.
    """
    query = str(search or "").strip()
    if not query or len(query) > 100 or not supabase_client or not hasattr(supabase_client, "rpc"):
        return []

    try:
        bounded_limit = max(0, min(int(limit), 8))
    except (TypeError, ValueError):
        return []
    if bounded_limit == 0:
        return []

    try:
        response = _db_execute_readonly_without_read_timeout(
            lambda: supabase_client.rpc(
                "suggest_creators",
                {"p_search": query, "p_limit": bounded_limit},
            ).execute()
        )
    except Exception:
        logger.warning("suggest_creators RPC failed", exc_info=True)
        return []

    suggestions: list[dict[str, Any]] = []
    for row in response.data or []:
        creator = row.get("creator") if isinstance(row, dict) else None
        if not isinstance(creator, dict):
            continue
        suggestion = dict(creator)
        suggestion["match_type"] = row.get("match_type")
        suggestions.append(suggestion)
        if len(suggestions) >= bounded_limit:
            break
    return suggestions


def get_creators(
    search: str = "",
    sort: str = "subscribers",
    grade_filter: str = "all",
    language_filter: str = "all",
    activity_filter: str = "all",
    age_filter: str = "all",
    country_filter: str = "all",
    category_filter: str = "all",
    limit: int = 50,
    offset: int = 0,
    return_count: bool = False,
    cursor_value: any = None,  # New: for keyset/cursor pagination
    count_strategy: str = "estimated",
    *,
    made_for_kids_only: bool = False,
    _include_growth_window: bool = True,
    language_filter_values: list[str] | None = None,
) -> list[dict] | CreatorsResult:
    """
    Fetch creators for frontend display with comprehensive filtering and sorting.

    ALL heavy lifting (filtering, sorting) done by database for performance.
    This is the ONLY function frontend routes should use for creator listing.

    Args:
        search: Search across channel name, @handle, description, category, topic
            categories, keywords, and country code (case-insensitive substring match)
        sort: Sort criteria
            - subscribers: Most subscribers (default)
            - views: Most total views
            - videos: Most video count
            - engagement: Best engagement score
            - quality: Best quality grade
            - recent: Recently updated
            - consistency: Most consistent uploads (monthly_uploads DESC)
            - newest_channel: Newest channels (published_at DESC)
            - oldest_channel: Oldest/veteran channels (published_at ASC)
        grade_filter: Filter by quality grade (all, A+, A, B+, B, C)
        language_filter: Filter by content language (all, en, ja, es, ko, zh, etc)
        language_filter_values: Exact default_language values for one language family.
            When provided, this overrides language_filter with an IN filter.
        activity_filter: Filter by upload frequency
            - all: All creators
            - active: Very active (>5 videos/month)
            - dormant: Dormant (<1 video/month)
        age_filter: Filter by channel age
            - all: All creators
            - new: New channels (<1 year old)
            - established: Established (1-10 years old)
            - veteran: Veteran channels (10+ years old)
        country_filter: Filter by country code (all, us, jp, kr, gb, etc).
            Value is normalized (trimmed and lowercased) before applying the filter.
        limit: Maximum number of results (default 50)
        offset: Number of results to skip (for pagination)
        return_count: If True, returns CreatorsResult with total_count
        count_strategy: PostgREST count mode when return_count is True.
            Defaults to "estimated": PostgREST returns the planner's row
            estimate for expensive plans and an exact count for cheap plans,
            avoiding the ~12 s COUNT(*) round trip on broad filtered browses
            over the 800k-row table.  The /creators route no longer relies on
            an authoritative total for pagination — it redirects to page 1
            when a requested page returns zero rows, which is correct under
            both exact and estimated counts.  Callers that need an exact
            count (e.g. admin tooling, deep pagination beyond the tail)
            should pass count_strategy="exact".  "planned" is accepted for
            completeness.  Ignored when the MV shortcut fires.

    Returns:
        List of creator dicts with _rank position added (1-based index)
        OR CreatorsResult(creators, total_count) if return_count=True

    Examples:
        # Get top 50 Japanese creators by consistency
        creators = get_creators(language_filter="ja", sort="consistency", limit=50)

        # Get active English creators
        creators = get_creators(language_filter="en", activity_filter="active")

        # Find new creators with good engagement
        creators = get_creators(age_filter="new", sort="engagement")
    """
    if not supabase_client:
        logger.warning("Supabase client not available")
        return CreatorsResult([], 0) if return_count else []

    try:
        # Build sort mapping (DB does the sorting based on this)
        sort_map = {
            "subscribers": ("current_subscribers", True),
            "views": ("current_view_count", True),
            "videos": ("current_video_count", True),
            "engagement": ("engagement_score", True),
            # quality_grade_rank: 1=A+, 2=A, 3=B+, 4=B, 5=C, 99=ungraded
            # ASC (desc=False) gives A+ first — correct quality-tier order.
            # Requires migration 052 to be applied before this code is deployed;
            # the column is GENERATED ALWAYS AS STORED so PostgREST can order by it.
            "quality": ("quality_grade_rank", False),
            "recent": ("last_updated_at", True),
            "consistency": ("monthly_uploads", True),
            "newest_channel": ("published_at", True),
            "oldest_channel": ("published_at", False),
        }
        sort_field, descending = sort_map.get(sort, ("current_subscribers", True))

        no_extra_filters = (
            grade_filter == "all"
            and language_filter == "all"
            and not language_filter_values
            and activity_filter == "all"
            and age_filter == "all"
            and country_filter == "all"
            and category_filter == "all"
            and not made_for_kids_only
        )
        if search and no_extra_filters:
            used_ranked_rpc, ranked_result = _get_ranked_creator_search(
                search=search,
                sort=sort,
                limit=limit,
                offset=offset,
                return_count=return_count,
            )
            if used_ranked_rpc:
                return ranked_result

        # Fast count path: when category is the *only* active filter (no search,
        # no grade/language/country/etc.), skip count="exact" and use the
        # mv_category_counts materialized view for an O(1) lookup instead.
        #
        # Why: PostgREST bundles COUNT(*) with the paged SELECT in one request.
        # Popular topic categories (e.g. "Action game", 81k rows across 57k heap
        # pages) take ~9.9s to count — exceeding the statement timeout and causing
        # the exception handler to return CreatorsResult([], 0), showing the user
        # zero results for a valid category.  The paged SELECT with LIMIT 50 takes
        # only 143ms via idx_creators_listing_browseable early-stop.
        #
        # Known approximation: the MV stores per-slug counts, so the ilike pattern
        # "%action%game%" (which matches both "Action game" and "Action-adventure
        # game") only returns the exact-slug count for "Action game" (69,901 vs
        # 81,702 live).  Pagination shows ~17% fewer pages than actually exist.
        # This is intentional: a slightly-wrong page count is far better UX than
        # reliable empty results on a 9.9s timeout.
        # Falls back to live COUNT for primary_category values absent from the MV
        # (e.g. "Howto & Style") — those are fast via the equality index anyway.
        _use_mv_count = False
        _mv_count: int | None = None
        if (
            return_count
            and category_filter
            and category_filter != "all"
            and not search
            and grade_filter == "all"
            and language_filter == "all"
            and not language_filter_values
            and activity_filter == "all"
            and age_filter == "all"
            and country_filter == "all"
            and not made_for_kids_only
        ):
            normalized_for_mv = normalize_category_name(category_filter)
            _mv_count = _get_category_count_from_mv(normalized_for_mv)
            if _mv_count is not None:
                _use_mv_count = True

        # Start query - must call .select() to get a builder with filter methods.
        # Uses the explicit _CREATORS_LIST_COLUMNS list (not "*") to reduce
        # payload size, serialisation time, and network egress on every page load.
        #
        # Count strategy defaults to "estimated" now that routes/creators.py
        # redirects on empty result pages (data-driven) instead of on
        # count-arithmetic — so an approximate total is safe.  Unknown values
        # fall back to the same default so a typo cannot silently regress
        # production to a different behaviour.
        _resolved_count_strategy = (
            count_strategy if count_strategy in ("exact", "planned", "estimated") else "estimated"
        )
        query = supabase_client.table(CREATOR_TABLE).select(
            (
                _CREATORS_LIST_COLUMNS
                if _include_growth_window
                else _without_growth_window(_CREATORS_LIST_COLUMNS)
            ),
            count=_resolved_count_strategy if (return_count and not _use_mv_count) else None,
        )

        # Filter out incomplete creators (ensure data quality)
        # Using .not_.is_() for NULL check - only works after .select() is called
        query = query.not_.is_("channel_name", "null")
        query = query.gt("current_subscribers", 0)
        # Include synced_partial creators alongside fully-synced ones so that
        # creators with basic data (channel_name, subscribers, views) appear on
        # browse and ranking pages.  synced_partial rows have all listing fields
        # populated but may be missing engagement_score / quality_grade / recent
        # performance columns — card components already degrade gracefully on None.
        #
        # Performance: migration 045 adds synced_partial partial indexes that
        # mirror the synced ones (008, 028, 043). PostgreSQL satisfies the IN()
        # condition via BitmapOr(idx_synced, idx_synced_partial) rather than a
        # full table scan.
        query = query.in_("sync_status", list(BROWSEABLE_SYNC_STATUSES))

        if made_for_kids_only:
            query = query.eq("is_made_for_kids", True)

        # Apply search filter
        if search:
            # ✅ SECURITY: Escape wildcards in search input
            escaped_search = (
                search.replace("\\", "\\\\")  # Escape backslash first
                .replace("%", "\\%")  # Escape percent (any chars)
                .replace("_", "\\_")  # Escape underscore (single char)
            )
            search_pattern = f"%{escaped_search}%"

            # Multi-column ILIKE search — only columns with pg_trgm GIN indexes are safe;
            # unindexed ILIKE on long text causes full seq scans and 57014 stmt timeouts.
            # To add a column: create a GIN index with gin_trgm_ops first (see migration 028).
            #
            # Excluded columns:
            #   country_code         — stores "JP" not "japan"; use country_filter param instead
            #   channel_description  — high noise, low signal: bio mentions of a creator's name
            #                          (e.g. shoutouts) drowned out exact name matches. Removed
            #                          to improve precision; legit name matches are well covered
            #                          by the five columns below.
            #
            # topic_categories: previously excluded because only a jsonb_path_ops GIN index
            # existed (migration 028 comment was outdated).  Migration 049 added a gin_trgm_ops
            # index (idx_creators_topic_categories_trgm) that supports fast ILIKE.
            # Including it lets keyword searches match niche topic slugs — e.g. "jazz" finds
            # creators whose topic_categories contains "Jazz" even if their channel name and
            # primary_category don't mention it.  Measured gain: ~2 800 additional reachable
            # creators vs the 4-column set (verified 2026-08-07).
            _search_cols = [
                "channel_name",  # short text
                "custom_url",  # short text
                "primary_category",  # idx_creators_primary_category_trgm (migration 028)
                "keywords",  # medium text
                "topic_categories",  # idx_creators_topic_categories_trgm (migration 049)
            ]
            or_filter = ",".join(f"{col}.ilike.{search_pattern}" for col in _search_cols)
            query = query.or_(or_filter)

        # Apply grade filter
        valid_grades = ["A+", "A", "B+", "B", "C"]
        if grade_filter and grade_filter in valid_grades:
            query = query.eq("quality_grade", grade_filter)

        # Apply language filter
        if language_filter_values:
            query = query.in_("default_language", list(dict.fromkeys(language_filter_values)))
        elif language_filter and language_filter != "all":
            query = query.eq("default_language", language_filter)

        # Apply activity filter
        if activity_filter and activity_filter != "all":
            if activity_filter == "active":
                query = query.gt("monthly_uploads", 5)  # > 5 videos/month
            elif activity_filter == "dormant":
                query = query.lt("monthly_uploads", 1)  # < 1 video/month

        # Apply age filter (NEW)
        if age_filter and age_filter != "all":
            if age_filter == "new":
                query = query.lt("channel_age_days", 365)  # < 1 year
            elif age_filter == "established":
                query = query.gte("channel_age_days", 365)  # >= 1 year
                query = query.lt("channel_age_days", 3650)  # < 10 years
            elif age_filter == "veteran":
                query = query.gte("channel_age_days", 3650)  # >= 10 years

        # Apply country filter. DB stores ISO 3166-1 alpha-2 codes in uppercase ("US",
        # "BM", "JP"). Normalize the input to uppercase so we can use .eq() and let
        # idx_creators_country_synced (B-tree, migration 008) serve the query as an
        # index scan. Using .ilike() here defeats the B-tree index and forces a full
        # sequential scan, which causes statement timeouts on large tables (pg error
        # 57014). .eq() is safe because there is only one valid casing for country codes.
        if country_filter and country_filter != "all":
            normalized_country = country_filter.strip().upper()
            if normalized_country:
                query = query.eq("country_code", normalized_country)

        # Apply category filter using the primary_category column.
        # primary_category is a clean, normalized, single-value text field
        # (populated by the worker from topic_categories).  Filtering on it
        # instead of the raw topic_categories JSON text column allows
        # idx_creators_primary_category_trgm (pg_trgm GIN partial index,
        # migration 028) to service the query as an index scan instead of a
        # multi-MB sequential scan — eliminating the statement timeout.
        if category_filter and category_filter != "all":
            # Normalize filter term to match cleaned category names:
            # - Strip leading/trailing whitespace
            # - Replace underscores with spaces
            # - Collapse internal whitespace to single spaces
            normalized_category = normalize_category_name(category_filter)
            # Guard against empty/whitespace-only category_filter to avoid ilike_pattern
            # becoming "%%" and unintentionally matching all categories.
            if normalized_category:
                # Preserve multi-word matching semantics: build a positional wildcard
                # pattern so each word must appear in order but separators between
                # them don't have to match exactly.
                # e.g. "Howto & Style" → "%Howto%&%Style%" still matches the clean
                # primary_category value "Howto & Style".
                # Single-word terms fall through to a plain %term%.
                # The pg_trgm GIN index (migration 028) services primary_category.
                #
                # Search across BOTH columns so broad YouTube channel categories
                # ("Gaming", "Howto & Style" → primary_category) and specific
                # Wikipedia topic slugs ("Action_game", "Role-playing_video_game"
                # → topic_categories) are covered.  The words-based wildcard pattern
                # matches underscored slugs too: "%Action%game%" hits "Action_game"
                # because % matches the underscore separator.
                # topic_categories is covered by the GIN trgm index from migration 049.
                words = normalized_category.split()
                ilike_pattern = (
                    "%" + "%".join(words) + "%" if len(words) > 1 else f"%{normalized_category}%"
                )
                query = query.or_(
                    f"primary_category.ilike.{ilike_pattern},topic_categories.ilike.{ilike_pattern}"
                )

        # Keyset/cursor pagination optimization
        if cursor_value is not None:
            if isinstance(cursor_value, tuple) and len(cursor_value) == 2:
                cursor_sort_value, cursor_id = cursor_value
                if sort_field != "current_subscribers" or not descending:
                    raise ValueError("Compound creator cursors currently support subscriber sort")
                query = query.or_(
                    f"{sort_field}.lt.{int(cursor_sort_value)},"
                    f"and({sort_field}.eq.{int(cursor_sort_value)},id.gt.{cursor_id})"
                )
            elif descending:
                query = query.lt(sort_field, cursor_value)
            else:
                query = query.gt(sort_field, cursor_value)
        if sort == "recent":
            query = query.order(sort_field, desc=descending, nullsfirst=False)
        else:
            query = query.order(sort_field, desc=descending)
        if (
            sort_field == "current_subscribers"
            and (no_extra_filters or made_for_kids_only)
            and not search
        ):
            query = query.order("id", desc=False)
        query = query.limit(limit)
        # If cursor_value is not provided, fallback to offset for first page or legacy clients
        if cursor_value is None and offset:
            query = query.offset(offset)

        # Per-invocation ID so the metrics line, the warning/error log, and any
        # correlated upstream request log can be joined by grep in the aggregate.
        req_id = uuid.uuid4().hex[:8]
        # Query wall-clock (includes retry backoffs from the listing-safe policy).
        _query_t0 = time.perf_counter()

        # Execute query (count already included in select if needed)
        try:
            # Retry transient idempotent failures, but not client read timeouts
            # that may leave an expensive database scan running.
            response = _db_execute_readonly_without_read_timeout(lambda: query.execute())
        except Exception as e:
            if _include_growth_window and _is_missing_growth_window_error(e):
                logger.warning("Creator growth window unavailable; retrying without optional field")
                return get_creators(
                    search=search,
                    sort=sort,
                    grade_filter=grade_filter,
                    language_filter=language_filter,
                    language_filter_values=language_filter_values,
                    activity_filter=activity_filter,
                    age_filter=age_filter,
                    country_filter=country_filter,
                    category_filter=category_filter,
                    made_for_kids_only=made_for_kids_only,
                    limit=limit,
                    offset=offset,
                    return_count=return_count,
                    cursor_value=cursor_value,
                    count_strategy=count_strategy,
                    _include_growth_window=False,
                )
            _query_dur_ms = int((time.perf_counter() - _query_t0) * 1000)
            if search and no_extra_filters and offset == 0 and _is_statement_timeout_error(e):
                # Guard the fallback lookup: if it raises during timeout
                # recovery, we must NOT lose the original-timeout metric.  Log
                # the fallback failure and treat it as "no exact match" so we
                # fall through to the standard timeout metric below.
                try:
                    exact_creator = _find_creator_by_normalized_handle(search)
                except Exception as fb_exc:
                    logger.warning(
                        "req_id=%s handle fallback lookup raised during timeout recovery: %s",
                        req_id,
                        fb_exc,
                    )
                    exact_creator = None
                if exact_creator:
                    exact_creator["_rank"] = 1
                    logger.warning(
                        "req_id=%s Creator broad search timed out for %r; returned exact handle fallback",
                        req_id,
                        search,
                    )
                    _log_get_creators_metrics(
                        req_id=req_id,
                        status="timeout_57014_handle_fallback",
                        duration_ms=_query_dur_ms,
                        sort=sort,
                        limit=limit,
                        offset=offset,
                        return_count=return_count,
                        search=search,
                        grade_filter=grade_filter,
                        language_filter=language_filter,
                        activity_filter=activity_filter,
                        age_filter=age_filter,
                        country_filter=country_filter,
                        category_filter=category_filter,
                        rows=1,
                        total_count=1 if return_count else None,
                    )
                    if return_count:
                        return CreatorsResult([exact_creator], 1)
                    return [exact_creator]
                if _is_handle_like_search(search):
                    logger.warning(
                        "req_id=%s Creator broad search timed out for handle-like query %r; "
                        "returning empty exact-search result",
                        req_id,
                        search,
                    )
                    _log_get_creators_metrics(
                        req_id=req_id,
                        status="timeout_57014_handle_empty",
                        duration_ms=_query_dur_ms,
                        sort=sort,
                        limit=limit,
                        offset=offset,
                        return_count=return_count,
                        search=search,
                        grade_filter=grade_filter,
                        language_filter=language_filter,
                        activity_filter=activity_filter,
                        age_filter=age_filter,
                        country_filter=country_filter,
                        category_filter=category_filter,
                    )
                    if return_count:
                        return CreatorsResult([], 0)
                    return []

            # Statement/pool timeouts: always degrade gracefully rather than 500.
            # The original guard (not no_extra_filters) was intended to propagate
            # "genuine outages" on unfiltered browse, but the real signal for a
            # genuine outage is monitoring, not user-visible 500s.  Unfiltered
            # newest_channel / oldest_channel sorts have no covering partial index
            # on published_at and timeout consistently on large tables (57014,
            # observed Aug 2026) — returning empty is far better UX than a 500.
            is_read_timeout = _is_read_timeout_error(e)
            if _is_statement_timeout_error(e) or _is_connection_pool_timeout(e) or is_read_timeout:
                if _is_connection_pool_timeout(e):
                    logger.warning(
                        "req_id=%s get_creators — connection pool exhausted (PGRST003), returning empty. "
                        "Sort: %s, Limit: %s, Offset: %s, Search: %r, "
                        "Filters: [grade=%s, lang=%s, activity=%s, age=%s, "
                        "country=%s, category=%s]. Reduce concurrent load or increase pool size.",
                        req_id,
                        sort,
                        limit,
                        offset,
                        search[:256] if isinstance(search, str) else search,
                        grade_filter,
                        language_filter,
                        activity_filter,
                        age_filter,
                        country_filter,
                        category_filter,
                    )
                elif is_read_timeout:
                    logger.warning(
                        "req_id=%s get_creators client read timed out — returning degraded result. "
                        "Sort: %s, Limit: %s, Offset: %s, Search: %r, "
                        "Filters: [grade=%s, lang=%s, activity=%s, age=%s, "
                        "country=%s, category=%s].",
                        req_id,
                        sort,
                        limit,
                        offset,
                        search[:256] if isinstance(search, str) else search,
                        grade_filter,
                        language_filter,
                        activity_filter,
                        age_filter,
                        country_filter,
                        category_filter,
                    )
                else:
                    # Migrations 048 and 058 both create grade-LEADING composite
                    # indexes: (quality_grade, <sort_col> DESC).  They only help
                    # queries that also filter by a specific grade equality.  When
                    # grade_filter is 'all' the composite can't be seeked, so the
                    # hint would be actively misleading. Migration 064's Recent
                    # index covers the full browseable status set and needs no grade.
                    migration_hint = (
                        _SORT_MIGRATION_HINT.get(sort)
                        if sort == "recent" or grade_filter in ("A+", "A", "B+", "B", "C")
                        else None
                    )
                    if migration_hint:
                        hint_suffix = f" Apply migration {migration_hint} to fix."
                    else:
                        hint_suffix = (
                            " Residual filters are likely too restrictive; "
                            "loosen country/category or narrow the grade."
                        )
                    logger.warning(
                        "req_id=%s get_creators timed out (57014) — returning empty. "
                        "Sort: %s, Limit: %s, Offset: %s, Search: %r, "
                        "Filters: [grade=%s, lang=%s, activity=%s, age=%s, "
                        "country=%s, category=%s].%s",
                        req_id,
                        sort,
                        limit,
                        offset,
                        search[:256] if isinstance(search, str) else search,
                        grade_filter,
                        language_filter,
                        activity_filter,
                        age_filter,
                        country_filter,
                        category_filter,
                        hint_suffix,
                    )
                # Preserve the documented return contract: callers who pass
                # return_count=True expect CreatorsResult and read .degraded to
                # render an honest timeout message; callers without return_count
                # expect list[dict] and iterate it (e.g. _get_similar_creators,
                # services/outreach_lists).  Returning CreatorsResult to the
                # latter shape would iterate as (creators, total_count, degraded)
                # and crash the first .get() call.
                _log_get_creators_metrics(
                    req_id=req_id,
                    status=(
                        "read_timeout"
                        if is_read_timeout
                        else "pool_exhausted" if _is_connection_pool_timeout(e) else "timeout_57014"
                    ),
                    duration_ms=_query_dur_ms,
                    sort=sort,
                    limit=limit,
                    offset=offset,
                    return_count=return_count,
                    search=search,
                    grade_filter=grade_filter,
                    language_filter=language_filter,
                    activity_filter=activity_filter,
                    age_filter=age_filter,
                    country_filter=country_filter,
                    category_filter=category_filter,
                    degraded=True,
                )
                if return_count:
                    return CreatorsResult([], 0, degraded=True)
                return CreatorListResult([], degraded=True)

            logger.error(
                f"req_id={req_id} Query execution failed: {type(e).__name__}: {str(e)}\n"
                f"Sort: {sort}, Search: {search!r}, Filters: "
                f"[grade={grade_filter}, lang={language_filter}, activity={activity_filter}, "
                f"age={age_filter}, country={country_filter}, category={category_filter}]",
                exc_info=True,
            )
            _log_get_creators_metrics(
                req_id=req_id,
                status=f"error_{type(e).__name__}",
                duration_ms=_query_dur_ms,
                sort=sort,
                limit=limit,
                offset=offset,
                return_count=return_count,
                search=search,
                grade_filter=grade_filter,
                language_filter=language_filter,
                activity_filter=activity_filter,
                age_filter=age_filter,
                country_filter=country_filter,
                category_filter=category_filter,
            )
            raise
        _query_dur_ms = int((time.perf_counter() - _query_t0) * 1000)
        creators = response.data if response.data else []
        total_count = (
            _mv_count
            if _use_mv_count
            else (getattr(response, "count", 0) or 0) if return_count else 0
        )

        # Add ranking position (1-based index, adjusted for offset)
        for idx, creator in enumerate(creators, 1):
            creator["_rank"] = offset + idx

        _log_get_creators_metrics(
            req_id=req_id,
            status="ok",
            duration_ms=_query_dur_ms,
            sort=sort,
            limit=limit,
            offset=offset,
            return_count=return_count,
            search=search,
            grade_filter=grade_filter,
            language_filter=language_filter,
            activity_filter=activity_filter,
            age_filter=age_filter,
            country_filter=country_filter,
            category_filter=category_filter,
            rows=len(creators),
            total_count=total_count if return_count else None,
        )

        if return_count:
            return CreatorsResult(creators, total_count)
        return creators

    except Exception as e:
        logger.exception(f"Error fetching creators: {e}")
        return CreatorsResult([], 0) if return_count else []


def calculate_creator_stats(creators: list[dict]) -> dict:
    """
    Calculate aggregate statistics from a page of creators for the hero section.

    Computes per-page distributions (grade_counts, top_countries, top_languages,
    top_categories) from the current page's rows.  Global scalar totals
    (total_creators, avg_engagement, growing_creators, premium_creators,
    total_countries, total_languages) are always overridden by the caller with
    results from get_creator_hero_stats() — a zero-row-transfer DB RPC — so
    those values here are page-level approximations only.

    Args:
        creators: List of creator dicts for the current page.

    Returns:
        Dict with marketing-relevant metrics.
    """
    if not creators:
        return {
            "total_creators": 0,
            "avg_engagement": 0,
            "growing_creators": 0,
            "premium_creators": 0,
            "total_subscribers": 0,
            "total_videos": 0,
        }

    try:
        stats_source = creators
        total_creators = len(creators)

        # Calculate average engagement (walrus operator := stores value and uses it in condition)
        # This avoids calling safe_get_value twice per creator (once for check, once for list)
        engagement_scores = [
            score for c in stats_source if (score := safe_get_value(c, "engagement_score", 0)) > 0
        ]
        avg_engagement = sum(engagement_scores) / len(engagement_scores) if engagement_scores else 0
        has_engagement_data = len(engagement_scores) > 0

        # Count growing creators (use walrus operator to avoid duplicate calls)
        growing_creators = sum(
            1
            for c in stats_source
            if (change := safe_get_value(c, "subscribers_change_30d", 0)) > 0
        )

        # Count premium creators (use walrus operator)
        premium_creators = sum(
            1
            for c in stats_source
            if (grade := safe_get_value(c, "quality_grade", "C")) in ["A+", "A"]
        )

        # Sum for secondary metrics (use walrus operator)
        total_subscribers = sum(
            subs for c in stats_source if (subs := safe_get_value(c, "current_subscribers", 0))
        )
        total_videos = sum(
            vids for c in stats_source if (vids := safe_get_value(c, "current_video_count", 0))
        )

        # ═══════════════════════════════════════════════════════════════
        # NEW AGENCY-FOCUSED METRICS - SINGLE PASS COLLECTION
        # ═══════════════════════════════════════════════════════════════
        # Consolidate all metric collection into one pass for performance
        countries = set()
        languages = set()
        categories = set()
        grade_counts = {}
        country_counts = {}
        language_counts = {}
        category_counts = {}
        verified_count = 0
        active_count = 0

        for c in stats_source:
            # Geographic diversity
            if country := safe_get_value(c, "country_code", None):
                countries.add(country)
                country_counts[country] = country_counts.get(country, 0) + 1

            # Linguistic diversity
            if lang := safe_get_value(c, "default_language", None):
                languages.add(lang)
                language_counts[lang] = language_counts.get(lang, 0) + 1

            # Content categories (can be list or comma-separated string)
            if cats := safe_get_value(c, "topic_categories", None):
                if isinstance(cats, list):
                    for cat in cats:
                        categories.add(cat)
                        category_counts[cat] = category_counts.get(cat, 0) + 1
                elif isinstance(cats, str):
                    for cat in (cat.strip() for cat in cats.split(",") if cat.strip()):
                        categories.add(cat)
                        category_counts[cat] = category_counts.get(cat, 0) + 1

            # Grade distribution
            grade = safe_get_value(c, "quality_grade", "C")
            grade_counts[grade] = grade_counts.get(grade, 0) + 1

            # Verification and activity
            if safe_get_value(c, "official", False):
                verified_count += 1
            if safe_get_value(c, "monthly_uploads", 0) > 5:
                active_count += 1

        # Calculate percentages and top lists
        total_countries = len(countries)
        total_languages = len(languages)
        total_categories = len(categories)
        verified_percentage = (verified_count / len(stats_source)) * 100 if stats_source else 0
        active_percentage = (active_count / len(stats_source)) * 100 if stats_source else 0
        top_countries = sorted(country_counts.items(), key=lambda x: x[1], reverse=True)[:8]
        top_languages = sorted(language_counts.items(), key=lambda x: x[1], reverse=True)[:5]
        top_categories = sorted(category_counts.items(), key=lambda x: x[1], reverse=True)[:10]

        return {
            # Original metrics (keep for backward compatibility)
            "total_creators": int(total_creators),
            "avg_engagement": round(avg_engagement, 2),
            "has_engagement_data": has_engagement_data,
            "growing_creators": int(growing_creators),
            "premium_creators": int(premium_creators),
            "total_subscribers": int(total_subscribers),
            "total_videos": int(total_videos),
            # New agency-focused metrics
            "total_countries": int(total_countries),
            "total_languages": int(total_languages),
            "total_categories": int(total_categories),
            "grade_counts": grade_counts,
            "verified_percentage": round(verified_percentage, 1),
            "active_percentage": round(active_percentage, 1),
            "top_countries": top_countries,
            "top_languages": top_languages,
            "top_categories": top_categories,
        }

    except Exception as e:
        logger.exception(f"Error calculating creator stats: {e}")
        return {
            "total_creators": 0,
            "avg_engagement": 0,
            "has_engagement_data": False,
            "growing_creators": 0,
            "premium_creators": 0,
            "total_subscribers": 0,
            "total_videos": 0,
        }


# ============================================================================
# 🔐 Admin Access
# ============================================================================


def is_admin(user_id: str | None) -> bool:
    """Return True if user_id exists in the admin_users table."""
    if not user_id or not supabase_client:
        return False
    try:
        resp = (
            supabase_client.table("admin_users")
            .select("id")
            .eq("user_id", user_id)
            .limit(1)
            .execute()
        )
        return bool(resp.data)
    except Exception as e:
        logger.exception("[Admin] Error checking admin status for %s: %s", user_id, e)
        return False


# Process-level cache for hero stats.  The materialized view is refreshed by
# background workers every few minutes; 5 min TTL balances freshness vs. RPC
# load.  On a statement-timeout the *stale* entry is returned so the hero
# section shows real numbers instead of zeroes.
_HERO_STATS_TTL_SECONDS = 300
_hero_stats_cache: tuple[float, dict] | None = None
# Single-flight lock: when the cache is cold/expired and several concurrent
# requests land on the same warm instance at once (common under Fluid
# compute), only the first should actually call the RPC; the rest wait for
# it and reuse its result instead of each firing an identical RPC pair
# (get_creator_hero_stats + get_lists_meta) simultaneously.
_hero_stats_lock = threading.Lock()


def clear_hero_stats_cache() -> None:
    """Invalidate the in-process hero stats cache (called after mv_hero_stats refresh)."""
    global _hero_stats_cache
    _hero_stats_cache = None


def get_creator_hero_stats() -> dict:
    """
    Fetch global aggregate creator stats from DB via RPC (zero row transfer).

    Uses mv_hero_stats materialized view (migration 007) for sub-millisecond response
    time regardless of creator count. View is refreshed by bootstrap_creators.py Pass 5.

    Results are cached in-process for ``_HERO_STATS_TTL_SECONDS`` seconds.
    On a transient RPC failure (e.g. statement timeout) the last known value
    is returned so the hero section never shows all-zeroes due to a momentary
    DB hiccup.  ``clear_hero_stats_cache()`` is called by
    ``refresh_hero_stats_cache()`` so a fresh value is fetched after each
    materialized-view refresh.

    Returns a *partial* stats dict whose keys take precedence when merged
    with a page-level ``calculate_creator_stats(creators)`` result::

        page_stats = calculate_creator_stats(creators)   # distribution keys
        hero_stats = get_creator_hero_stats()             # global counts (RPC)
        stats = {**page_stats, **hero_stats}              # RPC wins on overlap

    Keys returned:
        total_creators, avg_engagement, has_engagement_data,
        growing_creators, premium_creators

    Falls back to stale cache (then ``{}``) on any error so callers degrade
    gracefully.
    """
    global _hero_stats_cache
    import time as _time

    now = _time.monotonic()
    if _hero_stats_cache is not None:
        ts, cached = _hero_stats_cache
        if now - ts < _HERO_STATS_TTL_SECONDS:
            return cached

    # Cache looked cold/expired. Acquire the single-flight lock before doing
    # any work: if several concurrent requests raced past the check above
    # (common under Fluid compute's shared-process concurrency), only the
    # first one through actually calls the RPCs — everyone else blocks
    # briefly here and then re-checks the cache, which the winner will have
    # just populated.
    with _hero_stats_lock:
        now = _time.monotonic()
        if _hero_stats_cache is not None:
            ts, cached = _hero_stats_cache
            if now - ts < _HERO_STATS_TTL_SECONDS:
                return cached
        return _refresh_hero_stats(now)


def _refresh_hero_stats(now: float) -> dict:
    """Actually call the hero-stats RPCs. Only invoked while holding
    ``_hero_stats_lock`` from ``get_creator_hero_stats()`` above."""
    global _hero_stats_cache

    if not supabase_client:
        if _hero_stats_cache:
            logger.warning(
                "Supabase client unavailable in get_creator_hero_stats — serving stale cache"
            )
            return _hero_stats_cache[1]
        return {}
    try:
        resp = _db_execute(lambda: supabase_client.rpc("get_creator_hero_stats").execute())
        if not resp.data:
            logger.warning("get_creator_hero_stats RPC returned no data — serving stale cache")
            return _hero_stats_cache[1] if _hero_stats_cache else {}
        data = resp.data[0]
        avg_engagement = float(data.get("avg_engagement") or 0)

        # total_countries and total_languages live in mv_lists_meta, not mv_hero_stats.
        # Fetch them from get_lists_meta() rather than hoping they appear here.
        from db_lists import TOTAL_TOPIC_CATEGORIES as _TOTAL_TOPIC_CATEGORIES

        lists_meta: dict = {}
        try:
            meta_resp = _db_execute(lambda: supabase_client.rpc("get_lists_meta").execute())
            if meta_resp.data:
                meta_row = meta_resp.data[0] if isinstance(meta_resp.data, list) else meta_resp.data
                lists_meta = meta_row or {}
        except Exception:
            logger.warning(
                "get_lists_meta failed inside get_creator_hero_stats — countries/languages will be 0"
            )

        result = {
            "total_creators": int(data.get("total_creators") or 0),
            "total_db_creators": int(data.get("total_db_creators") or 0),
            "avg_engagement": round(avg_engagement, 2),
            "has_engagement_data": avg_engagement > 0,
            "growing_creators": int(data.get("growing_creators") or 0),
            "premium_creators": int(data.get("premium_creators") or 0),
            # Sourced from mv_lists_meta via get_lists_meta() RPC.
            # total_categories falls back to the fixed YouTube taxonomy size (60)
            # so the hero never shows "0 categories" when the inner RPC fails.
            "total_countries": int(lists_meta.get("total_countries") or 0),
            "total_languages": int(lists_meta.get("total_languages") or 0),
            "total_categories": int(lists_meta.get("total_categories") or _TOTAL_TOPIC_CATEGORIES),
        }
        _hero_stats_cache = (now, result)
        return result
    except Exception:
        if _hero_stats_cache:
            logger.warning(
                "Failed to fetch creator hero stats — serving stale cache (age %.0fs)",
                now - _hero_stats_cache[0],
            )
            return _hero_stats_cache[1]
        logger.exception("Failed to fetch creator hero stats")
        return {}


# ==============================================================
# 📊 Category Box Plot Stats Cache
# ==============================================================
# Write path: refresh_category_stats_cache() — called by bootstrap_creators.py
# Read path:  get_cached_category_box_stats() — called on creator profile pages
# Table:      category_stats_cache (PK: category)

CATEGORY_STATS_CACHE_TABLE = "category_stats_cache"
RPC_DISTINCT_SYNCED_CATEGORIES = "get_distinct_synced_categories"


def refresh_creator_sync_coverage(
    min_subscribers: int = 0,
    *,
    client: Optional[SupabaseLike] = None,
) -> bool:
    """Refresh policy-aligned coverage outside the dashboard request path."""
    active_client = client if client is not None else supabase_client
    if active_client is None:
        return False
    started = time.monotonic()
    try:
        response = _db_execute(
            lambda: active_client.rpc(
                "refresh_creator_sync_coverage", {"p_min_subscribers": min_subscribers}
            ).execute()
        )
        logger.info(
            "Creator sync coverage refresh finished in %.0fms (refreshed=%s)",
            (time.monotonic() - started) * 1000,
            response.data is True,
        )
        return response.data is True
    except Exception:
        logger.exception("Creator sync coverage refresh failed; retaining previous snapshot")
        return False


def get_cached_category_box_stats(category: str) -> Optional[Dict[str, Any]]:
    """
    Read pre-aggregated box plot stats for a category from the cache table.

    Called on every creator profile page — designed to be fast (PK lookup, <1ms).
    Returns None if the category hasn't been cached yet (worker hasn't run)
    or on any error — callers should degrade gracefully and hide the chart.

    Keys in the returned dict: count (total creators in category),
    subscribers, views, engagement, monthly_uploads.
    Each metric maps to {min, p25, median, p75, max}; count is top-level.
    """
    if not supabase_client or not category:
        return None
    try:
        resp = _db_execute(
            lambda: (
                supabase_client.table(CATEGORY_STATS_CACHE_TABLE)
                .select("stats_json")
                .eq("category", category)
                .limit(1)
                .execute()
            )
        )
        # .single() raises PGRST116 on 0 rows; use .limit(1) + list check instead.
        if not resp.data:
            return None
        return resp.data[0].get("stats_json")
    except Exception:
        logger.exception("Error reading category_stats_cache for '%s'", category)
        return None


def refresh_category_stats_cache(*, raise_on_error: bool = False) -> int:
    """
    Recompute box plot percentile stats for every distinct category and upsert
    into category_stats_cache. Called by worker/bootstrap_creators.py (Pass 4).

    Strategy: one batched RPC (``get_all_category_box_stats`` from migration
    061/062) computes stats for every synced primary_category in a single
    GROUP BY heap pass and returns a scalar JSON aggregate to avoid the
    PostgREST row cap, then one bulk upsert writes them into the cache table.

    Replaces the previous N+1 pattern (1 SELECT DISTINCT + N per-category
    RPCs, each ~8 s) that cost ~274 x 8 s per pass in pg_stat_statements.
    Per-row stats_json shape is identical to the single-category RPC from
    migration 006, so the cache read path (get_cached_category_box_stats) is
    unchanged.

    Returns:
        Number of categories successfully refreshed.

    When raise_on_error is true, propagate errors so maintenance callers can
    distinguish a failed refresh from a successful empty result.
    """
    if not supabase_client:
        if raise_on_error:
            raise RuntimeError("Supabase client is not initialized")
        return 0

    try:
        rpc_started = time.monotonic()
        try:
            resp = _db_execute(lambda: supabase_client.rpc("get_all_category_box_stats").execute())
        except Exception:
            logger.error(
                "refresh_category_stats_cache: batched RPC failed after %.0fms "
                "(server duration unavailable)",
                (time.monotonic() - rpc_started) * 1000,
            )
            raise
        rpc_duration_ms = (time.monotonic() - rpc_started) * 1000
        payload = resp.data

        # Migration 062 returns one scalar JSON object containing every
        # category, so PostgREST's table-row cap cannot silently truncate it.
        # Accept the migration 061 list response during a rolling deployment.
        if isinstance(payload, dict) and "categories" in payload:
            category_stats = payload.get("categories")
            server_duration_ms = payload.get("duration_ms")
            if isinstance(category_stats, dict):
                rows = [
                    {"category": category, "stats_json": stats}
                    for category, stats in category_stats.items()
                ]
            else:
                rows = []
        else:
            server_duration_ms = None
            rows = payload or []

        logger.info(
            "refresh_category_stats_cache: batched RPC completed in %.0fms (server: %s)",
            rpc_duration_ms,
            f"{server_duration_ms}ms" if server_duration_ms is not None else "unavailable",
        )

        if not rows:
            logger.warning("refresh_category_stats_cache: no synced categories found")
            return 0

        refreshed_at = datetime.now(timezone.utc).isoformat()
        rows_to_upsert = []
        malformed = []

        for row in rows:
            if not isinstance(row, dict):
                malformed.append(row)
                continue
            category = row.get("category")
            stats = row.get("stats_json")
            if not category or not isinstance(stats, dict):
                # Defensive: skip a single bad row instead of aborting the
                # whole pass.  Malformed rows should be impossible given the
                # RPC's fixed jsonb_build_object shape, but a schema drift on
                # either side must not take out the entire refresh.
                malformed.append(category)
                continue
            rows_to_upsert.append(
                {
                    "category": category,
                    "stats_json": stats,
                    "creator_count": stats.get("count", 0),
                    "refreshed_at": refreshed_at,
                }
            )

        if rows_to_upsert:
            supabase_client.table(CATEGORY_STATS_CACHE_TABLE).upsert(
                rows_to_upsert, on_conflict="category"
            ).execute()
            logger.info(
                "refresh_category_stats_cache: upserted %d rows via batched RPC",
                len(rows_to_upsert),
            )

        if malformed:
            logger.warning(
                "refresh_category_stats_cache: skipped %d malformed rows: %s",
                len(malformed),
                malformed,
            )

        return len(rows_to_upsert)

    except Exception:
        if raise_on_error:
            raise
        logger.exception("refresh_category_stats_cache: unexpected error")
        return 0


# ==============================================================
# 📊 Total Categories — app_stats cache
# ==============================================================


def refresh_total_categories() -> int:
    """
    Recompute COUNT(DISTINCT category) via the slow jsonb unnest and store
    the result in app_stats(key='total_categories').

    This is intentionally a separate function from refresh_hero_stats_cache()
    because the jsonb scan over topic_categories takes ~4s and would cause a
    PostgREST statement timeout if bundled with the fast mv_lists_meta refresh.

    Called by bootstrap_creators.py as a standalone pass (Pass 6) so it can
    run on a less frequent schedule without blocking any other refresh.

    Returns:
        The refreshed total_categories count, or 0 on failure.
    """
    if not supabase_client:
        logger.warning("refresh_total_categories: Supabase client not available")
        return 0
    try:
        resp = supabase_client.rpc("refresh_total_categories").execute()
        # RPC returns a scalar bigint, but Supabase may wrap it as a list with
        # one element or a bare value depending on the client version.
        data = resp.data
        if isinstance(data, list):
            data = data[0] if data else 0
        count = int(data or 0)
        logger.info("refresh_total_categories: %d distinct categories", count)
        try:
            from db_lists import clear_lists_meta_cache

            clear_lists_meta_cache()
        except Exception:
            logger.debug(
                "refresh_total_categories: failed to clear lists meta cache", exc_info=True
            )
        return count
    except Exception:
        logger.exception("refresh_total_categories: RPC failed")
        return 0


# ==============================================================
# 📊 Hero Stats Materialized View Refresh (NEW - Migration 007)
# ==============================================================


def refresh_hero_stats_cache() -> dict[str, Any]:
    """
    Refresh mv_hero_stats and mv_lists_meta via two separate RPC calls.

    Split from a single call because mv_lists_meta previously contained a slow
    jsonb scan (total_categories) that caused PostgREST statement timeouts.
    total_categories has been moved to app_stats and is refreshed separately
    by refresh_total_categories() (bootstrap Pass 6).

    Each RPC is called independently — a failure in one does not prevent the
    other from running.

    Returns:
        {
            "success": bool,          # True if at least one view refreshed
            "materialized_views": [
                {"name": str, "rows": int, "duration_ms": int},
                ...
            ],
            "error": Optional[str]    # set only when both views fail
        }
    """
    if not supabase_client:
        return {
            "success": False,
            "materialized_views": [],
            "error": "Supabase client not available",
        }

    logger.info("[Hero Stats Cache] Refreshing materialized views...")

    results = []
    errors = []

    for rpc_name, view_label in [
        ("refresh_mv_hero_stats", "mv_hero_stats"),
        ("refresh_mv_lists_meta", "mv_lists_meta"),
        ("refresh_mv_category_counts", "mv_category_counts"),
    ]:
        try:
            resp = supabase_client.rpc(rpc_name).execute()
            # Track rows added by *this* RPC only, so the log below always
            # references the current view — not a previous view's entry via
            # results[-1] when resp.data is empty.
            start_len = len(results)
            for row in resp.data or []:
                results.append(
                    {
                        "name": row.get("materialized_view", view_label),
                        "rows": row.get("rows_refreshed", 0),
                        "duration_ms": row.get("refresh_duration_ms", 0),
                    }
                )
            rpc_results = results[start_len:]
            if rpc_results:
                logger.info(
                    "[Hero Stats Cache] ✅ %s refreshed — %d rows in %dms",
                    view_label,
                    rpc_results[0]["rows"],
                    rpc_results[0]["duration_ms"],
                )
            else:
                logger.warning("[Hero Stats Cache] ⚠️ %s RPC returned no rows", view_label)
            if view_label == "mv_hero_stats":
                try:
                    clear_hero_stats_cache()
                except Exception:
                    logger.warning(
                        "[Hero Stats Cache] ⚠️ failed to clear hero stats cache after %s refresh",
                        view_label,
                        exc_info=True,
                    )
            if view_label == "mv_lists_meta":
                try:
                    from db_lists import (
                        clear_lists_meta_cache,
                        clear_top_countries_cache,
                        clear_top_languages_cache,
                    )

                    clear_lists_meta_cache()
                    clear_top_countries_cache()
                    clear_top_languages_cache()
                except Exception:
                    logger.debug(
                        "[Hero Stats Cache] failed to clear lists meta cache",
                        exc_info=True,
                    )
            if view_label == "mv_category_counts":
                try:
                    from db_lists import (
                        clear_category_creators_cache,
                        clear_top_categories_cache,
                    )

                    clear_top_categories_cache()
                    clear_category_creators_cache()
                except Exception:
                    logger.debug(
                        "[Hero Stats Cache] failed to clear category caches (top_categories and/or category_creators)",
                        exc_info=True,
                    )
        except Exception as e:
            logger.error("[Hero Stats Cache] ❌ %s failed: %s", view_label, e)
            errors.append({"view": view_label, "error": str(e)})

    total_duration = sum(r["duration_ms"] for r in results)
    if results:
        logger.info(
            "[Hero Stats Cache] ✅ Refreshed %d materialized view(s) in %dms total",
            len(results),
            total_duration,
        )

    # Surface partial failures even when success=True so callers can inspect them.
    partial_errors = "; ".join(f"{e['view']}: {e['error']}" for e in errors) or None

    if errors and not results:
        return {
            "success": False,
            "materialized_views": [],
            "error": partial_errors,
        }

    return {
        "success": True,
        "materialized_views": results,
        "error": partial_errors,  # non-null when one view failed but the other succeeded
    }


# ============================================================================
# 📨 Contact form inquiries  (migration 041)
# ============================================================================
# System of record for /contact submissions. Transactional-email forwarding
# (Resend / Postmark) is layered on top in a subsequent change — keeping the
# DB write authoritative means an outbound send failure never loses an
# inquiry, and an admin retry view can drain the queue.

CONTACT_INQUIRIES_TABLE = "contact_inquiries"

# Allowlisted inquiry types — single source of truth for both the
# ``<select>`` rendered in ``routes/contact.py`` and the server-side
# validator. KEEP IN SYNC with the ``contact_inquiries_type_allowed``
# CHECK constraint in ``db/migrations/041_contact_inquiries.sql``;
# ``insert_contact_inquiry`` defends against drift by falling back to
# ``"general"`` for unknown slugs, so a stale list here cannot 500 the
# form — it can only mis-categorise.
CONTACT_INQUIRY_OPTIONS: tuple[tuple[str, str], ...] = (
    ("general", "General inquiry"),
    ("sales", "Sales / Pricing question"),
    ("feedback", "Product feedback"),
    ("support", "Support / Bug report"),
    ("partnership", "Partnership opportunity"),
    ("careers", "Career / Jobs"),
)
CONTACT_INQUIRY_TYPES: frozenset[str] = frozenset(slug for slug, _label in CONTACT_INQUIRY_OPTIONS)


def insert_contact_inquiry(
    *,
    name: str,
    email: str,
    inquiry_type: str,
    message: str,
    client_ip: Optional[str] = None,
    user_agent: Optional[str] = None,
) -> Optional[int]:
    """Persist a /contact form submission and return the new row id.

    Returns ``None`` on any failure (no Supabase client, network error,
    constraint violation). The caller \u2014 ``routes/contact.py:post_contact``
    \u2014 always returns the success page regardless, so a DB hiccup never
    leaks to the visitor; the failure is captured in the application log
    for operator follow-up.

    Args:
        name:         Visitor's name (1-200 chars after caller-side trim).
        email:        Visitor's email (3-320 chars; format checked by caller).
        inquiry_type: One of the allowlisted slugs (see ``_CONTACT_INQUIRY_TYPES``).
                      Falls back to ``"general"`` if unknown so a stale option
                      value can't 500 the form.
        message:      Free-form body (1-10000 chars; caller enforces the cap).
        client_ip:    Best-effort source IP for rate limiting; ``None`` is fine.
        user_agent:   Best-effort UA string for triage; ``None`` is fine.
    """
    if not supabase_client:
        logger.warning("insert_contact_inquiry: no supabase_client; dropping inquiry")
        return None

    payload: Dict[str, Any] = {
        "name": name,
        "email": email,
        "inquiry_type": inquiry_type if inquiry_type in CONTACT_INQUIRY_TYPES else "general",
        "message": message,
    }
    if client_ip:
        payload["client_ip"] = client_ip
    if user_agent:
        payload["user_agent"] = user_agent

    try:
        resp = _db_execute(
            lambda: supabase_client.table(CONTACT_INQUIRIES_TABLE).insert(payload).execute()
        )
    except Exception:
        logger.exception("insert_contact_inquiry: insert failed for <%s>", email)
        return None

    rows = resp.data or []
    if not rows:
        logger.warning("insert_contact_inquiry: insert returned no rows for <%s>", email)
        return None
    return rows[0].get("id")


def count_contact_inquiries_from_ip(client_ip: str, *, within_minutes: int = 60) -> int:
    """Return how many inquiries the given IP submitted in the recent window.

    Used by ``post_contact`` to short-circuit obvious flooders before doing
    a write. Returns ``0`` on any error so a transient DB blip can never
    block a legitimate user (worst case: rate limit briefly under-counts).

    The lookup is index-supported by
    ``idx_contact_inquiries_client_ip_created_at``.
    """
    if not supabase_client or not client_ip:
        return 0

    cutoff = (datetime.now(timezone.utc) - timedelta(minutes=within_minutes)).isoformat()

    try:
        resp = _db_execute(
            lambda: (
                supabase_client.table(CONTACT_INQUIRIES_TABLE)
                .select("id", count="exact")
                .eq("client_ip", client_ip)
                .gte("created_at", cutoff)
                .execute()
            )
        )
    except Exception:
        logger.exception("count_contact_inquiries_from_ip: lookup failed for %s", client_ip)
        return 0

    return int(getattr(resp, "count", 0) or 0)


def mark_contact_inquiry_forwarded(inquiry_id: int) -> bool:
    """Record a successful transactional-email send. Returns True on update."""
    if not supabase_client or not inquiry_id:
        return False
    try:
        _db_execute(
            lambda: (
                supabase_client.table(CONTACT_INQUIRIES_TABLE)
                .update(
                    {
                        "forwarded_at": datetime.now(timezone.utc).isoformat(),
                        "forward_error": None,
                    }
                )
                .eq("id", inquiry_id)
                .execute()
            )
        )
        return True
    except Exception:
        logger.exception("mark_contact_inquiry_forwarded: update failed for id=%s", inquiry_id)
        return False


def mark_contact_inquiry_forward_error(inquiry_id: int, error: str) -> bool:
    """Record a failed transactional-email send. Returns True on update.

    ``error`` is truncated to a sane length so a multi-MB stack trace can't
    bloat the row \u2014 detailed traces belong in the log, not the DB.
    """
    if not supabase_client or not inquiry_id:
        return False
    try:
        _db_execute(
            lambda: (
                supabase_client.table(CONTACT_INQUIRIES_TABLE)
                .update({"forward_error": (error or "")[:1000]})
                .eq("id", inquiry_id)
                .execute()
            )
        )
        return True
    except Exception:
        logger.exception("mark_contact_inquiry_forward_error: update failed for id=%s", inquiry_id)
        return False
