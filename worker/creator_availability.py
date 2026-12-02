"""Bounded YouTube availability checks for failed creator syncs."""

import argparse
import asyncio
import logging
import os

from services.channel_utils import YouTubeResolver

logger = logging.getLogger(__name__)
DEFAULT_CONTROL_CHANNEL_ID = "UCBR8-60-B28hp2BmDPdntcQ"


async def check_candidates(
    client, resolver, *, max_batches=1, apply=False, after_drain=True, job_ids=None
):
    if not 1 <= max_batches <= 10:
        raise ValueError("max_batches must be between 1 and 10")
    seen = []
    results = []
    control_id = os.getenv("YOUTUBE_AVAILABILITY_CONTROL_CHANNEL_ID") or DEFAULT_CONTROL_CHANNEL_ID
    for _ in range(max_batches):
        response = client.rpc(
            "creator_availability_candidates",
            {
                "p_limit": 49,
                "p_after_drain": after_drain,
                "p_exclude_creator_ids": seen,
                "p_job_ids": job_ids,
            },
        ).execute()
        rows = response.data
        if not isinstance(rows, list):
            raise RuntimeError("Invalid availability candidate response")
        if not rows:
            break
        if any(
            not isinstance(row, dict)
            or not row.get("creator_id")
            or not row.get("channel_id")
            or "last_synced_at" not in row
            or "availability_checked_at" not in row
            for row in rows
        ):
            raise RuntimeError("Invalid availability candidate")
        creator_ids = [row["creator_id"] for row in rows]
        if len(set(creator_ids)) != len(creator_ids) or set(creator_ids).intersection(seen):
            raise RuntimeError("Repeated availability candidate")
        channel_ids = list(dict.fromkeys([row["channel_id"] for row in rows] + [control_id]))
        found = await resolver.check_channel_availability(channel_ids)
        if control_id not in found:
            raise RuntimeError("YouTube did not return the availability control channel")
        for row in rows:
            channel_id = row["channel_id"]
            is_found = channel_id in found
            state = "found" if is_found else "not returned"
            if apply:
                result = client.rpc(
                    "record_creator_availability",
                    {
                        "p_creator_id": row["creator_id"],
                        "p_channel_id": channel_id,
                        "p_last_synced_at": row["last_synced_at"],
                        "p_checked_at": row["availability_checked_at"],
                        "p_found": is_found,
                    },
                ).execute()
                if result.data not in {"available", "suspected", "unavailable", "skipped"}:
                    raise RuntimeError("Invalid availability update response")
                state = result.data
            results.append(
                {"creator_id": row["creator_id"], "channel_id": channel_id, "result": state}
            )
            logger.info("creator=%s channel=%s result=%s", row["creator_id"], channel_id, state)
        seen.extend(creator_ids)
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-batches", type=int, default=1, choices=range(1, 11), metavar="1-10")
    parser.add_argument(
        "--apply", action="store_true", help="Record observations; default is preview"
    )
    parser.add_argument(
        "--job-id", type=int, action="append", default=[], help="Restrict to a job ID; repeatable"
    )
    parser.add_argument(
        "--job-id-range",
        type=int,
        nargs=2,
        metavar=("FIRST", "LAST"),
        help="Include an inclusive job-ID range",
    )
    parser.add_argument(
        "--include-active-queue",
        action="store_true",
        help="Allow a bounded initial investigation while normal jobs are queued",
    )
    args = parser.parse_args()
    job_ids = args.job_id
    if args.job_id_range:
        first, last = args.job_id_range
        if first < 1 or last < first or last - first >= 500:
            parser.error("--job-id-range must contain 1 to 500 positive IDs")
        job_ids.extend(range(first, last + 1))
    if any(job_id < 1 for job_id in job_ids) or len(job_ids) > 500:
        parser.error("Provide at most 500 positive job IDs")
    job_ids = sorted(set(job_ids)) or None

    from secrets_loader import load_secrets

    load_secrets()
    from db import init_supabase, setup_logging
    from services.youtube_config import get_creator_worker_api_key

    setup_logging()
    client = init_supabase()
    if client is None:
        raise RuntimeError("Supabase service credentials are required")
    resolver = YouTubeResolver(get_creator_worker_api_key())
    results = asyncio.run(
        check_candidates(
            client,
            resolver,
            max_batches=args.max_batches,
            apply=args.apply,
            after_drain=not args.include_active_queue,
            job_ids=job_ids,
        )
    )
    logger.info(
        "Availability %s: %d creator(s) checked",
        "update" if args.apply else "preview",
        len(results),
    )


if __name__ == "__main__":
    main()
