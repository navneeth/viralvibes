import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest


def test_format_partial_sync_error_includes_diagnostics_and_is_bounded():
    import worker.creator_worker as creator_worker

    error = RuntimeError("database update failed " + ("x" * 2500))
    error.code = "23503"

    message = creator_worker._format_partial_sync_error(error)

    assert message.startswith("Partial sync: full update failed (RuntimeError, code=23503):")
    assert len(message) == 2000


def test_recent_upload_signal_counts_90_day_window_and_caps_at_three():
    now = datetime(2026, 12, 3, tzinfo=timezone.utc)
    items = [
        {"contentDetails": {"videoPublishedAt": (now - timedelta(days=1)).isoformat()}},
        {"snippet": {"publishedAt": (now - timedelta(days=30)).isoformat()}},
        {"contentDetails": {"videoPublishedAt": (now - timedelta(days=90)).isoformat()}},
        {"snippet": {"publishedAt": (now - timedelta(days=91)).isoformat()}},
        {"snippet": {"publishedAt": "not-a-date"}},
    ]

    import worker.creator_worker as creator_worker

    signal = creator_worker._recent_uploads_90d_signal(items, now)

    assert signal["recent_uploads_90d_count"] == 3
    assert signal["recent_uploads_90d_checked_at"] == now.isoformat()


def test_handle_resolver_uses_exact_for_handle_lookup(monkeypatch):
    from services.channel_utils import YouTubeResolver

    response = {"items": [{"id": "UC" + "A" * 22, "snippet": {"title": "Creator"}}]}
    request = MagicMock()
    request.execute.return_value = response
    youtube = MagicMock()
    youtube.channels.return_value.list.return_value = request
    resolver = YouTubeResolver(api_key="test")
    monkeypatch.setattr(resolver, "_get_youtube_client", lambda: youtube)

    channel_id = asyncio.run(resolver.resolve_handle_to_channel_id("@Creator"))

    assert channel_id == response["items"][0]["id"]
    youtube.channels.return_value.list.assert_called_once_with(
        part="id,snippet", forHandle="Creator"
    )
    youtube.search.return_value.list.assert_not_called()


def test_unresolved_handle_does_not_fall_back_to_fuzzy_search(monkeypatch):
    from services.channel_utils import YouTubeResolver

    youtube = MagicMock()
    resolver = YouTubeResolver(api_key="test")
    monkeypatch.setattr(resolver, "_get_youtube_client", lambda: youtube)
    monkeypatch.setattr(
        resolver,
        "_execute_async",
        AsyncMock(side_effect=[{"items": []}, {"items": []}]),
    )

    channel_id = asyncio.run(resolver.resolve_handle_to_channel_id("MissingCreator"))

    assert channel_id is None
    assert [call.kwargs for call in youtube.channels.return_value.list.call_args_list] == [
        {"part": "id,snippet", "forHandle": "MissingCreator"},
        {"part": "id,snippet", "forUsername": "MissingCreator"},
    ]
    youtube.search.return_value.list.assert_not_called()


@pytest.mark.parametrize(
    ("image_branding", "expected"),
    [
        (
            {
                "bannerImageUrl": "https://youtube.example/banner.jpg",
                "bannerExternalUrl": "https://yt3.example/banner.jpg",
            },
            "https://yt3.example/banner.jpg",
        ),
        (
            {"bannerExternalUrl": "https://yt3.example/banner.jpg"},
            "https://yt3.example/banner.jpg",
        ),
        (
            {
                "bannerImageUrl": "https://",
                "bannerExternalUrl": "https://yt3.example/banner.jpg",
            },
            "https://yt3.example/banner.jpg",
        ),
        (
            {
                "bannerImageUrl": "https://youtube.example/legacy-banner.jpg",
                "bannerExternalUrl": "https://",
            },
            "https://youtube.example/legacy-banner.jpg",
        ),
        ({}, None),
    ],
)
def test_channel_normalization_reads_documented_and_observed_banner_fields(
    image_branding, expected
):
    from services.channel_utils import YouTubeResolver

    channel = YouTubeResolver.normalize_channel(
        {
            "id": "UC" + "A" * 22,
            "snippet": {"title": "Creator", "thumbnails": {}},
            "brandingSettings": {"image": image_branding},
        }
    )

    assert channel["banner_image_url"] == expected


def test_channel_normalization_omits_banner_when_image_data_is_missing():
    from services.channel_utils import YouTubeResolver

    channel = YouTubeResolver.normalize_channel(
        {"id": "UC" + "A" * 22, "snippet": {"title": "Creator", "thumbnails": {}}}
    )

    assert "banner_image_url" not in channel


@pytest.mark.parametrize(
    ("channel_data", "expected"),
    [
        (
            {"banner_image_url": "https://yt3.example/banner.jpg"},
            {"banner_image_url": "https://yt3.example/banner.jpg"},
        ),
        (
            {"banner_image_url": "  https://yt3.example/banner.jpg  "},
            {"banner_image_url": "https://yt3.example/banner.jpg"},
        ),
        ({"banner_image_url": None}, {"banner_image_url": None}),
        ({"banner_image_url": ""}, {}),
        ({"banner_image_url": "http://yt3.example/banner.jpg"}, {}),
        ({"banner_image_url": "https://"}, {}),
        ({}, {}),
    ],
)
def test_creator_sync_only_updates_banner_with_usable_https_url(channel_data, expected):
    import worker.creator_worker as creator_worker

    assert creator_worker._banner_image_update(channel_data) == expected


@pytest.mark.parametrize("response_value", [True, False])
@pytest.mark.parametrize("min_subscribers", [None, 10000])
def test_coverage_refresh_uses_explicit_client(monkeypatch, response_value, min_subscribers):
    import db

    client = MagicMock()
    client.rpc.return_value.execute.return_value = SimpleNamespace(data=response_value)
    monkeypatch.setattr(db, "supabase_client", None)
    kwargs = {} if min_subscribers is None else {"min_subscribers": min_subscribers}
    assert db.refresh_creator_sync_coverage(client=client, **kwargs) is response_value
    client.rpc.assert_called_once_with(
        "refresh_creator_sync_coverage", {"p_min_subscribers": min_subscribers or 0}
    )


def test_coverage_refresh_failure_is_nonfatal():
    import db

    client = MagicMock()
    client.rpc.side_effect = RuntimeError("refresh failed")
    assert db.refresh_creator_sync_coverage(client=client) is False


def test_terminal_creator_auto_archive_is_opt_in(monkeypatch):
    import db

    monkeypatch.delenv("CREATOR_WORKER_AUTO_ARCHIVE_TERMINAL_FAILURES", raising=False)
    assert db.terminal_creator_auto_archive_enabled() is False

    monkeypatch.setenv("CREATOR_WORKER_AUTO_ARCHIVE_TERMINAL_FAILURES", "true")
    assert db.terminal_creator_auto_archive_enabled() is True


def test_not_found_channel_response_still_counts_api_quota(monkeypatch):
    import worker.creator_worker as creator_worker

    resolver = SimpleNamespace(get_channel_data=AsyncMock(return_value=None))
    monkeypatch.setattr(creator_worker, "youtube_resolver", resolver)
    monkeypatch.setattr(creator_worker.metrics, "youtube_credits_used", 0)

    with pytest.raises(creator_worker.ChannelNotFoundException):
        asyncio.run(creator_worker._fetch_channel_data("UC" + "A" * 22))

    assert creator_worker.metrics.youtube_credits_used == 1


def test_batch_channel_availability_distinguishes_matches_and_errors(monkeypatch):
    from services.channel_utils import YouTubeResolver

    first, second = "UC" + "A" * 22, "UC" + "B" * 22
    resolver = YouTubeResolver(api_key="test")
    client = MagicMock()
    monkeypatch.setattr(resolver, "_get_youtube_client", lambda: client)
    execute = AsyncMock(return_value={"items": [{"id": first}]})
    monkeypatch.setattr(resolver, "_execute_async", execute)

    assert asyncio.run(resolver.check_channel_availability([first, second])) == {first}
    client.channels.return_value.list.assert_called_once_with(
        part="id", id=f"{first},{second}", maxResults=50
    )
    execute.return_value = {"items": [], "nextPageToken": "more"}
    with pytest.raises(ValueError):
        asyncio.run(resolver.check_channel_availability([first]))
    execute.return_value = {}
    with pytest.raises(ValueError):
        asyncio.run(resolver.check_channel_availability([first]))
    execute.return_value = {"items": [{"id": "UC" + "C" * 22}]}
    with pytest.raises(ValueError):
        asyncio.run(resolver.check_channel_availability([first]))
    execute.return_value = {"items": [{"id": first}, {"id": first}]}
    with pytest.raises(ValueError, match="Duplicate channel"):
        asyncio.run(resolver.check_channel_availability([first, second]))
    execute.side_effect = RuntimeError("API failure")
    with pytest.raises(RuntimeError):
        asyncio.run(resolver.check_channel_availability([first]))
    with pytest.raises(ValueError):
        asyncio.run(resolver.check_channel_availability(["invalid"]))


def test_availability_doctor_previews_batches_without_writes(monkeypatch):
    from worker.creator_availability import DEFAULT_CONTROL_CHANNEL_ID, check_candidates

    monkeypatch.delenv("YOUTUBE_AVAILABILITY_CONTROL_CHANNEL_ID", raising=False)
    channel_id = "UC" + "A" * 22
    rows = [
        {
            "creator_id": "one",
            "channel_id": channel_id,
            "last_synced_at": None,
            "availability_checked_at": None,
        },
        {
            "creator_id": "two",
            "channel_id": channel_id,
            "last_synced_at": None,
            "availability_checked_at": None,
        },
    ]
    client = MagicMock()
    client.rpc.return_value.execute.side_effect = [
        SimpleNamespace(data=rows),
        SimpleNamespace(data=[]),
    ]
    resolver = SimpleNamespace(
        check_channel_availability=AsyncMock(return_value={DEFAULT_CONTROL_CHANNEL_ID})
    )

    results = asyncio.run(check_candidates(client, resolver, max_batches=2, job_ids=[7, 8]))

    assert [row["result"] for row in results] == ["not returned", "not returned"]
    resolver.check_channel_availability.assert_awaited_once_with(
        [channel_id, DEFAULT_CONTROL_CHANNEL_ID]
    )
    assert all(
        call.args[0] == "creator_availability_candidates" for call in client.rpc.call_args_list
    )
    assert client.rpc.call_args_list[0].args[1]["p_job_ids"] == [7, 8]
    assert client.rpc.call_args_list[1].args[1]["p_exclude_creator_ids"] == ["one", "two"]


def test_availability_doctor_applies_only_after_successful_api_response(monkeypatch):
    from worker.creator_availability import DEFAULT_CONTROL_CHANNEL_ID, check_candidates

    monkeypatch.delenv("YOUTUBE_AVAILABILITY_CONTROL_CHANNEL_ID", raising=False)
    channel_id = "UC" + "A" * 22
    row = {
        "creator_id": "one",
        "channel_id": channel_id,
        "last_synced_at": None,
        "availability_checked_at": None,
    }
    client = MagicMock()
    client.rpc.return_value.execute.side_effect = [
        SimpleNamespace(data=[row]),
        SimpleNamespace(data="suspected"),
    ]
    resolver = SimpleNamespace(
        check_channel_availability=AsyncMock(return_value={DEFAULT_CONTROL_CHANNEL_ID})
    )
    result = asyncio.run(check_candidates(client, resolver, apply=True, after_drain=False))
    assert result[0]["result"] == "suspected"
    client.rpc.assert_called_with(
        "record_creator_availability",
        {
            "p_creator_id": "one",
            "p_channel_id": channel_id,
            "p_last_synced_at": None,
            "p_checked_at": None,
            "p_found": False,
        },
    )

    client.reset_mock()
    client.rpc.return_value.execute.side_effect = [SimpleNamespace(data=[row])]
    resolver.check_channel_availability.side_effect = RuntimeError("API error")
    with pytest.raises(RuntimeError):
        asyncio.run(check_candidates(client, resolver, apply=True))
    assert client.rpc.call_count == 1

    client.reset_mock()
    client.rpc.return_value.execute.side_effect = [SimpleNamespace(data=[row])]
    resolver.check_channel_availability.side_effect = None
    resolver.check_channel_availability.return_value = set()
    with pytest.raises(RuntimeError, match="control channel"):
        asyncio.run(check_candidates(client, resolver, apply=True))
    assert client.rpc.call_count == 1


def test_channel_fetch_propagates_non_quota_http_errors(monkeypatch):
    from googleapiclient.errors import HttpError

    from services.channel_utils import YouTubeResolver

    error = HttpError(SimpleNamespace(status=403, reason="Forbidden"), b"{}")
    resolver = YouTubeResolver.__new__(YouTubeResolver)
    resolver._validator = SimpleNamespace(is_valid=lambda channel_id: True)
    monkeypatch.setattr(resolver, "_get_youtube_client", lambda: MagicMock())
    monkeypatch.setattr(resolver, "_execute_async", AsyncMock(side_effect=error))

    with pytest.raises(HttpError) as caught:
        asyncio.run(resolver.get_channel_data("UC" + "A" * 22))

    assert caught.value is error


def test_channel_fetch_normalizes_quota_errors(monkeypatch):
    from googleapiclient.errors import HttpError

    import worker.creator_worker as creator_worker

    error = HttpError(
        SimpleNamespace(status=403, reason="Forbidden"),
        b'{"error":{"message":"quotaExceeded"}}',
    )
    resolver = SimpleNamespace(get_channel_data=AsyncMock(side_effect=error))
    monkeypatch.setattr(creator_worker, "youtube_resolver", resolver)

    with pytest.raises(creator_worker.QuotaExceededException):
        asyncio.run(creator_worker._fetch_channel_data("UC" + "A" * 22))


def test_ingest_creator_returns_none_for_non_quota_http_errors():
    from googleapiclient.errors import HttpError

    from services.channel_utils import ingest_creator

    error = HttpError(SimpleNamespace(status=403, reason="Forbidden"), b"{}")
    resolver = SimpleNamespace(get_channel_data=AsyncMock(side_effect=error))

    assert asyncio.run(ingest_creator(channel_id="UC" + "A" * 22, resolver=resolver)) is None


@pytest.mark.parametrize("exhausted", [False, True])
def test_failed_sync_keeps_retry_fields_consistent(monkeypatch, exhausted):
    import db

    retry_count = db.CREATOR_WORKER_MAX_RETRIES if exhausted else 0
    query = MagicMock()
    query.select.return_value = query
    query.eq.return_value = query
    query.single.return_value = query
    query.update.return_value = query
    query.execute.side_effect = [
        SimpleNamespace(data={"retry_count": retry_count}),
        SimpleNamespace(data=[{"id": 7}]),
    ]
    client = MagicMock()
    client.table.return_value = query
    monkeypatch.setattr(db, "supabase_client", client)

    before = datetime.now(timezone.utc)
    assert db.mark_creator_sync_failed(7, "API failure") is True
    after = datetime.now(timezone.utc)

    payload = query.update.call_args.args[0]
    assert payload["retry_at"] == payload["next_retry_at"]
    assert payload["retry_count"] == retry_count + 1
    if exhausted:
        assert payload["status"] == "failed"
        assert payload["next_retry_at"] is None
        assert before.isoformat() <= payload["completed_at"] <= after.isoformat()
    else:
        assert payload["status"] == "pending"
        assert "completed_at" not in payload
        retry_time = datetime.fromisoformat(payload["next_retry_at"])
        assert db.CREATOR_WORKER_RETRY_BASE <= (retry_time - before).total_seconds()
        assert (retry_time - after).total_seconds() <= db.CREATOR_WORKER_RETRY_BASE


def test_mark_creator_sync_processing_claims_only_pending_jobs(monkeypatch):
    import db

    query = MagicMock()
    query.update.return_value = query
    query.eq.return_value = query
    query.select.return_value = query
    query.execute.return_value = SimpleNamespace(data=[{"id": 7}])
    client = MagicMock()
    client.table.return_value = query
    monkeypatch.setattr(db, "supabase_client", client)

    assert db.mark_creator_sync_processing(7) is True
    query.update.assert_called_once()
    assert query.update.call_args.kwargs == {"returning": "representation"}
    query.eq.assert_any_call("id", 7)
    query.eq.assert_any_call("status", "pending")
    query.select.assert_not_called()


def test_mark_creator_sync_processing_returns_false_when_claim_was_lost(monkeypatch):
    import db

    query = MagicMock()
    query.update.return_value = query
    query.eq.return_value = query
    query.select.return_value = query
    query.execute.return_value = SimpleNamespace(data=[])
    client = MagicMock()
    client.table.return_value = query
    monkeypatch.setattr(db, "supabase_client", client)

    assert db.mark_creator_sync_processing(7) is False


def test_processing_job_inspection_never_resets_active_jobs(monkeypatch, caplog):
    import worker.creator_worker as creator_worker

    client = MagicMock()
    query = client.table.return_value
    query.select.return_value = query
    query.eq.return_value = query
    query.limit.return_value = query
    query.execute.return_value = SimpleNamespace(data=[{"id": 7}])
    monkeypatch.setattr(creator_worker, "supabase_client", client)

    creator_worker._warn_processing_jobs()

    query.eq.assert_called_once_with("status", "processing")
    query.limit.assert_called_once_with(1)
    query.update.assert_not_called()
    query.delete.assert_not_called()
    assert "Automatic recovery is disabled" in caplog.text


@pytest.mark.parametrize("success", [False, True])
def test_worker_loop_reports_failed_attempts(monkeypatch, success):
    import worker.creator_worker as creator_worker

    monkeypatch.setattr(creator_worker, "_worker_outcome", None)
    monkeypatch.setattr(creator_worker.stop_event, "is_set", lambda: False)
    monkeypatch.setattr(
        creator_worker,
        "_fetch_pending_jobs",
        lambda _batch_size, **_kwargs: [{"id": 7, "creator_id": "creator-1"}],
    )
    monkeypatch.setattr(creator_worker, "handle_sync_job", AsyncMock(return_value=success))

    asyncio.run(creator_worker.process_creator_syncs())

    assert creator_worker._worker_outcome == (
        creator_worker.WorkerOutcome.SUCCESS if success else creator_worker.WorkerOutcome.JOB_FAILED
    )


def test_worker_loop_reports_queue_read_failure(monkeypatch):
    import worker.creator_worker as creator_worker

    monkeypatch.setattr(creator_worker, "_worker_outcome", None)
    monkeypatch.setattr(creator_worker.stop_event, "is_set", lambda: False)
    fetch = MagicMock(side_effect=RuntimeError("database unavailable"))
    monkeypatch.setattr(creator_worker, "_fetch_pending_jobs", fetch)
    monkeypatch.setattr(creator_worker.asyncio, "sleep", AsyncMock())

    asyncio.run(creator_worker.process_creator_syncs())

    assert fetch.call_count == 3
    assert all(call.kwargs["raise_on_error"] for call in fetch.call_args_list)
    assert creator_worker._worker_outcome == creator_worker.WorkerOutcome.QUEUE_ERROR


def test_worker_runtime_limit_does_not_hide_queue_read_failure(monkeypatch):
    import worker.creator_worker as creator_worker

    clock = [0.0]
    monkeypatch.setattr(creator_worker, "_worker_outcome", None)
    monkeypatch.setattr(creator_worker, "MAX_RUNTIME", 1)
    monkeypatch.setattr(creator_worker.time, "time", lambda: clock[0])
    monkeypatch.setattr(creator_worker.stop_event, "is_set", lambda: False)
    monkeypatch.setattr(creator_worker.asyncio, "sleep", AsyncMock())

    def failed_fetch(*_args, **_kwargs):
        clock[0] = 2.0
        raise RuntimeError("database unavailable")

    monkeypatch.setattr(creator_worker, "_fetch_pending_jobs", failed_fetch)

    asyncio.run(creator_worker.process_creator_syncs())

    assert creator_worker._worker_outcome == creator_worker.WorkerOutcome.QUEUE_ERROR


@pytest.mark.parametrize("job_type", ["sync_stats", "resolve_and_add"])
def test_single_job_runner_preserves_dispatch_details(monkeypatch, job_type):
    import worker.run_one_job as runner

    monkeypatch.setattr(runner._cw, "init", AsyncMock())
    sync = AsyncMock(return_value=True)
    resolve = AsyncMock(return_value=True)
    monkeypatch.setattr(runner._cw, "handle_sync_job", sync)
    monkeypatch.setattr(runner._cw, "handle_resolve_and_add_job", resolve)

    asyncio.run(
        runner.main(
            job_id=7,
            creator_id="creator-1" if job_type == "sync_stats" else "",
            job_number=1,
            source="video_snapshot_refresh",
            job_type=job_type,
            input_query="@creator",
        )
    )

    if job_type == "sync_stats":
        assert sync.await_args.kwargs["source"] == "video_snapshot_refresh"
        resolve.assert_not_awaited()
    else:
        resolve.assert_awaited_once_with(job_id=7, input_query="@creator", job_number=1)
        sync.assert_not_awaited()


def test_render_subprocess_receives_resolution_and_source(monkeypatch):
    import worker.render_worker as render_worker

    process = SimpleNamespace(communicate=AsyncMock(return_value=(b"", None)), returncode=0)
    spawn = AsyncMock(return_value=process)
    monkeypatch.setattr(render_worker.asyncio, "create_subprocess_exec", spawn)

    result = asyncio.run(
        render_worker._run_job_subprocess(
            job_id=7,
            creator_id=None,
            job_number=1,
            source="video_snapshot_refresh",
            job_type="resolve_and_add",
            input_query="@creator",
        )
    )

    assert result is True
    command = spawn.await_args.args
    assert command[command.index("--creator-id") + 1] == ""
    assert "--job-type=resolve_and_add" in command
    assert "--input-query=@creator" in command
    assert "--source=video_snapshot_refresh" in command


def test_render_queue_errors_break_consecutive_empty_polls(monkeypatch, caplog):
    import worker.render_worker as render_worker

    monkeypatch.setattr(render_worker._cw, "init", AsyncMock())
    monkeypatch.setattr(
        render_worker._shutdown, "is_set", MagicMock(side_effect=[False, False, False, True])
    )
    monkeypatch.setattr(
        render_worker._cw,
        "_fetch_pending_jobs",
        MagicMock(side_effect=[[], RuntimeError("database unavailable"), []]),
    )
    monkeypatch.setattr(render_worker, "EMPTY_WARN_THRESHOLD", 2)
    monkeypatch.setattr(render_worker.asyncio, "sleep", AsyncMock())
    caplog.set_level("INFO", logger="render_worker")

    asyncio.run(render_worker._supervisor_loop())

    assert caplog.text.count("Queue empty — sleeping") == 2
    assert "Queue read failed" in caplog.text
    assert "Queue has been empty for 2 consecutive polls" not in caplog.text


def test_single_job_runner_returns_failure_for_failed_handler(monkeypatch):
    import worker.run_one_job as runner

    monkeypatch.setattr(runner._cw, "init", AsyncMock())
    monkeypatch.setattr(runner._cw, "handle_sync_job", AsyncMock(return_value=False))

    assert asyncio.run(runner.main(job_id=7, creator_id="creator-1", job_number=1)) is False


def test_single_job_runner_reports_timeout_without_assuming_retry(monkeypatch, caplog):
    import worker.run_one_job as runner

    monkeypatch.setattr(runner._cw, "init", AsyncMock())
    monkeypatch.setattr(runner._cw, "SYNC_TIMEOUT", -29.99)
    started = []

    async def blocked_handler(**_kwargs):
        started.append(True)
        await asyncio.Event().wait()

    monkeypatch.setattr(runner._cw, "handle_sync_job", blocked_handler)

    assert asyncio.run(runner.main(job_id=7, creator_id="creator-1", job_number=1)) is False
    assert started == [True]
    assert "inspect its processing state" in caplog.text


def test_partial_core_write_is_counted_separately(monkeypatch):
    import worker.creator_worker as creator_worker

    monkeypatch.setattr(creator_worker, "supabase_client", MagicMock())
    monkeypatch.setattr(creator_worker, "mark_creator_sync_processing", lambda _job_id: True)
    monkeypatch.setattr(creator_worker, "mark_creator_sync_completed", lambda _job_id: True)
    monkeypatch.setattr(
        creator_worker,
        "_fetch_creator_state",
        lambda _creator_id: {"channel_id": "UCcreator", "primary_category": "Music"},
    )
    monkeypatch.setattr(
        creator_worker,
        "_fetch_channel_data",
        AsyncMock(
            return_value={
                "channel_name": "Creator",
                "current_subscribers": 100,
                "current_view_count": 1000,
                "current_video_count": 10,
            }
        ),
    )
    monkeypatch.setattr(
        creator_worker,
        "_fetch_recent_video_intelligence",
        AsyncMock(return_value=creator_worker._empty_recent_video_intelligence_success()),
    )
    monkeypatch.setattr(creator_worker, "_recent_video_snapshot_enabled", lambda _id: False)
    monkeypatch.setattr(
        creator_worker.schema_detector, "filter_payload", lambda payload: (payload, [])
    )
    monkeypatch.setattr(
        creator_worker.ContactExtractorService, "build_db_update_payload", lambda _payload: {}
    )
    update = MagicMock(side_effect=[RuntimeError("full write failed"), SimpleNamespace(data=[{}])])
    monkeypatch.setattr(creator_worker, "_update_creator_snapshot", update)
    monkeypatch.setattr(creator_worker.metrics, "syncs_processed", 0)
    monkeypatch.setattr(creator_worker.metrics, "syncs_partial", 0)

    assert asyncio.run(creator_worker.handle_sync_job(7, "creator-1")) is True
    assert creator_worker.metrics.syncs_processed == 1
    assert creator_worker.metrics.syncs_partial == 1
    assert update.call_args_list[1].args[1]["sync_status"] == "synced_partial"


@pytest.mark.parametrize("full_update_failed", [False, True])
def test_unwritten_core_snapshot_is_not_counted_as_partial(monkeypatch, full_update_failed):
    import worker.creator_worker as creator_worker

    monkeypatch.setattr(creator_worker, "supabase_client", MagicMock())
    monkeypatch.setattr(creator_worker, "mark_creator_sync_processing", lambda _job_id: True)
    monkeypatch.setattr(creator_worker, "mark_creator_sync_completed", lambda _job_id: True)
    monkeypatch.setattr(
        creator_worker,
        "_fetch_creator_state",
        lambda _creator_id: {"channel_id": "UCcreator", "primary_category": "Music"},
    )
    monkeypatch.setattr(
        creator_worker,
        "_fetch_channel_data",
        AsyncMock(
            return_value={
                "channel_name": "Creator",
                "current_subscribers": 100,
                "current_view_count": 1000,
                "current_video_count": 10,
            }
        ),
    )
    monkeypatch.setattr(
        creator_worker,
        "_fetch_recent_video_intelligence",
        AsyncMock(return_value=creator_worker._empty_recent_video_intelligence_success()),
    )
    monkeypatch.setattr(creator_worker, "_recent_video_snapshot_enabled", lambda _id: False)
    monkeypatch.setattr(
        creator_worker.schema_detector, "filter_payload", lambda payload: (payload, [])
    )
    monkeypatch.setattr(
        creator_worker.ContactExtractorService, "build_db_update_payload", lambda _payload: {}
    )
    update = MagicMock(return_value=SimpleNamespace(data=[]))
    if full_update_failed:
        update.side_effect = [RuntimeError("full write failed"), SimpleNamespace(data=[])]
    monkeypatch.setattr(creator_worker, "_update_creator_snapshot", update)
    monkeypatch.setattr(creator_worker.metrics, "syncs_not_written", 0)
    monkeypatch.setattr(creator_worker.metrics, "syncs_partial", 0)

    assert asyncio.run(creator_worker.handle_sync_job(7, "creator-1")) is True
    assert creator_worker.metrics.syncs_not_written == 1
    assert creator_worker.metrics.syncs_partial == 0


def test_creator_snapshot_update_rejects_older_syncs(monkeypatch):
    import worker.creator_worker as creator_worker

    query = MagicMock()
    query.update.return_value = query
    query.eq.return_value = query
    query.or_.return_value = query
    query.execute.return_value = SimpleNamespace(data=[])
    client = MagicMock()
    client.table.return_value = query
    monkeypatch.setattr(creator_worker, "supabase_client", client)
    snapshot_started_at = datetime(2026, 10, 23, tzinfo=timezone.utc)

    creator_worker._update_creator_snapshot(
        "creator-1", {"current_view_count": 10}, snapshot_started_at
    )

    query.update.assert_called_once_with({"current_view_count": 10}, returning="representation")
    query.eq.assert_called_once_with("id", "creator-1")
    query.or_.assert_called_once_with(
        "last_synced_at.is.null,last_synced_at.lt.2026-10-23T00:00:00+00:00"
    )
    query.select.assert_not_called()
    query.execute.assert_called_once_with()


def test_creator_snapshot_update_strips_nul_characters_from_nested_text(monkeypatch):
    import worker.creator_worker as creator_worker

    query = MagicMock()
    query.update.return_value = query
    query.eq.return_value = query
    query.or_.return_value = query
    query.execute.return_value = SimpleNamespace(data=[{}])
    client = MagicMock()
    client.table.return_value = query
    monkeypatch.setattr(creator_worker, "supabase_client", client)
    payload = {
        "channel_name": "A\x00B",
        "recent_upload": {"title": "C\x00D"},
        "recent_videos": [{"title": "E\x00F"}],
    }

    creator_worker._update_creator_snapshot(
        "creator-1", payload, datetime(2026, 10, 23, tzinfo=timezone.utc)
    )

    query.update.assert_called_once_with(
        {
            "channel_name": "AB",
            "recent_upload": {"title": "CD"},
            "recent_videos": [{"title": "EF"}],
        },
        returning="representation",
    )
    assert payload["channel_name"] == "A\x00B"


def test_creator_snapshot_update_bounds_metrics_to_database_column_capacity(monkeypatch):
    import worker.creator_worker as creator_worker

    query = MagicMock()
    query.update.return_value = query
    query.eq.return_value = query
    query.or_.return_value = query
    query.execute.return_value = SimpleNamespace(data=[{}])
    client = MagicMock()
    client.table.return_value = query
    monkeypatch.setattr(creator_worker, "supabase_client", client)
    payload = {
        "engagement_score": 1200.0,
        "avg_views_10": 3_798_861_828,
        "avg_likes_10": 3_000_000_000,
        "avg_comments_10": 2_500_000_000,
    }

    creator_worker._update_creator_snapshot(
        "creator-1", payload, datetime(2026, 10, 23, tzinfo=timezone.utc)
    )

    query.update.assert_called_once_with(
        {
            "engagement_score": 999.99,
            "avg_views_10": 2_147_483_647,
            "avg_likes_10": 2_147_483_647,
            "avg_comments_10": 2_147_483_647,
        },
        returning="representation",
    )
    assert payload["engagement_score"] == 1200.0


def test_sync_job_stops_when_another_worker_claimed_it(monkeypatch):
    import worker.creator_worker as creator_worker

    client = MagicMock()
    monkeypatch.setattr(creator_worker, "supabase_client", client)
    monkeypatch.setattr(creator_worker, "mark_creator_sync_processing", lambda job_id: False)

    result = asyncio.run(creator_worker.handle_sync_job(7, "creator-1"))

    assert result is False
    client.table.assert_not_called()


@pytest.mark.parametrize("exhausted", [False, True])
@pytest.mark.parametrize("failure_kind", ["missing", "http_error"])
def test_channel_fetch_failure_preserves_creator_and_uses_bounded_retries(
    monkeypatch, exhausted, failure_kind
):
    from googleapiclient.errors import HttpError

    import worker.creator_worker as creator_worker

    retry_count = creator_worker.MAX_RETRY_ATTEMPTS if exhausted else 0
    query = MagicMock()
    query.select.return_value = query
    query.eq.return_value = query
    query.update.return_value = query
    query.execute.return_value = SimpleNamespace(data=[{"retry_count": retry_count}])
    client = MagicMock()
    client.table.return_value = query
    channel_id = "UC" + "A" * 22
    if failure_kind == "missing":
        failure = creator_worker.ChannelNotFoundException(channel_id)
    else:
        failure = HttpError(SimpleNamespace(status=403, reason="Forbidden"), b"{}")
    mark_failed = MagicMock(return_value=True)
    monkeypatch.setattr(creator_worker, "supabase_client", client)
    monkeypatch.setattr(creator_worker, "mark_creator_sync_processing", lambda job_id: True)
    monkeypatch.setattr(
        creator_worker, "_fetch_creator_state", lambda creator_id: {"channel_id": channel_id}
    )
    monkeypatch.setattr(creator_worker, "_fetch_channel_data", AsyncMock(side_effect=failure))
    monkeypatch.setattr(creator_worker, "mark_creator_sync_failed", mark_failed)

    assert asyncio.run(creator_worker.handle_sync_job(7, "creator-1")) is False

    assert client.table.call_count == (1 if exhausted else 2)
    assert all(
        call.args == (creator_worker.CREATOR_SYNC_JOBS_TABLE,)
        for call in client.table.call_args_list
    )
    query.delete.assert_not_called()
    if exhausted:
        mark_failed.assert_called_once_with(7, str(failure))
        query.update.assert_not_called()
    else:
        mark_failed.assert_not_called()
        payload = query.update.call_args.args[0]
        assert payload["status"] == "pending"
        assert payload["retry_count"] == 1
        assert payload["retry_at"] == payload["next_retry_at"]
        assert payload["error_message"] == str(failure)


@pytest.mark.parametrize(
    (
        "fresh_subscribers",
        "fresh_views",
        "fresh_videos",
        "hidden_subscriber_count",
        "valid_stats",
    ),
    [
        (1200, 25_000, 115, False, True),
        (0, 25_000, 115, False, True),
        (0, 25_000, 115, True, True),
        (0, 0, 0, False, False),
        (0, 0, 0, True, True),
    ],
)
@pytest.mark.parametrize("snapshot_enabled", [False, True])
@pytest.mark.parametrize("enrolled", [False, True])
@pytest.mark.parametrize("source", [None, "video_snapshot_refresh"])
@pytest.mark.parametrize("fetch_succeeded", [False, True])
def test_sync_rollover_stores_fresh_counts_only_for_valid_stats(
    monkeypatch,
    fresh_subscribers,
    fresh_views,
    fresh_videos,
    hidden_subscriber_count,
    valid_stats,
    snapshot_enabled,
    enrolled,
    source,
    fetch_succeeded,
):
    import worker.creator_worker as creator_worker

    old_snapshot_at = datetime.now(timezone.utc) - timedelta(days=35)
    expected_window_days = (datetime.now(timezone.utc) - old_snapshot_at).total_seconds() / 86400
    creator = {
        "channel_id": "UCcreator",
        "channel_name": "Creator",
        "primary_category": "Music",
        "current_subscribers": 1100,
        "current_view_count": 20_000,
        "current_video_count": 110,
        "prev_subscribers": 1000,
        "prev_view_count": 10_000,
        "prev_video_count": 100,
        "prev_snapshot_at": old_snapshot_at.isoformat(),
        "recent_upload": {"published_at": "2026-10-20T12:00:00Z"},
        "avg_days_between_uploads": 4.25,
        "recent_videos_requested_at": "2026-11-06T00:00:00Z" if enrolled else None,
    }
    query = MagicMock()
    query.select.return_value = query
    query.eq.return_value = query
    selected_columns = []
    query.select.side_effect = lambda columns: selected_columns.append(columns) or query
    query.execute.side_effect = lambda: SimpleNamespace(
        data=[
            {key: value for key, value in creator.items() if key in selected_columns[-1].split(",")}
        ]
    )
    client = MagicMock()
    client.table.return_value = query
    monkeypatch.setattr(creator_worker, "supabase_client", client)
    monkeypatch.setattr(creator_worker.metrics, "video_intelligence_fetch_errors", 0)
    monkeypatch.setattr(creator_worker, "mark_creator_sync_processing", lambda _job_id: True)
    monkeypatch.setattr(creator_worker, "mark_creator_sync_completed", lambda _job_id: True)
    monkeypatch.setattr(creator_worker, "_needs_category_fetch", lambda _category: False)
    monkeypatch.setattr(
        creator_worker, "_recent_video_snapshot_enabled", lambda _: snapshot_enabled
    )
    monkeypatch.setattr(
        creator_worker.schema_detector,
        "available_columns",
        {
            "recent_videos",
            "recent_videos_fetched_at",
            "recent_videos_requested_at",
            "recent_upload",
            "avg_days_between_uploads",
        },
    )
    query.update.side_effect = RuntimeError("Optional snapshot update denied")
    snapshot_write = MagicMock(wraps=creator_worker._persist_recent_video_snapshot)
    monkeypatch.setattr(creator_worker, "_persist_recent_video_snapshot", snapshot_write)
    failed_jobs = []
    snapshot_failure_calls = []
    monkeypatch.setattr(
        creator_worker,
        "mark_creator_sync_failed",
        lambda job_id, reason: failed_jobs.append((job_id, reason)) or True,
    )
    monkeypatch.setattr(
        creator_worker,
        "_record_video_snapshot_refresh_failure",
        lambda job_id, job_source: snapshot_failure_calls.append((job_id, job_source)),
    )

    async def _fetch_channel_data(_channel_id):
        return {
            "channel_name": "Creator",
            "current_subscribers": fresh_subscribers,
            "current_view_count": fresh_views,
            "current_video_count": fresh_videos,
            "hidden_subscriber_count": hidden_subscriber_count,
            "topic_categories": [],
            "channel_age_days": 900,
        }

    fetch_options = {}

    async def _fetch_recent_video_intelligence(*_args, **_kwargs):
        fetch_options.update(_kwargs)
        result = (
            creator_worker._empty_recent_video_intelligence_success()
            if fetch_succeeded
            else creator_worker._empty_recent_video_intelligence()
        )
        result["recent_video_sample_size"] = 1
        result["recent_videos"] = []
        result["recent_uploads_90d_count"] = 2
        result["recent_uploads_90d_checked_at"] = "2026-12-03T00:00:00+00:00"
        return result

    monkeypatch.setattr(creator_worker, "_fetch_channel_data", _fetch_channel_data)
    monkeypatch.setattr(
        creator_worker,
        "_fetch_recent_video_intelligence",
        _fetch_recent_video_intelligence,
    )
    monkeypatch.setattr(creator_worker, "_compute_quality_grade", lambda *_args: "A")
    monkeypatch.setattr(
        creator_worker.ContactExtractorService,
        "build_db_update_payload",
        lambda _payload: {},
    )
    monkeypatch.setattr(
        creator_worker.schema_detector, "filter_payload", lambda payload: (payload, [])
    )
    captured = {}

    def _capture_snapshot(_creator_id, payload, _snapshot_started_at):
        captured.update(payload)
        return SimpleNamespace(data=[{"id": _creator_id}])

    monkeypatch.setattr(creator_worker, "_update_creator_snapshot", _capture_snapshot)
    monkeypatch.setattr(
        creator_worker,
        "build_monetization_checker_cache",
        lambda snapshot: {
            "version": 1,
            "signals": {"channel_id": snapshot["channel_id"]},
        },
    )

    result = asyncio.run(creator_worker.handle_sync_job(7, "creator-1", source=source))

    assert creator_worker.metrics.video_intelligence_fetch_errors == int(not fetch_succeeded)
    assert fetch_options.get("include_snapshot", False) is (snapshot_enabled or enrolled)
    assert snapshot_write.call_count == int(snapshot_enabled or enrolled)
    assert query.update.call_count == int((snapshot_enabled or enrolled) and fetch_succeeded)
    assert snapshot_failure_calls == (
        [(7, "video_snapshot_refresh")]
        if source == "video_snapshot_refresh" and (snapshot_enabled or enrolled)
        else []
    )
    if enrolled:
        assert snapshot_write.call_args.kwargs == {"enrolled": True}
    if valid_stats:
        assert result is True
        if hidden_subscriber_count:
            assert captured["current_subscribers"] == creator["current_subscribers"]
            assert captured["subscribers_change_30d"] is None
            assert captured["completed_growth_baseline_subscribers"] is None
            assert captured["completed_subscribers_change_30d"] is None
            assert captured["completed_growth_window_days"] is None
            assert not any(
                field in captured
                for field in (
                    "prev_subscribers",
                    "prev_view_count",
                    "prev_video_count",
                    "prev_snapshot_at",
                )
            )
        else:
            assert captured["subscribers_change_30d"] == fresh_subscribers - 1000
            assert captured["completed_growth_baseline_subscribers"] == 1000
            assert captured["completed_subscribers_change_30d"] == fresh_subscribers - 1000
            assert abs(captured["completed_growth_window_days"] - expected_window_days) < 0.02
        assert captured["views_change_30d"] == fresh_views - 10_000
        assert captured["videos_change_30d"] == fresh_videos - 100
        assert captured["hidden_subscriber_count"] is hidden_subscriber_count
        assert captured["recent_uploads_90d_count"] == 2
        assert captured["recent_uploads_90d_checked_at"] == "2026-12-03T00:00:00+00:00"
        assert "monetization_checker_cache" in captured
        assert captured["monetization_checker_cache"]["version"] == 1
        assert captured["monetization_checker_cache"]["signals"]["channel_id"] == "UCcreator"
        if not hidden_subscriber_count:
            assert (
                captured["prev_subscribers"] == captured["current_subscribers"] == fresh_subscribers
            )
            assert captured["prev_view_count"] == captured["current_view_count"] == fresh_views
            assert captured["prev_video_count"] == captured["current_video_count"] == fresh_videos
        else:
            assert captured["current_view_count"] == fresh_views
            assert captured["current_video_count"] == fresh_videos
        if fetch_succeeded:
            assert captured["recent_upload"] == creator["recent_upload"]
            assert captured["avg_days_between_uploads"] == 4.25
        else:
            assert "recent_upload" not in captured
            assert "avg_days_between_uploads" not in captured
            assert "outlier_videos" not in captured
            assert "engagement_score" not in captured
        assert not failed_jobs
    else:
        assert result is False
        assert not any(
            field in captured
            for field in (
                "completed_growth_baseline_subscribers",
                "completed_subscribers_change_30d",
                "completed_growth_window_days",
            )
        )
        assert not any(
            field in captured
            for field in (
                "prev_subscribers",
                "prev_view_count",
                "prev_video_count",
                "prev_snapshot_at",
            )
        )
        assert failed_jobs and failed_jobs[0][0] == 7


def test_creator_state_read_retries_without_optional_columns_after_schema_cache_error(monkeypatch):
    import worker.creator_worker as creator_worker

    class _MissingOptionalColumnError(Exception):
        code = "PGRST204"

    query = MagicMock()
    query.select.return_value = query
    query.eq.return_value = query
    query.execute.side_effect = [
        _MissingOptionalColumnError("recent_upload missing from schema cache"),
        SimpleNamespace(
            data=[
                {
                    "channel_id": "UCcreator",
                    "avg_days_between_uploads": 4.25,
                    "recent_videos_requested_at": "2026-11-06T00:00:00Z",
                }
            ]
        ),
    ]
    client = MagicMock()
    client.table.return_value = query
    monkeypatch.setattr(creator_worker, "supabase_client", client)
    monkeypatch.setattr(
        creator_worker.schema_detector,
        "available_columns",
        set(creator_worker._CREATOR_STATE_REQUIRED_COLUMNS)
        | set(creator_worker._CREATOR_STATE_OPTIONAL_COLUMNS),
    )

    result = creator_worker._fetch_creator_state("creator-1")

    assert result["channel_id"] == "UCcreator"
    assert result["_snapshot_enrollment_known"] is True
    assert result["_snapshot_enrolled"] is True
    assert result["avg_days_between_uploads"] == 4.25
    assert result["recent_videos_requested_at"] == "2026-11-06T00:00:00Z"
    selected_columns = [call.args[0] for call in query.select.call_args_list]
    assert "recent_upload" in selected_columns[0]
    assert "avg_days_between_uploads" in selected_columns[0]
    assert "recent_upload" not in selected_columns[1]
    assert "avg_days_between_uploads" in selected_columns[1]
    assert "recent_videos_requested_at" in selected_columns[1]


def test_creator_state_read_preserves_enrollment_when_postgrest_cache_lags(monkeypatch):
    import worker.creator_worker as creator_worker

    class _MissingOptionalColumnError(Exception):
        code = "PGRST204"

    query = MagicMock()
    query.select.return_value = query
    query.eq.return_value = query
    query.execute.side_effect = [
        _MissingOptionalColumnError("recent_videos_requested_at missing from schema cache"),
        SimpleNamespace(data=[{"channel_id": "UCcreator"}]),
    ]
    client = MagicMock()
    client.table.return_value = query
    client.rpc.return_value.execute.return_value = SimpleNamespace(data=True)
    monkeypatch.setattr(creator_worker, "supabase_client", client)
    monkeypatch.setattr(
        creator_worker.schema_detector,
        "available_columns",
        set(creator_worker._CREATOR_STATE_REQUIRED_COLUMNS)
        | set(creator_worker._CREATOR_STATE_OPTIONAL_COLUMNS),
    )

    result = creator_worker._fetch_creator_state("creator-1")

    assert result["_snapshot_enrollment_known"] is True
    assert result["_snapshot_enrolled"] is True
    client.rpc.assert_called_once_with(
        "creator_video_snapshot_is_enrolled",
        {"p_creator_id": "creator-1"},
    )
    selected_columns = [call.args[0] for call in query.select.call_args_list]
    assert "recent_upload" in selected_columns[1]
    assert "avg_days_between_uploads" in selected_columns[1]
    assert "recent_videos_requested_at" not in selected_columns[1]


def test_creator_state_read_omits_optional_columns_when_schema_lacks_them(monkeypatch):
    import worker.creator_worker as creator_worker

    query = MagicMock()
    query.select.return_value = query
    query.eq.return_value = query
    query.execute.return_value = SimpleNamespace(
        data=[
            {
                "channel_id": "UCcreator",
                "recent_videos_requested_at": "2026-11-06T00:00:00Z",
            }
        ]
    )
    client = MagicMock()
    client.table.return_value = query
    monkeypatch.setattr(creator_worker, "supabase_client", client)
    monkeypatch.setattr(
        creator_worker.schema_detector,
        "available_columns",
        set(creator_worker._CREATOR_STATE_REQUIRED_COLUMNS),
    )

    result = creator_worker._fetch_creator_state("creator-1")

    assert result["channel_id"] == "UCcreator"
    assert result["_snapshot_enrollment_known"] is True
    assert result["_snapshot_enrolled"] is True
    selected_columns = query.select.call_args.args[0]
    assert "recent_videos_requested_at" in selected_columns
    assert "recent_upload" not in selected_columns
    assert "avg_days_between_uploads" not in selected_columns
