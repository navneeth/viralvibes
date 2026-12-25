import asyncio
import os
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from httpx import ReadTimeout

import kaggle_worker
import worker.creator_worker as creator_worker


CREATOR_ID = "6488b4d0-96e9-4cb3-b7da-36cc086f8e75"


@pytest.mark.parametrize(
    "configured, expected",
    [
        (None, "80.0"),
        ("45", "45.0"),
        ("86", "80.0"),
        ("120", "80.0"),
        ("invalid", "80.0"),
        ("0.1", "80.0"),
        ("nan", "80.0"),
    ],
)
def test_kaggle_supabase_timeout_has_default_and_override(monkeypatch, configured, expected):
    if configured is None:
        monkeypatch.delenv("SUPABASE_TIMEOUT_S", raising=False)
    else:
        monkeypatch.setenv("SUPABASE_TIMEOUT_S", configured)

    kaggle_worker._configure_kaggle_supabase_timeout()

    assert os.environ["SUPABASE_TIMEOUT_S"] == expected


def test_kaggle_timeout_updates_already_imported_db_and_clients(monkeypatch):
    db_session = SimpleNamespace(timeout=10)
    worker_session = SimpleNamespace(timeout=10)
    db_client = SimpleNamespace(postgrest=SimpleNamespace(session=db_session))
    worker_client = SimpleNamespace(postgrest=SimpleNamespace(session=worker_session))
    db_module = SimpleNamespace(_SUPABASE_TIMEOUT_S=10, supabase_client=db_client)
    worker_module = SimpleNamespace(supabase_client=worker_client)
    monkeypatch.setitem(sys.modules, "db", db_module)
    monkeypatch.setitem(sys.modules, "worker.creator_worker", worker_module)
    monkeypatch.setenv("SUPABASE_TIMEOUT_S", "60")

    kaggle_worker._configure_kaggle_supabase_timeout()

    assert db_module._SUPABASE_TIMEOUT_S == 60
    assert db_session.timeout == 60
    assert worker_session.timeout == 60


def test_kaggle_bootstrap_loads_timeout_secret_before_default(monkeypatch):
    class FakeSecretsClient:
        def get_secret(self, name):
            if name == "SUPABASE_TIMEOUT_S":
                return "55"
            raise KeyError(name)

    monkeypatch.setitem(
        sys.modules,
        "kaggle_secrets",
        SimpleNamespace(UserSecretsClient=FakeSecretsClient),
    )
    monkeypatch.setitem(
        sys.modules,
        "secrets_loader",
        SimpleNamespace(mark_secrets_loaded=MagicMock()),
    )
    monkeypatch.setenv("NEXT_PUBLIC_SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setenv("SUPABASE_SERVICE_KEY", "service-key")
    monkeypatch.setenv("YOUTUBE_API_KEY", "youtube-key")
    monkeypatch.delenv("SUPABASE_TIMEOUT_S", raising=False)

    kaggle_worker._bootstrap_kaggle_secrets()
    kaggle_worker._configure_kaggle_supabase_timeout()

    assert os.environ["SUPABASE_TIMEOUT_S"] == "55.0"


def test_kaggle_bootstrap_uses_default_when_timeout_secret_is_missing(monkeypatch):
    class FakeSecretsClient:
        def get_secret(self, name):
            if name == "SUPABASE_TIMEOUT_S":
                raise RuntimeError(
                    "BackendError: No user secrets exist for kernel id 1 "
                    "and label SUPABASE_TIMEOUT_S."
                )
            raise KeyError(name)

    monkeypatch.setitem(
        sys.modules,
        "kaggle_secrets",
        SimpleNamespace(UserSecretsClient=FakeSecretsClient),
    )
    monkeypatch.setitem(
        sys.modules,
        "secrets_loader",
        SimpleNamespace(mark_secrets_loaded=MagicMock()),
    )
    monkeypatch.setenv("NEXT_PUBLIC_SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setenv("SUPABASE_SERVICE_KEY", "service-key")
    monkeypatch.setenv("YOUTUBE_API_KEY", "youtube-key")
    monkeypatch.delenv("SUPABASE_TIMEOUT_S", raising=False)

    kaggle_worker._bootstrap_kaggle_secrets()
    kaggle_worker._configure_kaggle_supabase_timeout()

    assert os.environ["SUPABASE_TIMEOUT_S"] == "80.0"


def test_kaggle_bootstrap_reraises_timeout_secret_service_errors(monkeypatch):
    class FakeSecretsClient:
        def get_secret(self, name):
            if name == "SUPABASE_TIMEOUT_S":
                raise RuntimeError("BackendError: service unavailable")
            raise KeyError(name)

    monkeypatch.setitem(
        sys.modules,
        "kaggle_secrets",
        SimpleNamespace(UserSecretsClient=FakeSecretsClient),
    )
    monkeypatch.setitem(
        sys.modules,
        "secrets_loader",
        SimpleNamespace(mark_secrets_loaded=MagicMock()),
    )
    monkeypatch.setenv("NEXT_PUBLIC_SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setenv("SUPABASE_SERVICE_KEY", "service-key")
    monkeypatch.setenv("YOUTUBE_API_KEY", "youtube-key")
    monkeypatch.delenv("SUPABASE_TIMEOUT_S", raising=False)

    with pytest.raises(RuntimeError, match="service unavailable"):
        kaggle_worker._bootstrap_kaggle_secrets()


@pytest.fixture
def pilot_client(monkeypatch):
    client = MagicMock()
    client.rpc.return_value.execute.return_value = SimpleNamespace(data=[])
    monkeypatch.setattr(creator_worker, "supabase_client", client)
    monkeypatch.setattr(kaggle_worker, "init", AsyncMock())
    monkeypatch.setattr(
        kaggle_worker,
        "_fetch_creator_sync_health",
        lambda client: {"ready_jobs": 0, "retry_delayed_jobs": 0, "processing_jobs": 0},
    )
    return client


def _fake_pool(monkeypatch):
    pool = SimpleNamespace(
        slots=[object()],
        all_exhausted_event=SimpleNamespace(is_set=lambda: False),
        current_resolver=lambda: object(),
        summary=lambda: "pilot",
        record_job=MagicMock(),
        _index=0,
        current_slot=SimpleNamespace(jobs_processed=0, api_key="test-key"),
        mark_exhausted_and_rotate=MagicMock(return_value=False),
    )
    monkeypatch.setattr(kaggle_worker.KeyPool, "from_env", lambda: pool)
    monkeypatch.setattr(kaggle_worker.stop_event, "is_set", lambda: False)
    monkeypatch.setattr(kaggle_worker, "_display_final_report", lambda *args: None)
    return pool


def test_kaggle_dispatches_resolve_and_add_jobs_without_creator_id(monkeypatch, pilot_client):
    pool = _fake_pool(monkeypatch)
    fetch = MagicMock(
        side_effect=[
            [{"id": 17, "job_type": "resolve_and_add", "creator_id": None, "input_query": "@test"}],
            [],
        ]
    )
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", fetch)
    resolve = AsyncMock(return_value=True)
    sync = AsyncMock(return_value=True)
    monkeypatch.setattr(creator_worker, "handle_resolve_and_add_job", resolve)
    monkeypatch.setattr(kaggle_worker, "handle_sync_job", sync)
    monkeypatch.setattr("db.refresh_creator_sync_coverage", MagicMock())

    asyncio.run(kaggle_worker.run(max_jobs=1, max_empty_polls=1))

    resolve.assert_awaited_once_with(job_id=17, input_query="@test", job_number=1)
    sync.assert_not_awaited()
    pool.record_job.assert_called_once_with()


def test_kaggle_passes_snapshot_job_source_to_handler(monkeypatch, pilot_client):
    _fake_pool(monkeypatch)
    monkeypatch.setattr(
        kaggle_worker,
        "_fetch_pending_jobs",
        MagicMock(
            return_value=[{"id": 17, "creator_id": CREATOR_ID, "source": "video_snapshot_refresh"}]
        ),
    )
    sync = AsyncMock(return_value=True)
    monkeypatch.setattr(kaggle_worker, "handle_sync_job", sync)
    monkeypatch.setattr("db.refresh_creator_sync_coverage", MagicMock())

    asyncio.run(kaggle_worker.run(max_jobs=1, max_empty_polls=1))

    assert sync.await_args.kwargs["source"] == "video_snapshot_refresh"


def test_availability_doctor_is_opt_in_after_empty_polls(monkeypatch, pilot_client):
    import worker.creator_availability as doctor

    _fake_pool(monkeypatch)
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", MagicMock(return_value=[]))
    check = AsyncMock(return_value=[])
    monkeypatch.setattr(doctor, "check_candidates", check)
    asyncio.run(kaggle_worker.run(max_empty_polls=1))
    check.assert_not_awaited()

    asyncio.run(kaggle_worker.run(max_empty_polls=1, availability_doctor=True))
    check.assert_awaited_once_with(
        pilot_client, creator_worker.youtube_resolver, apply=True, after_drain=True
    )


def test_pilot_defaults_to_dry_run_after_normal_queue_drains(monkeypatch, pilot_client):
    _fake_pool(monkeypatch)
    events = []

    def enqueue_rpc(name, params):
        events.append(("enqueue", name, params))
        return SimpleNamespace(execute=lambda: SimpleNamespace(data=[{"creator_id": CREATOR_ID}]))

    pilot_client.rpc.side_effect = enqueue_rpc
    fetch = MagicMock(side_effect=lambda **kwargs: events.append(("fetch", kwargs)) or [])
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", fetch)

    asyncio.run(kaggle_worker.run(max_empty_polls=1, refresh_creator_ids=[CREATOR_ID]))

    assert events[0] == ("fetch", {"batch_size": 1, "raise_on_error": True})
    assert events[1] == (
        "enqueue",
        "enqueue_unknown_activity_refreshes",
        {"p_creator_ids": [CREATOR_ID], "p_dry_run": True, "p_max_queue": 1000},
    )
    fetch.assert_called_once_with(batch_size=1, raise_on_error=True)
    kaggle_worker.init.assert_awaited_once_with()


def test_auto_pilot_defaults_to_dry_run_after_normal_queue_drains(monkeypatch, pilot_client):
    _fake_pool(monkeypatch)
    auto_id = "14076ba5-f130-4f86-9b53-ecf3b93ed077"
    events = []

    def enqueue_rpc(name, params):
        events.append(("rpc", name, params))
        return SimpleNamespace(
            execute=lambda: SimpleNamespace(
                data=[{"creator_id": auto_id, "current_subscribers": 149000000, "dry_run": True}]
            )
        )

    pilot_client.rpc.side_effect = enqueue_rpc

    def fetch(**kwargs):
        events.append(("fetch", kwargs))
        return []

    fetch_mock = MagicMock(side_effect=fetch)
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", fetch_mock)

    asyncio.run(kaggle_worker.run(max_empty_polls=1, refresh_auto=True))

    pilot_client.rpc.assert_called_once_with(
        "enqueue_unknown_activity_refresh_batch_after_drain",
        {"p_limit": 5, "p_dry_run": True, "p_max_queue": 1000},
    )
    assert events == [
        ("fetch", {"batch_size": 1, "raise_on_error": True}),
        (
            "rpc",
            "enqueue_unknown_activity_refresh_batch_after_drain",
            {"p_limit": 5, "p_dry_run": True, "p_max_queue": 1000},
        ),
    ]
    fetch_mock.assert_called_once_with(batch_size=1, raise_on_error=True)
    kaggle_worker.init.assert_awaited_once_with()


def test_auto_pilot_respects_remaining_budget_and_targets_returned_ids(monkeypatch, pilot_client):
    pool = _fake_pool(monkeypatch)
    auto_id = "14076ba5-f130-4f86-9b53-ecf3b93ed077"
    second_id = "1c540d99-99fc-447b-8ee0-5c2dee9006e7"
    pilot_client.rpc.return_value.execute.return_value = SimpleNamespace(
        data=[
            {"creator_id": auto_id, "current_subscribers": 149000000, "dry_run": False},
            {"creator_id": second_id, "current_subscribers": 137000000, "dry_run": False},
        ]
    )
    fetch = MagicMock(
        side_effect=[
            [{"id": 1, "creator_id": "regular-fifo-job"}],
            [],
            [{"id": 2, "creator_id": auto_id}],
            [{"id": 3, "creator_id": second_id}],
        ]
    )
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", fetch)
    handle = AsyncMock(return_value=True)
    monkeypatch.setattr(kaggle_worker, "handle_sync_job", handle)
    monkeypatch.setattr("db.refresh_creator_sync_coverage", MagicMock())

    asyncio.run(
        kaggle_worker.run(max_jobs=3, max_empty_polls=1, refresh_auto=True, refresh_dry_run=False)
    )

    pilot_client.rpc.assert_called_once_with(
        "enqueue_unknown_activity_refresh_batch_after_drain",
        {"p_limit": 2, "p_dry_run": False, "p_max_queue": 1000},
    )
    assert fetch.call_args_list[2].kwargs == {
        "batch_size": 1,
        "creator_ids": [auto_id, second_id],
        "source": "unknown_activity_refresh",
        "raise_on_error": True,
    }
    assert [call.kwargs["creator_id"] for call in handle.await_args_list] == [
        "regular-fifo-job",
        auto_id,
        second_id,
    ]
    assert pool.record_job.call_count == 3


def test_fetch_creator_sync_health_parses_single_row():
    client = MagicMock()
    client.rpc.return_value.execute.return_value = SimpleNamespace(
        data=[
            {
                "ready_jobs": 2,
                "retry_delayed_jobs": 3,
                "processing_jobs": 1,
                "coverage_sampled_at": None,
            }
        ]
    )

    assert kaggle_worker._fetch_creator_sync_health(client) == {
        "ready_jobs": 2,
        "retry_delayed_jobs": 3,
        "processing_jobs": 1,
    }
    client.rpc.assert_called_once_with("get_creator_sync_health_v2")


@pytest.mark.parametrize(
    "queue_health, expected_wait",
    [
        ({"ready_jobs": 1, "retry_delayed_jobs": 0, "processing_jobs": 0}, 30),
        ({"ready_jobs": 0, "retry_delayed_jobs": 1, "processing_jobs": 0}, 300),
        ({"ready_jobs": 0, "retry_delayed_jobs": 0, "processing_jobs": 1}, 30),
    ],
)
def test_auto_pilot_waits_for_queue_to_drain(
    monkeypatch, pilot_client, queue_health, expected_wait
):
    _fake_pool(monkeypatch)
    health = MagicMock(
        side_effect=[
            queue_health,
            {"ready_jobs": 0, "retry_delayed_jobs": 0, "processing_jobs": 0},
        ]
    )
    sleep = AsyncMock()
    monkeypatch.setattr(kaggle_worker, "_fetch_creator_sync_health", health)
    monkeypatch.setattr(kaggle_worker.asyncio, "sleep", sleep)
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", MagicMock(return_value=[]))

    asyncio.run(kaggle_worker.run(max_empty_polls=1, refresh_auto=True))

    assert health.call_count == 2
    sleep.assert_awaited_once_with(expected_wait)
    pilot_client.rpc.assert_called_once_with(
        "enqueue_unknown_activity_refresh_batch_after_drain",
        {"p_limit": 5, "p_dry_run": True, "p_max_queue": 1000},
    )


def test_auto_pilot_skips_when_queue_health_is_unavailable(monkeypatch, pilot_client):
    _fake_pool(monkeypatch)
    report = MagicMock()
    monkeypatch.setattr(kaggle_worker, "_display_final_report", report)
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", MagicMock(return_value=[]))
    monkeypatch.setattr(
        kaggle_worker,
        "_fetch_creator_sync_health",
        MagicMock(side_effect=RuntimeError("health RPC unavailable")),
    )

    asyncio.run(kaggle_worker.run(max_empty_polls=1, refresh_auto=True))

    pilot_client.rpc.assert_not_called()
    assert "Queue health unavailable" in report.call_args.args[4]


def test_auto_pilot_retries_when_guard_detects_new_queue_work(monkeypatch, pilot_client):
    _fake_pool(monkeypatch)
    regular_job = {"id": 71, "creator_id": CREATOR_ID}
    fetch = MagicMock(side_effect=[[], [regular_job], []])
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", fetch)
    monkeypatch.setattr(
        kaggle_worker,
        "_fetch_creator_sync_health",
        lambda client: {"ready_jobs": 0, "retry_delayed_jobs": 0, "processing_jobs": 0},
    )
    handle = AsyncMock(return_value=True)
    monkeypatch.setattr(kaggle_worker, "handle_sync_job", handle)
    monkeypatch.setattr("db.refresh_creator_sync_coverage", MagicMock())
    queue_changed_error = RuntimeError("Creator sync queue is not drained")
    queue_changed_error.code = kaggle_worker._AUTO_REFRESH_QUEUE_NOT_DRAINED_SQLSTATE
    pilot_client.rpc.return_value.execute.side_effect = [
        queue_changed_error,
        SimpleNamespace(data=[]),
    ]

    asyncio.run(kaggle_worker.run(max_empty_polls=1, refresh_auto=True))

    assert fetch.call_count == 3
    handle.assert_awaited_once_with(
        job_id=71,
        creator_id=CREATOR_ID,
        job_number=1,
        retry_count=0,
        source=None,
    )
    assert pilot_client.rpc.call_count == 2
    assert [call.args[0] for call in pilot_client.rpc.call_args_list] == [
        "enqueue_unknown_activity_refresh_batch_after_drain",
        "enqueue_unknown_activity_refresh_batch_after_drain",
    ]


def test_auto_pilot_skips_after_drain_wait_timeout(monkeypatch, pilot_client):
    _fake_pool(monkeypatch)
    report = MagicMock()
    sleep = AsyncMock()
    monkeypatch.setattr(kaggle_worker, "_display_final_report", report)
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", MagicMock(return_value=[]))
    monkeypatch.setattr(
        kaggle_worker,
        "_fetch_creator_sync_health",
        lambda client: {"ready_jobs": 1, "retry_delayed_jobs": 0, "processing_jobs": 0},
    )
    monkeypatch.setattr(kaggle_worker.asyncio, "sleep", sleep)
    monkeypatch.setattr(kaggle_worker, "_AUTO_REFRESH_DRAIN_WAIT_SECONDS", 0)

    asyncio.run(kaggle_worker.run(max_empty_polls=1, refresh_auto=True))

    pilot_client.rpc.assert_not_called()
    sleep.assert_not_awaited()
    assert "queue did not drain" in report.call_args.args[4]


def test_auto_and_explicit_pilot_modes_are_mutually_exclusive(pilot_client):
    with pytest.raises(ValueError, match="not both"):
        asyncio.run(
            kaggle_worker.run(
                refresh_creator_ids=[CREATOR_ID],
                refresh_auto=True,
            )
        )

    pilot_client.rpc.assert_not_called()


@pytest.mark.parametrize("mode", ["allowlist", "automatic"])
@pytest.mark.parametrize("dry_run", [True, False])
def test_pilot_rpc_timeout_preserves_regular_run_finalization(
    monkeypatch, pilot_client, caplog, dry_run, mode
):
    _fake_pool(monkeypatch)
    fetch = MagicMock(side_effect=[[{"id": 1, "creator_id": CREATOR_ID}], []])
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", fetch)
    handle = AsyncMock(return_value=True)
    monkeypatch.setattr(kaggle_worker, "handle_sync_job", handle)
    coverage = MagicMock()
    monkeypatch.setattr("db.refresh_creator_sync_coverage", coverage)
    report = MagicMock()
    monkeypatch.setattr(kaggle_worker, "_display_final_report", report)
    pilot_client.rpc.return_value.execute.side_effect = ReadTimeout("pilot read timed out")

    options = (
        {"refresh_auto": True} if mode == "automatic" else {"refresh_creator_ids": [CREATOR_ID]}
    )
    asyncio.run(
        kaggle_worker.run(
            max_jobs=3,
            max_empty_polls=1,
            refresh_dry_run=dry_run,
            **options,
        )
    )

    handle.assert_awaited_once()
    assert fetch.call_count == 2
    pilot_client.rpc.assert_called_once()
    pilot_client.rpc.return_value.execute.assert_called_once()
    coverage.assert_called_once()
    report.assert_called_once()
    assert report.call_args.args[0] == 1
    expected_mode = "automatic" if mode == "automatic" else "allowlist"
    assert f"Refresh pilot {expected_mode} RPC failed" in caplog.text
    assert ("Enqueue outcome is unknown" in caplog.text) is (not dry_run)


def test_apply_pilot_runs_after_normal_fifo_with_remaining_capacity(monkeypatch, pilot_client):
    pool = _fake_pool(monkeypatch)
    second_id = "14076ba5-f130-4f86-9b53-ecf3b93ed077"
    third_id = "1c540d99-99fc-447b-8ee0-5c2dee9006e7"
    events = []

    def enqueue_rpc(name, params):
        events.append(("enqueue", name, params))
        return SimpleNamespace(
            execute=lambda: SimpleNamespace(
                data=[{"creator_id": CREATOR_ID}, {"creator_id": second_id}]
            )
        )

    pilot_client.rpc.side_effect = enqueue_rpc
    fetch_results = [
        [{"id": 1, "creator_id": "regular-fifo-job"}],
        [],
        [{"id": 2, "creator_id": CREATOR_ID}],
        [{"id": 3, "creator_id": second_id}],
        [],
    ]

    def fetch(**kwargs):
        events.append(("fetch", kwargs))
        return fetch_results.pop(0)

    fetch_mock = MagicMock(side_effect=fetch)
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", fetch_mock)
    handle = AsyncMock(return_value=True)
    monkeypatch.setattr(kaggle_worker, "handle_sync_job", handle)
    coverage = MagicMock()
    views = MagicMock()
    monkeypatch.setattr("db.refresh_creator_sync_coverage", coverage)
    monkeypatch.setattr("db.refresh_hero_stats_cache", views)

    asyncio.run(
        kaggle_worker.run(
            max_jobs=3,
            max_empty_polls=1,
            refresh_creator_ids=[CREATOR_ID, second_id, third_id],
            refresh_dry_run=False,
        )
    )

    assert events[0] == ("fetch", {"batch_size": 1, "raise_on_error": True})
    assert events[1] == ("fetch", {"batch_size": 1, "raise_on_error": True})
    assert events[2] == (
        "enqueue",
        "enqueue_unknown_activity_refreshes",
        {
            "p_creator_ids": [CREATOR_ID, second_id],
            "p_dry_run": False,
            "p_max_queue": 1000,
        },
    )
    assert fetch_mock.call_args_list[2].kwargs == {
        "batch_size": 1,
        "creator_ids": [CREATOR_ID, second_id],
        "source": "unknown_activity_refresh",
        "raise_on_error": True,
    }
    assert [call.kwargs["creator_id"] for call in handle.await_args_list] == [
        "regular-fifo-job",
        CREATOR_ID,
        second_id,
    ]
    assert len(fetch_results) == 1  # max_jobs was reached before a final empty poll
    assert pool.record_job.call_count == 3
    coverage.assert_called_once()
    views.assert_not_called()


def test_apply_pilot_caps_processing_at_five_and_preserves_maintenance(monkeypatch, pilot_client):
    ids = [
        CREATOR_ID,
        "14076ba5-f130-4f86-9b53-ecf3b93ed077",
        "1c540d99-99fc-447b-8ee0-5c2dee9006e7",
        "4a9591a1-a84c-44d9-8b98-bbe0bc6ae963",
        "d899ca2d-e87e-4e7a-ad74-cbc1ceca0dc8",
    ]
    pool = _fake_pool(monkeypatch)
    pilot_client.rpc.return_value.execute.return_value = SimpleNamespace(
        data=[{"creator_id": creator_id} for creator_id in ids]
    )
    fetch = MagicMock(
        side_effect=[
            [],
            *[
                [{"id": index, "creator_id": creator_id}]
                for index, creator_id in enumerate(ids, start=1)
            ],
            [],
        ]
    )
    handle = AsyncMock(return_value=True)
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", fetch)
    monkeypatch.setattr(kaggle_worker, "handle_sync_job", handle)
    coverage = MagicMock()
    views = MagicMock()
    monkeypatch.setattr("db.refresh_creator_sync_coverage", coverage)
    monkeypatch.setattr("db.refresh_hero_stats_cache", views)

    asyncio.run(
        kaggle_worker.run(
            max_jobs=100,
            max_empty_polls=1,
            refresh_creator_ids=ids,
            refresh_dry_run=False,
        )
    )

    assert fetch.call_count == 7
    assert handle.await_count == pool.record_job.call_count == 5
    assert pilot_client.rpc.call_count == 1
    coverage.assert_called_once()
    views.assert_not_called()


@pytest.mark.parametrize("phase", ["normal", "pilot"])
def test_fetch_failure_retries_without_queue_phase_transition(monkeypatch, pilot_client, phase):
    _fake_pool(monkeypatch)
    monkeypatch.setattr(kaggle_worker.asyncio, "sleep", AsyncMock())
    monkeypatch.setattr("db.refresh_creator_sync_coverage", MagicMock())
    pilot_client.rpc.return_value.execute.return_value = SimpleNamespace(
        data=[{"creator_id": CREATOR_ID}]
    )
    job = {"id": 1, "creator_id": CREATOR_ID}
    results = (
        [RuntimeError("read failed"), [job]]
        if phase == "normal"
        else [[], RuntimeError("read failed"), [job]]
    )
    fetch = MagicMock(side_effect=results)
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", fetch)
    handle = AsyncMock(return_value=True)
    monkeypatch.setattr(kaggle_worker, "handle_sync_job", handle)

    asyncio.run(
        kaggle_worker.run(
            max_jobs=1,
            max_empty_polls=1,
            refresh_creator_ids=[CREATOR_ID],
            refresh_dry_run=False,
        )
    )

    handle.assert_awaited_once()
    assert pilot_client.rpc.call_count == (1 if phase == "pilot" else 0)
    assert fetch.call_count == len(results)
    kaggle_worker.asyncio.sleep.assert_awaited_once_with(30)
    assert all(call.kwargs["raise_on_error"] for call in fetch.call_args_list)


def test_repeated_fetch_failures_abort_without_enqueue(monkeypatch, pilot_client, caplog):
    _fake_pool(monkeypatch)
    monkeypatch.setattr(kaggle_worker.asyncio, "sleep", AsyncMock())
    fetch = MagicMock(side_effect=RuntimeError("database unavailable"))
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", fetch)

    asyncio.run(kaggle_worker.run(max_empty_polls=1, refresh_creator_ids=[CREATOR_ID]))

    pilot_client.rpc.assert_not_called()
    assert fetch.call_count == kaggle_worker._MAX_FETCH_FAILURES
    assert "not empty" in caplog.text


def test_fetch_error_breaks_consecutive_empty_polls(monkeypatch, pilot_client):
    _fake_pool(monkeypatch)
    monkeypatch.setattr(kaggle_worker.asyncio, "sleep", AsyncMock())
    fetch = MagicMock(side_effect=[[], RuntimeError("read failed"), [], []])
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", fetch)

    asyncio.run(kaggle_worker.run(max_empty_polls=2, refresh_creator_ids=[CREATOR_ID]))

    assert fetch.call_count == 4
    pilot_client.rpc.assert_called_once()


def test_pilot_does_not_return_to_general_fifo(monkeypatch, pilot_client):
    _fake_pool(monkeypatch)
    monkeypatch.setattr("db.refresh_creator_sync_coverage", MagicMock())
    pilot_client.rpc.return_value.execute.return_value = SimpleNamespace(
        data=[{"creator_id": CREATOR_ID}]
    )
    fetch = MagicMock(
        side_effect=[
            [],
            [{"id": 1, "creator_id": CREATOR_ID}],
            [],
        ]
    )
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", fetch)
    handle = AsyncMock(return_value=True)
    monkeypatch.setattr(kaggle_worker, "handle_sync_job", handle)

    asyncio.run(
        kaggle_worker.run(
            max_jobs=2,
            max_empty_polls=1,
            refresh_creator_ids=[CREATOR_ID],
            refresh_dry_run=False,
        )
    )

    handle.assert_awaited_once()
    assert all(
        call.kwargs["creator_ids"] == [CREATOR_ID]
        and call.kwargs["source"] == "unknown_activity_refresh"
        for call in fetch.call_args_list[1:]
    )
    assert fetch.call_count == 3
    pilot_client.rpc.assert_called_once()


def test_normal_run_preserves_fifo_and_maintenance(monkeypatch, pilot_client):
    _fake_pool(monkeypatch)
    fetch = MagicMock(side_effect=[[{"id": 1, "creator_id": CREATOR_ID}], []])
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", fetch)
    handle = AsyncMock(return_value=True)
    monkeypatch.setattr(kaggle_worker, "handle_sync_job", handle)
    coverage = MagicMock()
    monkeypatch.setattr("db.refresh_creator_sync_coverage", coverage)

    asyncio.run(kaggle_worker.run(max_jobs=2, max_empty_polls=1, refill_queue=False))

    handle.assert_awaited_once()
    coverage.assert_called_once()
    pilot_client.rpc.assert_not_called()
    assert fetch.call_count == 2
    assert all(
        call.kwargs == {"batch_size": 1, "raise_on_error": True} for call in fetch.call_args_list
    )


def test_normal_run_refills_ready_queue_with_remaining_budget(monkeypatch, pilot_client):
    _fake_pool(monkeypatch)
    fetch = MagicMock(
        side_effect=[
            [{"id": 1, "creator_id": CREATOR_ID}],
            [],
            [{"id": 2, "creator_id": CREATOR_ID}],
            [],
            [{"id": 3, "creator_id": CREATOR_ID}],
        ]
    )
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", fetch)
    handle = AsyncMock(return_value=True)
    monkeypatch.setattr(kaggle_worker, "handle_sync_job", handle)
    monkeypatch.setattr("db.refresh_creator_sync_coverage", MagicMock())
    pilot_client.rpc.return_value.execute.return_value = SimpleNamespace(
        data=[{"bucket": "3_stale", "selected": 1, "dry_run": False}]
    )

    asyncio.run(kaggle_worker.run(max_jobs=3, max_empty_polls=8))

    assert handle.await_count == 3
    assert [call.args for call in pilot_client.rpc.call_args_list] == [
        (
            "enqueue_creator_syncs",
            {"p_limit": 2, "p_min_subscribers": 10000, "p_max_queue": 10000, "p_dry_run": False},
        ),
        (
            "enqueue_creator_syncs",
            {"p_limit": 1, "p_min_subscribers": 10000, "p_max_queue": 10000, "p_dry_run": False},
        ),
    ]


@pytest.mark.parametrize("selected, expected_polls", [(0, 2), (1000, 3)])
def test_refill_is_bounded_and_not_repeated_without_ready_work(
    monkeypatch, pilot_client, selected, expected_polls
):
    _fake_pool(monkeypatch)
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", MagicMock(return_value=[]))
    sleep = AsyncMock()
    monkeypatch.setattr(kaggle_worker.asyncio, "sleep", sleep)
    pilot_client.rpc.return_value.execute.return_value = SimpleNamespace(
        data=[{"bucket": "3_stale", "selected": selected, "dry_run": False}]
    )

    asyncio.run(kaggle_worker.run(max_jobs=6000, max_empty_polls=2))

    pilot_client.rpc.assert_called_once_with(
        "enqueue_creator_syncs",
        {"p_limit": 1000, "p_min_subscribers": 10000, "p_max_queue": 10000, "p_dry_run": False},
    )
    assert kaggle_worker._fetch_pending_jobs.call_count == expected_polls


@pytest.mark.parametrize(
    "response",
    [
        None,
        [{"selected": -1, "dry_run": False}],
        [{"selected": 1, "dry_run": True}],
        [{"selected": True, "dry_run": False}],
        [{"selected": 1001, "dry_run": False}],
    ],
)
def test_refill_rejects_invalid_enqueue_response(monkeypatch, pilot_client, response):
    _fake_pool(monkeypatch)
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", MagicMock(return_value=[]))
    report = MagicMock()
    monkeypatch.setattr(kaggle_worker, "_display_final_report", report)
    pilot_client.rpc.return_value.execute.return_value = SimpleNamespace(data=response)

    asyncio.run(kaggle_worker.run(max_empty_polls=1))

    pilot_client.rpc.assert_called_once()
    assert report.call_args.args[4] == "Queue refill failed; enqueue outcome may be unknown"


def test_refill_timeout_stops_without_retry_and_preserves_finalization(monkeypatch, pilot_client):
    _fake_pool(monkeypatch)
    monkeypatch.setattr(
        kaggle_worker,
        "_fetch_pending_jobs",
        MagicMock(side_effect=[[{"id": 1, "creator_id": CREATOR_ID}], []]),
    )
    monkeypatch.setattr(kaggle_worker, "handle_sync_job", AsyncMock(return_value=True))
    coverage = MagicMock()
    monkeypatch.setattr("db.refresh_creator_sync_coverage", coverage)
    report = MagicMock()
    monkeypatch.setattr(kaggle_worker, "_display_final_report", report)
    pilot_client.rpc.return_value.execute.side_effect = ReadTimeout("enqueue timed out")

    asyncio.run(kaggle_worker.run(max_jobs=3, max_empty_polls=1))

    pilot_client.rpc.return_value.execute.assert_called_once()
    coverage.assert_called_once()
    assert report.call_args.args[0] == 1
    assert report.call_args.args[4] == "Queue refill failed; enqueue outcome may be unknown"


def test_normal_run_reports_fetch_errors_instead_of_empty_queue(monkeypatch, pilot_client):
    _fake_pool(monkeypatch)
    sleep = AsyncMock()
    monkeypatch.setattr(kaggle_worker.asyncio, "sleep", sleep)
    query = MagicMock()
    for method in ("select", "eq", "or_", "order", "limit"):
        getattr(query, method).return_value = query
    query.execute.side_effect = RuntimeError("database unavailable")
    pilot_client.table.return_value = query
    report = MagicMock()
    monkeypatch.setattr(kaggle_worker, "_display_final_report", report)

    asyncio.run(kaggle_worker.run(max_empty_polls=1))

    assert query.execute.call_count == kaggle_worker._MAX_FETCH_FAILURES
    pilot_client.rpc.assert_not_called()
    assert sleep.await_count == kaggle_worker._MAX_FETCH_FAILURES - 1
    assert report.call_args.args[4] == "Queue reads failed"


def test_normal_run_does_not_enqueue_pilot(monkeypatch, pilot_client):
    _fake_pool(monkeypatch)

    asyncio.run(kaggle_worker.run(max_jobs=0))

    pilot_client.rpc.assert_not_called()
    kaggle_worker.init.assert_awaited_once_with()


def test_repeated_runs_report_only_current_outcomes_without_resetting_quota(
    monkeypatch, pilot_client
):
    _fake_pool(monkeypatch)
    for metric_name, value in {
        "syncs_processed": 100,
        "syncs_partial": 10,
        "syncs_not_written": 3,
        "resolves_processed": 4,
        "syncs_failed": 20,
        "api_errors": 5,
        "youtube_credits_used": 300,
        "video_intelligence_fetch_errors": 4,
        "video_snapshots_saved": 10,
        "video_snapshot_write_errors": 3,
        "video_snapshot_schema_skips": 2,
    }.items():
        monkeypatch.setattr(kaggle_worker.metrics, metric_name, value)
    monkeypatch.setattr(
        kaggle_worker,
        "_fetch_pending_jobs",
        lambda **kwargs: [{"id": 1, "creator_id": CREATOR_ID}],
    )
    monkeypatch.setattr("db.refresh_creator_sync_coverage", MagicMock())
    report = MagicMock()
    monkeypatch.setattr(kaggle_worker, "_display_final_report", report)

    async def handle(**kwargs):
        kaggle_worker.metrics.syncs_processed += 1
        kaggle_worker.metrics.syncs_partial += 1
        kaggle_worker.metrics.youtube_credits_used += 1
        kaggle_worker.metrics.video_intelligence_fetch_errors += 1
        kaggle_worker.metrics.video_snapshots_saved += 1
        return True

    monkeypatch.setattr(kaggle_worker, "handle_sync_job", handle)

    for expected_quota in (301, 302):
        asyncio.run(kaggle_worker.run(max_jobs=1))
        run_metrics = report.call_args.args[3]
        assert run_metrics.syncs_processed == 1
        assert run_metrics.syncs_partial == 1
        assert run_metrics.syncs_not_written == 0
        assert run_metrics.resolves_processed == 0
        assert run_metrics.syncs_failed == run_metrics.api_errors == 0
        assert run_metrics.video_intelligence_fetch_errors == 1
        assert run_metrics.video_snapshots_saved == 1
        assert (
            run_metrics.video_snapshot_write_errors == run_metrics.video_snapshot_schema_skips == 0
        )
        assert run_metrics.youtube_credits_used == expected_quota
        assert report.call_args.args[4] == "Job limit reached"

    assert kaggle_worker.metrics.syncs_processed == 102
    assert kaggle_worker.metrics.syncs_partial == 12
    assert kaggle_worker.metrics.resolves_processed == 4
    assert kaggle_worker.metrics.syncs_failed == 20
    assert kaggle_worker.metrics.api_errors == 5
    assert kaggle_worker.metrics.youtube_credits_used == 302
    assert kaggle_worker.metrics.video_intelligence_fetch_errors == 6
    assert kaggle_worker.metrics.video_snapshots_saved == 12


def test_kaggle_report_keeps_handler_rate_separate_from_full_core_syncs(monkeypatch):
    captured = []
    table = MagicMock()
    table.set_index.return_value = table
    monkeypatch.setattr(kaggle_worker, "_KAGGLE_MODE", True)
    monkeypatch.setattr(kaggle_worker, "Markdown", lambda text: text, raising=False)
    monkeypatch.setattr(kaggle_worker, "display", captured.append, raising=False)
    monkeypatch.setattr(
        kaggle_worker, "pd", SimpleNamespace(DataFrame=lambda _rows: table), raising=False
    )
    metrics = creator_worker.WorkerMetrics(
        syncs_processed=2, syncs_partial=1, resolves_processed=1, syncs_failed=1
    )
    pool = SimpleNamespace(slots=[SimpleNamespace(status="active", jobs_processed=3)], _index=0)

    kaggle_worker._display_final_report(4, 60, pool, metrics, "Job limit reached")

    assert "Recorded handler success rate** | 66.7% (2 / 3 recorded outcomes)" in captured[0]
    assert "Full core syncs** | 0" in captured[0]
    assert "Total Jobs Processed** | 4" in captured[0]


@pytest.mark.parametrize("enabled", [False, True])
def test_runner_snapshot_health_report_is_opt_in_and_does_not_enqueue(
    monkeypatch, pilot_client, enabled, caplog
):
    _fake_pool(monkeypatch)
    monkeypatch.setenv("KAGGLE_REPORT_VIDEO_SNAPSHOT_HEALTH", "true" if enabled else "false")
    health = MagicMock(return_value={"inspected": 1, "uncollected": 1})
    monkeypatch.setattr(creator_worker, "get_recent_video_snapshot_health", health)
    caplog.set_level("INFO", logger="kaggle_worker")

    asyncio.run(kaggle_worker.run(max_jobs=0))

    assert health.call_count == int(enabled)
    assert ("[Video Snapshot Health]" in caplog.text) is enabled
    pilot_client.rpc.assert_not_called()


def test_snapshot_health_report_failure_preserves_runner_summary(monkeypatch, pilot_client, caplog):
    _fake_pool(monkeypatch)
    monkeypatch.setenv("KAGGLE_REPORT_VIDEO_SNAPSHOT_HEALTH", "true")
    monkeypatch.setattr(
        creator_worker,
        "get_recent_video_snapshot_health",
        MagicMock(side_effect=RuntimeError("report failed")),
    )
    report = MagicMock()
    monkeypatch.setattr(kaggle_worker, "_display_final_report", report)

    asyncio.run(kaggle_worker.run(max_jobs=0))

    report.assert_called_once()
    assert "Report failed" in caplog.text
    pilot_client.rpc.assert_not_called()


@pytest.mark.parametrize(
    "scenario, expected_reason",
    [
        ("empty", "No currently eligible jobs returned"),
        ("stop", "Stop requested"),
        ("quota", "All API keys exhausted"),
        ("read_error", "Queue reads failed"),
        ("dry_run", "Refresh preview completed (dry run)"),
        ("rpc_error", "Refresh enqueue failed"),
        ("pilot", "Refresh pilot has no currently eligible jobs"),
    ],
)
def test_run_reports_stop_reason(monkeypatch, pilot_client, scenario, expected_reason):
    pool = _fake_pool(monkeypatch)
    report = MagicMock()
    monkeypatch.setattr(kaggle_worker, "_display_final_report", report)
    monkeypatch.setattr(kaggle_worker.asyncio, "sleep", AsyncMock())
    fetch = MagicMock(return_value=[])
    monkeypatch.setattr(kaggle_worker, "_fetch_pending_jobs", fetch)
    options = {"max_empty_polls": 1}
    if scenario == "stop":
        monkeypatch.setattr(kaggle_worker.stop_event, "is_set", lambda: True)
    elif scenario == "quota":
        pool.all_exhausted_event.is_set = lambda: True
    elif scenario == "read_error":
        options["refresh_auto"] = True
        fetch.side_effect = RuntimeError("database unavailable")
    elif scenario in ("dry_run", "rpc_error", "pilot"):
        options["refresh_auto"] = True
        if scenario == "rpc_error":
            pilot_client.rpc.return_value.execute.side_effect = RuntimeError("RPC failed")
        elif scenario == "pilot":
            options["refresh_dry_run"] = False
            pilot_client.rpc.return_value.execute.return_value = SimpleNamespace(
                data=[{"creator_id": CREATOR_ID}]
            )

    asyncio.run(kaggle_worker.run(**options))

    assert expected_reason in report.call_args.args[4]
    if scenario in ("stop", "quota"):
        pilot_client.rpc.assert_not_called()


@pytest.mark.parametrize("ids", [[], [CREATOR_ID] * 6, ["invalid-id"]])
def test_invalid_pilot_allowlist_fails_before_enqueue(pilot_client, ids):
    with pytest.raises(ValueError):
        asyncio.run(kaggle_worker.run(refresh_creator_ids=ids))
    pilot_client.rpc.assert_not_called()


@pytest.mark.parametrize("external_scheduler", [False, True])
def test_worker_initialization_gates_startup_admission(monkeypatch, external_scheduler):
    client = MagicMock()
    monkeypatch.setattr(creator_worker, "init_supabase", lambda: client)
    monkeypatch.setattr(creator_worker, "supabase_client", None)
    monkeypatch.setattr(creator_worker, "youtube_resolver", None)
    monkeypatch.setattr(creator_worker, "get_creator_worker_api_key", lambda: "test-key")
    monkeypatch.setattr(creator_worker, "YouTubeResolver", lambda api_key: object())
    monkeypatch.setattr(
        creator_worker.schema_detector, "detect_schema_sync", lambda *args, **kwargs: None
    )
    monkeypatch.setattr(
        creator_worker.schema_detector,
        "get_status",
        lambda: {"total_columns": 0, "missing_count": 0},
    )
    monkeypatch.delenv("CREATOR_WORKER_SKIP_DIAGNOSIS", raising=False)
    if external_scheduler:
        monkeypatch.setenv("CREATOR_WORKER_EXTERNAL_SCHEDULER", "true")
    else:
        monkeypatch.delenv("CREATOR_WORKER_EXTERNAL_SCHEDULER", raising=False)
    reset = MagicMock()
    diagnose = MagicMock()
    enqueue = MagicMock(return_value=0)
    monkeypatch.setattr(creator_worker, "_warn_processing_jobs", reset)
    monkeypatch.setattr(creator_worker, "_diagnose_creator_db_state", diagnose)
    monkeypatch.setattr(creator_worker, "_queue_unsynced_creators", enqueue)

    asyncio.run(creator_worker.init())

    reset.assert_called_once()
    diagnose.assert_called_once()
    if external_scheduler:
        enqueue.assert_not_called()
    else:
        enqueue.assert_called_once()
