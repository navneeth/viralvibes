from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, call

import pytest

import db
import worker.bootstrap_creators as bootstrap
import worker.creator_worker as creator_worker

VALID_CHANNEL_ID = "UC" + "A" * 22


@pytest.mark.parametrize("mode", ["normal", "targeted"])
def test_pending_job_fetch_preserves_fifo_and_optionally_targets_pilot(monkeypatch, mode):
    fixed_now = datetime(2026, 11, 3, 12, tzinfo=timezone.utc)
    monkeypatch.setattr(creator_worker, "datetime", SimpleNamespace(now=lambda tz: fixed_now))
    query = MagicMock()
    for method in ("select", "eq", "or_", "order", "limit", "in_"):
        getattr(query, method).return_value = query
    jobs = [{"id": 7, "creator_id": "approved-creator"}]
    query.execute.return_value = SimpleNamespace(data=jobs)
    client = MagicMock()
    client.table.return_value = query
    monkeypatch.setattr(creator_worker, "supabase_client", client)
    if mode == "targeted":
        result = creator_worker._fetch_pending_jobs(
            1, creator_ids=["approved-creator"], source="unknown_activity_refresh"
        )
    else:
        result = creator_worker._fetch_pending_jobs(1)

    assert result == jobs
    query.select.assert_called_once_with("id,creator_id,source,retry_count,job_type,input_query")
    assert query.order.call_args_list == [
        call("top_creator_priority", desc=True),
        call("created_at", desc=False),
    ]
    query.limit.assert_called_once_with(1)
    query.eq.assert_any_call("status", "pending")
    ready_filter = f"next_retry_at.is.null,next_retry_at.lte.{fixed_now.isoformat()}"
    query.or_.assert_called_once_with(ready_filter)
    if mode == "targeted":
        query.in_.assert_called_once_with("creator_id", ["approved-creator"])
        query.eq.assert_any_call("source", "unknown_activity_refresh")
    else:
        query.in_.assert_not_called()
        assert query.eq.call_count == 1


@pytest.mark.parametrize("raise_on_error", [False, True])
def test_pending_job_fetch_can_propagate_errors(monkeypatch, raise_on_error):
    query = MagicMock()
    for method in ("select", "eq", "or_", "order", "limit"):
        getattr(query, method).return_value = query
    query.execute.side_effect = RuntimeError("database unavailable")
    client = MagicMock()
    client.table.return_value = query
    monkeypatch.setattr(creator_worker, "supabase_client", client)

    if raise_on_error:
        with pytest.raises(RuntimeError, match="database unavailable"):
            creator_worker._fetch_pending_jobs(1, raise_on_error=True)
    else:
        assert creator_worker._fetch_pending_jobs(1) == []


def test_strict_pending_job_fetch_rejects_uninitialized_client(monkeypatch):
    monkeypatch.setattr(creator_worker, "supabase_client", None)

    with pytest.raises(RuntimeError, match="not initialized"):
        creator_worker._fetch_pending_jobs(1, raise_on_error=True)


def test_empty_pilot_allowlist_never_fetches_general_queue(monkeypatch):
    client = MagicMock()
    monkeypatch.setattr(creator_worker, "supabase_client", client)

    assert creator_worker._fetch_pending_jobs(1, creator_ids=[]) == []
    client.table.assert_not_called()


class _CreatorQuery:
    def __init__(self, rows, filters=None):
        self.rows = rows
        self.filters = filters if filters is not None else []

    def select(self, *args, **kwargs):
        return self

    def is_(self, *args, **kwargs):
        self.filters.append(("is", args, kwargs))
        return self

    def in_(self, *args, **kwargs):
        return self

    def filter(self, *args, **kwargs):
        self.filters.append(("filter", args, kwargs))
        return self

    def lt(self, *args, **kwargs):
        return self

    def limit(self, *args, **kwargs):
        return self

    def execute(self):
        return SimpleNamespace(data=self.rows)


def test_unsynced_queue_uses_explicit_client_when_worker_global_is_empty(monkeypatch):
    creator_id = "creator-unsynced"
    client = SimpleNamespace(
        table=lambda _name: _CreatorQuery([{"id": creator_id, "channel_id": VALID_CHANNEL_ID}])
    )
    queued = []
    bulk_calls = []
    monkeypatch.setattr(creator_worker, "supabase_client", None)
    monkeypatch.setattr(
        creator_worker,
        "queue_creator_sync_bulk",
        lambda ids, source, **kwargs: (
            bulk_calls.append((ids, source, kwargs)) or queued.extend(ids) or len(ids),
            0,
        ),
    )

    result = creator_worker._queue_unsynced_creators(client=client)

    assert result == 1
    assert queued == [creator_id]
    assert bulk_calls == [
        ([creator_id], "bootstrap_unsynced", {"client": client}),
    ]


def test_unsynced_query_excludes_archived_creators(monkeypatch):
    filters = []
    client = SimpleNamespace(
        table=lambda _name: _CreatorQuery(
            [{"id": "creator", "channel_id": VALID_CHANNEL_ID}], filters=filters
        )
    )
    monkeypatch.setattr(creator_worker, "supabase_client", client)
    monkeypatch.setattr(creator_worker, "queue_creator_sync_bulk", lambda *_a, **_kw: (0, 0))

    creator_worker._queue_unsynced_creators()

    assert ("is", ("archived_at", "null"), {}) in filters
    assert (
        "filter",
        ("channel_id", "match", r"^UC[a-zA-Z0-9_-]{22}$"),
        {},
    ) in filters


def test_stale_queue_uses_explicit_client_when_worker_global_is_empty(monkeypatch):
    creator_id = "creator-stale"
    filters = []
    client = SimpleNamespace(
        table=lambda _name: _CreatorQuery(
            [
                {
                    "id": creator_id,
                    "channel_id": VALID_CHANNEL_ID,
                    "last_synced_at": "2026-01-01",
                }
            ],
            filters=filters,
        )
    )
    queued = []
    bulk_calls = []
    monkeypatch.setattr(creator_worker, "supabase_client", None)
    monkeypatch.setattr(
        creator_worker,
        "queue_creator_sync_bulk",
        lambda ids, source, **kwargs: (
            bulk_calls.append((ids, source, kwargs)) or queued.extend(ids) or len(ids),
            0,
        ),
    )

    result = creator_worker._queue_creators_for_extended_refresh(client=client)

    assert result == 1
    assert queued == [creator_id]
    assert bulk_calls == [
        ([creator_id], "scheduled_refresh", {"client": client}),
    ]
    assert ("filter", ("channel_id", "match", r"^UC[a-zA-Z0-9_-]{22}$"), {}) in filters


def test_unsynced_queue_skips_invalid_channel_ids(monkeypatch):
    client = SimpleNamespace(
        table=lambda _name: _CreatorQuery(
            [
                {"id": "valid", "channel_id": VALID_CHANNEL_ID},
                {"id": "numeric", "channel_id": 167689828},
                {"id": "text", "channel_id": "SixTONES,artist,keywords"},
            ]
        )
    )
    bulk_calls = []
    monkeypatch.setattr(creator_worker, "supabase_client", client)
    monkeypatch.setattr(
        creator_worker,
        "queue_creator_sync_bulk",
        lambda ids, source, **kwargs: bulk_calls.append((ids, source)) or (len(ids), 0),
    )

    assert creator_worker._queue_unsynced_creators() == 1
    assert bulk_calls == [(["valid"], "bootstrap_unsynced")]


def test_stale_queue_skips_invalid_channel_ids(monkeypatch):
    client = SimpleNamespace(
        table=lambda _name: _CreatorQuery(
            [
                {
                    "id": "valid",
                    "channel_id": VALID_CHANNEL_ID,
                    "last_synced_at": "2026-01-01",
                },
                {
                    "id": "invalid",
                    "channel_id": "SixTONES,artist,keywords",
                    "last_synced_at": "2026-01-01",
                },
            ]
        )
    )
    bulk_calls = []
    monkeypatch.setattr(creator_worker, "supabase_client", client)
    monkeypatch.setattr(
        creator_worker,
        "queue_creator_sync_bulk",
        lambda ids, source, **kwargs: bulk_calls.append((ids, source)) or (len(ids), 0),
    )

    assert creator_worker._queue_creators_for_extended_refresh() == 1
    assert bulk_calls == [(["valid"], "scheduled_refresh")]


def test_playlist_creator_rejects_invalid_id_before_database_access(monkeypatch):
    client = MagicMock()
    monkeypatch.setattr(db, "supabase_client", client)

    result = db.get_or_create_creator_from_playlist(
        channel_id="SixTONES,artist,keywords",
        channel_name="SixTONES",
        channel_url="https://www.youtube.com/channel/SixTONES",
    )

    assert result is None
    client.table.assert_not_called()


def test_handle_creator_rejects_invalid_id_before_database_access(monkeypatch):
    client = MagicMock()
    monkeypatch.setattr(db, "supabase_client", client)

    result = db.add_creator_by_handle(
        handle="@example",
        channel_id="167689828",
        channel_name="Example",
        custom_url="example",
    )

    assert result is None
    client.table.assert_not_called()


def test_auto_retry_skips_invalid_channel_ids(monkeypatch):
    client = MagicMock()
    query = MagicMock()
    for method in ("select", "in_", "is_", "lt", "limit", "filter"):
        getattr(query, method).return_value = query
    query.not_.is_.return_value = query
    query.execute.side_effect = [
        SimpleNamespace(
            data=[
                {"id": "valid-failed", "channel_id": VALID_CHANNEL_ID},
                {"id": "numeric", "channel_id": "167689828"},
            ]
        ),
        SimpleNamespace(
            data=[
                {"id": "valid-unsynced", "channel_id": "UC" + "B" * 22},
                {"id": "text", "channel_id": "SixTONES,artist,keywords"},
            ]
        ),
    ]
    client.table.return_value = query
    bulk_calls = []
    monkeypatch.setattr(db, "supabase_client", client)
    monkeypatch.setattr(
        db,
        "queue_creator_sync_bulk",
        lambda ids, source: bulk_calls.append((ids, source)) or (len(ids), 0),
    )

    assert db.queue_invalid_creators_for_retry(hours_since_last_sync=24, batch_size=50) == 2
    assert bulk_calls == [(["valid-failed", "valid-unsynced"], "auto_retry")]
    assert query.filter.call_count == 2
    query.filter.assert_any_call("channel_id", "match", r"^UC[a-zA-Z0-9_-]{22}$")


@pytest.mark.parametrize("skip_stats", [False, True])
@pytest.mark.parametrize("snapshot_mode", ["off", "preview", "apply"])
@pytest.mark.parametrize("snapshot_rpc_error", [False, True])
def test_bootstrap_passes_initialized_client_to_queue_helpers(
    monkeypatch, skip_stats, snapshot_mode, snapshot_rpc_error
):
    client = MagicMock()
    calls = []
    events = []
    coverage_calls = []
    snapshot_response = MagicMock()
    snapshot_response.execute.return_value = SimpleNamespace(data=[{"creator_id": "enrolled"}])
    if snapshot_rpc_error:
        snapshot_response.execute.side_effect = RuntimeError("snapshot RPC unavailable")
    client.rpc.side_effect = lambda *args: events.append("snapshot") or snapshot_response
    monkeypatch.setattr(bootstrap, "init_supabase", lambda: client)
    monkeypatch.setattr(
        bootstrap,
        "_queue_unsynced_creators",
        lambda **kwargs: events.append("unsynced") or calls.append(kwargs) or 1,
    )
    monkeypatch.setattr(
        bootstrap,
        "_queue_creators_for_extended_refresh",
        lambda **kwargs: events.append("stale") or calls.append(kwargs) or 1,
    )
    monkeypatch.setattr(
        bootstrap,
        "queue_invalid_creators_for_retry",
        lambda **kwargs: events.append("retry") or 0,
    )
    monkeypatch.setattr(bootstrap, "refresh_category_stats_cache", lambda **_kwargs: 0)
    monkeypatch.setattr(
        bootstrap,
        "refresh_creator_sync_coverage",
        lambda **kwargs: coverage_calls.append(kwargs) or False,
    )
    monkeypatch.setattr(bootstrap, "_refresh_creator_freshness_slo", lambda _client: None)
    monkeypatch.setattr(
        bootstrap,
        "refresh_hero_stats_cache",
        lambda: {"success": True, "materialized_views": []},
    )
    monkeypatch.setattr(
        bootstrap.sys,
        "argv",
        ["bootstrap", "--unsynced-batch", "5000", "--no-categories"]
        + (["--no-stats"] if skip_stats else [])
        + (["--snapshot-refresh-batch", "40"] if snapshot_mode != "off" else [])
        + (["--snapshot-refresh-apply"] if snapshot_mode == "apply" else []),
    )

    if snapshot_rpc_error and snapshot_mode != "off":
        with pytest.raises(RuntimeError, match="snapshot RPC unavailable"):
            bootstrap.main()
    else:
        bootstrap.main()

    expected_events = ["snapshot"] if snapshot_mode != "off" else []
    if not (snapshot_rpc_error and snapshot_mode != "off"):
        expected_events += ["unsynced", "stale", "retry"]
    assert events == expected_events
    if snapshot_mode == "off":
        client.rpc.assert_not_called()
    else:
        client.rpc.assert_called_once_with(
            "enqueue_video_snapshot_refreshes",
            {"p_limit": 40, "p_dry_run": snapshot_mode != "apply", "p_max_queue": 250},
        )
        snapshot_response.execute.assert_called_once_with()
    if snapshot_rpc_error and snapshot_mode != "off":
        assert calls == []
        return
    assert calls == [
        {"batch_size": 5000, "client": client},
        {"days_since_last_sync": 7, "client": client},
    ]
    assert coverage_calls == ([] if skip_stats else [{"client": client}])


@pytest.mark.parametrize(
    "options",
    [
        ["--priority-preview"],
        ["--priority-batch", "0"],
        ["--priority-batch", "7001"],
        ["--priority-batch", "100", "--no-stale"],
        [
            "--priority-batch",
            "100",
            "--priority-preview",
            "--snapshot-refresh-batch",
            "40",
            "--snapshot-refresh-apply",
        ],
        ["--snapshot-refresh-batch", "41"],
        ["--snapshot-refresh-batch", "-1"],
        ["--snapshot-refresh-apply"],
    ],
)
def test_bootstrap_rejects_invalid_snapshot_options(monkeypatch, options):
    monkeypatch.setattr(bootstrap.sys, "argv", ["bootstrap"] + options)
    with pytest.raises(SystemExit):
        bootstrap._parse_args()


@pytest.mark.parametrize(
    ("workflow_name", "batch_size"),
    [("creator-bootstrap.yml", 6500), ("creator-bootstrap-weekly.yml", 7000)],
)
def test_scheduled_bootstrap_batch_values_are_supported(monkeypatch, workflow_name, batch_size):
    workflow_path = Path(__file__).parents[1] / ".github" / "workflows" / workflow_name
    workflow_text = workflow_path.read_text(encoding="utf-8")
    assert f'BOOTSTRAP_PRIORITY_BATCH: "{batch_size}"' in workflow_text

    monkeypatch.setattr(
        bootstrap.sys,
        "argv",
        ["bootstrap", "--priority-batch", str(batch_size)],
    )
    assert bootstrap._parse_args().priority_batch == batch_size


def test_category_percentile_refresh_is_weekly_only():
    workflows = Path(__file__).parents[1] / ".github" / "workflows"
    frequent = (workflows / "creator-bootstrap.yml").read_text(encoding="utf-8")
    weekly = (workflows / "creator-bootstrap-weekly.yml").read_text(encoding="utf-8")

    assert "--no-category-stats" in frequent
    assert "--no-category-stats" not in weekly


@pytest.mark.parametrize("preview", [False, True])
@pytest.mark.parametrize("rpc_error", [False, True])
def test_bootstrap_shared_scheduler_replaces_legacy_passes(monkeypatch, preview, rpc_error):
    client = MagicMock()
    client.rpc.return_value.execute.return_value = SimpleNamespace(
        data=[{"bucket": "1_never_synced", "selected": 2}]
    )
    if rpc_error:
        client.rpc.return_value.execute.side_effect = RuntimeError("scheduler unavailable")
    monkeypatch.setattr(bootstrap, "init_supabase", lambda: client)
    legacy = MagicMock()
    monkeypatch.setattr(bootstrap, "_queue_unsynced_creators", legacy)
    monkeypatch.setattr(bootstrap, "_queue_creators_for_extended_refresh", legacy)
    monkeypatch.setattr(bootstrap, "queue_invalid_creators_for_retry", legacy)
    monkeypatch.setattr(
        bootstrap.sys,
        "argv",
        ["bootstrap", "--priority-batch", "700", "--no-stats", "--no-categories"]
        + (["--priority-preview"] if preview else []),
    )
    if rpc_error:
        with pytest.raises(RuntimeError, match="scheduler unavailable"):
            bootstrap.main()
    else:
        bootstrap.main()
    client.rpc.assert_called_once_with(
        "enqueue_creator_syncs",
        {"p_limit": 700, "p_min_subscribers": 0, "p_max_queue": 10000, "p_dry_run": preview},
    )
    legacy.assert_not_called()


@pytest.mark.parametrize("preview", [False, True])
def test_top_100_scheduler_runs_before_bulk_and_reports_freshness(monkeypatch, preview, caplog):
    client = MagicMock()

    def rpc(name, params=None):
        response = MagicMock()
        if name == "enqueue_top_creator_syncs":
            response.execute.return_value = SimpleNamespace(
                data=[
                    {
                        "top_count": 100,
                        "overdue_48h": 3,
                        "never_synced": 0,
                        "promoted": 2,
                        "enqueued": 1,
                        "enqueued_incomplete": 0,
                        "dry_run": preview,
                    }
                ]
            )
        else:
            response.execute.return_value = SimpleNamespace(data=[])
        return response

    client.rpc.side_effect = rpc
    monkeypatch.setattr(bootstrap, "init_supabase", lambda: client)
    monkeypatch.setattr(
        bootstrap.sys,
        "argv",
        ["bootstrap", "--priority-batch", "700", "--top-100", "--no-stats", "--no-categories"]
        + (["--priority-preview"] if preview else []),
    )

    bootstrap.main()

    assert client.rpc.call_args_list == [
        call("enqueue_top_creator_syncs", {"p_dry_run": preview}),
        call(
            "enqueue_creator_syncs",
            {
                "p_limit": 700,
                "p_min_subscribers": 0,
                "p_max_queue": 10000,
                "p_dry_run": preview,
            },
        ),
    ]
    assert "Top-100 freshness exceeds 48 hours" in caplog.text


def test_top_100_scheduler_requires_shared_scheduler(monkeypatch):
    monkeypatch.setattr(bootstrap.sys, "argv", ["bootstrap", "--top-100"])
    with pytest.raises(SystemExit):
        bootstrap._parse_args()


@pytest.mark.parametrize("top_result", ["missing", "error", "network", "invalid_counts"])
def test_top_100_scheduler_failure_still_admits_bulk(monkeypatch, top_result, caplog):
    client = MagicMock()
    caplog.set_level("INFO", logger="vv_bootstrap")

    def rpc(name, params=None):
        response = MagicMock()
        if name == "enqueue_top_creator_syncs" and top_result == "error":
            response.execute.side_effect = RuntimeError("top scheduler unavailable")
        elif name == "enqueue_top_creator_syncs" and top_result == "network":
            response.execute.side_effect = bootstrap.httpx.ConnectError("connection lost")
        elif name == "enqueue_top_creator_syncs" and top_result == "invalid_counts":
            response.execute.return_value = SimpleNamespace(
                data=[{"enqueued": 1, "enqueued_incomplete": 2, "dry_run": False}]
            )
        elif name == "enqueue_creator_syncs":
            response.execute.return_value = SimpleNamespace(
                data=[{"bucket": "3_stale", "selected": 7}]
            )
        else:
            response.execute.return_value = SimpleNamespace(data=[])
        return response

    client.rpc.side_effect = rpc
    monkeypatch.setattr(bootstrap, "init_supabase", lambda: client)
    monkeypatch.setattr(
        bootstrap.sys,
        "argv",
        ["bootstrap", "--priority-batch", "700", "--top-100", "--no-stats", "--no-categories"],
    )
    with pytest.raises(SystemExit) as exc_info:
        bootstrap.main()
    assert exc_info.value.code == 1
    assert [entry.args[0] for entry in client.rpc.call_args_list] == [
        "enqueue_top_creator_syncs",
        "enqueue_creator_syncs",
    ]
    assert "may have committed" in caplog.text
    assert "7 total creators queued" in caplog.text


def test_unknown_top_100_outcome_is_not_reported_as_no_admission(monkeypatch, caplog):
    client = MagicMock()

    def rpc(name, params=None):
        response = MagicMock()
        if name == "enqueue_top_creator_syncs":
            response.execute.side_effect = bootstrap.httpx.ConnectError("connection lost")
        elif name == "get_creator_recovery_health":
            response.execute.return_value = SimpleNamespace(
                data=[{"overdue_incomplete": 1, "exhausted_partial": 0}]
            )
        else:
            response.execute.return_value = SimpleNamespace(data=[])
        return response

    client.rpc.side_effect = rpc
    monkeypatch.setattr(bootstrap, "init_supabase", lambda: client)
    monkeypatch.setattr(
        bootstrap.sys,
        "argv",
        [
            "bootstrap",
            "--priority-batch",
            "700",
            "--top-100",
            "--check-recovery-health",
            "--no-stats",
            "--no-categories",
        ],
    )
    with pytest.raises(SystemExit) as exc_info:
        bootstrap.main()
    assert exc_info.value.code == 1
    assert "top-100 outcome is unknown" in caplog.text
    assert "no incomplete jobs were admitted" not in caplog.text


@pytest.mark.parametrize("incomplete,should_fail", [(1, False), (0, True)])
def test_top_100_counts_only_new_incomplete_admissions(
    monkeypatch, incomplete, should_fail, caplog
):
    client = MagicMock()

    def rpc(name, params=None):
        response = MagicMock()
        if name == "enqueue_top_creator_syncs":
            data = [
                {
                    "top_count": 100,
                    "overdue_48h": 1,
                    "never_synced": 0,
                    "promoted": 2,
                    "enqueued": 1,
                    "enqueued_incomplete": incomplete,
                    "dry_run": False,
                }
            ]
        elif name == "get_creator_recovery_health":
            data = [{"overdue_incomplete": 1, "exhausted_partial": 0}]
        else:
            data = []
        response.execute.return_value = SimpleNamespace(data=data)
        return response

    client.rpc.side_effect = rpc
    monkeypatch.setattr(bootstrap, "init_supabase", lambda: client)
    monkeypatch.setattr(
        bootstrap.sys,
        "argv",
        [
            "bootstrap",
            "--priority-batch",
            "700",
            "--top-100",
            "--check-recovery-health",
            "--no-stats",
            "--no-categories",
        ],
    )
    if should_fail:
        with pytest.raises(SystemExit) as exc_info:
            bootstrap.main()
        assert exc_info.value.code == 1
    else:
        bootstrap.main()
        assert "Recovery health remains overdue" in caplog.text


def test_priority_preview_skips_persistent_maintenance(monkeypatch):
    client = MagicMock()
    client.rpc.return_value.execute.return_value = SimpleNamespace(data=[])
    maintenance = MagicMock()
    monkeypatch.setattr(bootstrap, "init_supabase", lambda: client)
    monkeypatch.setattr(bootstrap, "refresh_category_stats_cache", maintenance)
    monkeypatch.setattr(bootstrap, "refresh_hero_stats_cache", maintenance)
    monkeypatch.setattr(bootstrap, "refresh_creator_sync_coverage", maintenance)
    monkeypatch.setattr(bootstrap, "_refresh_creator_freshness_slo", maintenance)
    monkeypatch.setattr(bootstrap, "refresh_total_categories", maintenance)
    monkeypatch.setattr(
        bootstrap.sys,
        "argv",
        ["bootstrap", "--priority-batch", "700", "--priority-preview"],
    )

    bootstrap.main()

    maintenance.assert_not_called()


def test_no_category_stats_skips_only_category_refresh(monkeypatch):
    client = MagicMock()
    client.rpc.return_value.execute.return_value = SimpleNamespace(data=[])
    category_refresh = MagicMock()
    hero_refresh = MagicMock(return_value={"success": True, "materialized_views": []})
    coverage_refresh = MagicMock()
    monkeypatch.setattr(bootstrap, "init_supabase", lambda: client)
    monkeypatch.setattr(bootstrap, "terminal_creator_auto_archive_enabled", lambda: False)
    monkeypatch.setattr(bootstrap, "refresh_category_stats_cache", category_refresh)
    monkeypatch.setattr(bootstrap, "refresh_hero_stats_cache", hero_refresh)
    monkeypatch.setattr(bootstrap, "refresh_creator_sync_coverage", coverage_refresh)
    monkeypatch.setattr(bootstrap, "_refresh_creator_freshness_slo", lambda _client: None)
    monkeypatch.setattr(
        bootstrap.sys,
        "argv",
        [
            "bootstrap",
            "--priority-batch",
            "700",
            "--no-category-stats",
            "--no-categories",
        ],
    )

    bootstrap.main()

    category_refresh.assert_not_called()
    hero_refresh.assert_called_once_with()
    coverage_refresh.assert_called_once_with(client=client)


def test_freshness_snapshot_refresh_requires_confirmed_result():
    client = MagicMock()
    client.rpc.return_value.execute.return_value.data = True
    bootstrap._refresh_creator_freshness_slo(client)
    client.rpc.assert_called_once_with("refresh_creator_freshness_slo")

    client.rpc.return_value.execute.return_value.data = False
    with pytest.raises(RuntimeError, match="not refreshed"):
        bootstrap._refresh_creator_freshness_slo(client)


def test_freshness_snapshot_failure_reports_after_other_maintenance(monkeypatch, caplog):
    client = MagicMock()
    client.rpc.return_value.execute.return_value.data = []
    monkeypatch.setattr(bootstrap, "init_supabase", lambda: client)
    monkeypatch.setattr(bootstrap, "terminal_creator_auto_archive_enabled", lambda: False)
    monkeypatch.setattr(
        bootstrap, "refresh_hero_stats_cache", lambda: {"success": True, "materialized_views": []}
    )
    monkeypatch.setattr(bootstrap, "refresh_creator_sync_coverage", lambda **_kwargs: True)
    events = []
    category_refresh = MagicMock(side_effect=lambda: events.append("categories"))
    monkeypatch.setattr(bootstrap, "refresh_total_categories", category_refresh)

    def fail_freshness_refresh(_client):
        events.append("freshness")
        raise RuntimeError("failed")

    monkeypatch.setattr(bootstrap, "_refresh_creator_freshness_slo", fail_freshness_refresh)
    monkeypatch.setattr(
        bootstrap.sys,
        "argv",
        ["bootstrap", "--priority-batch", "700", "--no-category-stats"],
    )

    with pytest.raises(SystemExit) as exc_info:
        bootstrap.main()
    assert exc_info.value.code == 1
    category_refresh.assert_called_once()
    assert events == ["categories", "freshness"]
    assert "Creator freshness SLO refresh failed" in caplog.text


def test_bootstrap_recovery_health_flag_requires_priority_scheduler(monkeypatch):
    monkeypatch.setattr(bootstrap.sys, "argv", ["bootstrap", "--check-recovery-health"])

    with pytest.raises(SystemExit):
        bootstrap._parse_args()


@pytest.mark.parametrize(
    "row, expected",
    [
        ({"overdue_incomplete": 0, "exhausted_partial": 0}, (0, 0)),
        ({"overdue_incomplete": 1, "exhausted_partial": 0}, (1, 0)),
        ({"overdue_incomplete": 0, "exhausted_partial": 2}, (0, 2)),
    ],
)
def test_bootstrap_recovery_health_check_reports_failures(row, expected):
    client = MagicMock()
    client.rpc.return_value.execute.return_value = SimpleNamespace(data=[row])

    assert bootstrap._check_recovery_health(client) == expected
    client.rpc.assert_called_once_with("get_creator_recovery_health")


@pytest.mark.parametrize(
    ("bucket", "health", "should_fail"),
    [
        ("1_incomplete", {"overdue_incomplete": 1, "exhausted_partial": 0}, False),
        ("2_never_synced", {"overdue_incomplete": 1, "exhausted_partial": 0}, True),
        ("3_stale", {"overdue_incomplete": 1, "exhausted_partial": 0}, True),
        ("1_incomplete", {"overdue_incomplete": 1, "exhausted_partial": 2}, True),
    ],
)
def test_bootstrap_health_gate_requires_incomplete_admission_progress(
    monkeypatch, bucket, health, should_fail, caplog
):
    client = MagicMock()

    def rpc(name, params=None):
        response = MagicMock()
        if name == "enqueue_creator_syncs":
            response.execute.return_value = SimpleNamespace(
                data=[{"bucket": bucket, "selected": 10}]
            )
        elif name == "get_creator_recovery_health":
            response.execute.return_value = SimpleNamespace(data=[health])
        return response

    client.rpc.side_effect = rpc
    monkeypatch.setattr(bootstrap, "init_supabase", lambda: client)
    monkeypatch.setattr(
        bootstrap.sys,
        "argv",
        [
            "bootstrap",
            "--priority-batch",
            "700",
            "--check-recovery-health",
            "--no-stats",
            "--no-categories",
        ],
    )

    if should_fail:
        with pytest.raises(SystemExit) as exc_info:
            bootstrap.main()
        assert exc_info.value.code == 1
    else:
        bootstrap.main()
        assert "Recovery health remains overdue" in caplog.text
        assert "Recovery health check failed" not in caplog.text


@pytest.mark.parametrize("category_failure", [False, True])
def test_bootstrap_reports_category_failure_after_queueing_and_other_maintenance(
    monkeypatch, category_failure, caplog
):
    client = MagicMock()
    events = []

    def rpc(name, params=None):
        response = MagicMock()
        events.append(name)
        if name == "enqueue_creator_syncs":
            response.execute.return_value = SimpleNamespace(
                data=[{"bucket": "1_incomplete", "selected": 560}]
            )
        elif name == "get_creator_recovery_health":
            response.execute.return_value = SimpleNamespace(
                data=[{"overdue_incomplete": 3200, "exhausted_partial": 0}]
            )
        return response

    def category_refresh(*, raise_on_error):
        events.append("category")
        assert raise_on_error is True
        if category_failure:
            raise RuntimeError("category RPC timed out")
        return 0

    client.rpc.side_effect = rpc
    monkeypatch.setattr(bootstrap, "init_supabase", lambda: client)
    monkeypatch.setattr(bootstrap, "terminal_creator_auto_archive_enabled", lambda: False)
    monkeypatch.setattr(bootstrap, "refresh_category_stats_cache", category_refresh)
    monkeypatch.setattr(
        bootstrap,
        "refresh_hero_stats_cache",
        lambda: events.append("hero") or {"success": True, "materialized_views": []},
    )
    monkeypatch.setattr(
        bootstrap, "refresh_creator_sync_coverage", lambda **_kwargs: events.append("coverage")
    )
    monkeypatch.setattr(bootstrap, "_refresh_creator_freshness_slo", lambda _client: None)
    monkeypatch.setattr(bootstrap, "refresh_total_categories", lambda: events.append("categories"))
    monkeypatch.setattr(
        bootstrap.sys,
        "argv",
        ["bootstrap", "--priority-batch", "700", "--check-recovery-health"],
    )

    if category_failure:
        with pytest.raises(SystemExit) as exc_info:
            bootstrap.main()
        assert exc_info.value.code == 1
        assert "Category stats refresh failed" in caplog.text
    else:
        bootstrap.main()
        assert "Category stats refresh failed" not in caplog.text

    assert events == [
        "enqueue_creator_syncs",
        "get_creator_recovery_health",
        "category",
        "hero",
        "coverage",
        "categories",
    ]
    assert "Recovery health check failed" not in caplog.text


def test_bootstrap_queues_without_automatically_archiving_terminal_creators(monkeypatch):
    client = MagicMock()
    client.rpc.return_value.execute.return_value = SimpleNamespace(data=[])
    monkeypatch.setattr(bootstrap, "init_supabase", lambda: client)
    monkeypatch.setattr(
        bootstrap.sys,
        "argv",
        ["bootstrap", "--priority-batch", "700", "--no-stats", "--no-categories"],
    )

    bootstrap.main()

    client.rpc.assert_called_once_with(
        "enqueue_creator_syncs",
        {"p_limit": 700, "p_min_subscribers": 0, "p_max_queue": 10000, "p_dry_run": False},
    )
    client.table.assert_not_called()


def test_bootstrap_can_opt_in_to_terminal_archival(monkeypatch):
    client = MagicMock()
    client.rpc.return_value.execute.return_value = SimpleNamespace(data=[])
    archive = MagicMock(return_value=4)
    monkeypatch.setattr(bootstrap, "init_supabase", lambda: client)
    monkeypatch.setattr(bootstrap, "archive_permanently_failed_creators", archive)
    monkeypatch.setattr(bootstrap, "terminal_creator_auto_archive_enabled", lambda: True)
    monkeypatch.setattr(
        bootstrap.sys,
        "argv",
        ["bootstrap", "--priority-batch", "700", "--no-stats", "--no-categories"],
    )

    bootstrap.main()

    archive.assert_called_once_with()
    client.rpc.assert_called_once_with(
        "enqueue_creator_syncs",
        {"p_limit": 700, "p_min_subscribers": 0, "p_max_queue": 10000, "p_dry_run": False},
    )


def test_queue_creator_sync_rejects_archived_creator(monkeypatch):
    creator_query = MagicMock()
    for method in ("select", "eq", "limit"):
        getattr(creator_query, method).return_value = creator_query
    creator_query.execute.return_value = SimpleNamespace(
        data=[{"archived_at": "2026-11-11T00:00:00+00:00"}]
    )
    client = MagicMock()
    client.table.return_value = creator_query
    monkeypatch.setattr(db, "supabase_client", client)

    assert db.queue_creator_sync("archived-creator") is False
    client.table.assert_called_once_with(db.CREATOR_TABLE)
    creator_query.insert.assert_not_called()


def test_public_checker_sync_obeys_global_job_limit(monkeypatch):
    creator_query = MagicMock()
    active_job_query = MagicMock()
    limit_query = MagicMock()
    for query in (creator_query, active_job_query, limit_query):
        for method in ("select", "eq", "limit", "in_", "gte"):
            getattr(query, method).return_value = query
    creator_query.execute.return_value = SimpleNamespace(data=[{"archived_at": None}])
    active_job_query.execute.return_value = SimpleNamespace(data=[])
    limit_query.execute.return_value = SimpleNamespace(data=[], count=30)
    job_queries = iter((active_job_query, limit_query))
    client = MagicMock()
    client.table.side_effect = lambda table: (
        creator_query if table == db.CREATOR_TABLE else next(job_queries)
    )
    monkeypatch.setattr(db, "supabase_client", client)
    monkeypatch.setattr(db, "_PUBLIC_ADD_REQUEST_LIMIT", 30)

    assert db.queue_creator_sync("creator-1", source="monetization_checker") is False

    limit_query.eq.assert_called_once_with("source", "monetization_checker")
    limit_query.insert.assert_not_called()


class _BulkJobQuery:
    def __init__(self, existing=None):
        self.existing = existing or []
        self.inserted = None
        self.filters = []

    def select(self, *args, **kwargs):
        return self

    def in_(self, *args, **kwargs):
        self.filters.append(("in", args, kwargs))
        return self

    def eq(self, *args, **kwargs):
        self.filters.append(("eq", args, kwargs))
        return self

    def gte(self, *args, **kwargs):
        self.filters.append(("gte", args, kwargs))
        return self

    def or_(self, *args, **kwargs):
        self.filters.append(("or", args, kwargs))
        return self

    def insert(self, payload):
        self.inserted = payload
        return self

    def execute(self):
        return SimpleNamespace(data=self.inserted if self.inserted is not None else self.existing)


def test_bulk_enqueue_uses_explicit_client_when_db_global_is_unset(monkeypatch):
    creator_id = "creator-explicit-client"
    pending_query = _BulkJobQuery()
    insert_query = _BulkJobQuery()
    table_calls = []

    class Client:
        def table(self, name):
            table_calls.append(name)
            if name == db.CREATOR_SYNC_JOBS_TABLE:
                return pending_query if len(table_calls) == 1 else insert_query
            raise AssertionError(f"Unexpected table: {name}")

    client = Client()
    monkeypatch.setattr(db, "supabase_client", None)

    queued, skipped = db.queue_creator_sync_bulk(
        [creator_id], source="bootstrap_unsynced", client=client
    )

    assert (queued, skipped) == (1, 0)
    assert table_calls == [
        db.CREATOR_SYNC_JOBS_TABLE,
        db.CREATOR_SYNC_JOBS_TABLE,
        db.CREATOR_SYNC_JOBS_TABLE,
    ]
    assert insert_query.inserted == [
        {
            "creator_id": creator_id,
            "status": "pending",
            "source": "bootstrap_unsynced",
            "job_type": "sync_stats",
        }
    ]


def test_legacy_bulk_enqueue_skips_recently_exhausted_creators(monkeypatch):
    creator_ids = ["terminal-creator", "healthy-creator"]
    inserted = []

    class Query:
        def __init__(self, rows=None):
            self.rows = rows or []
            self.filters = {}
            self.payload = None

        def select(self, *_args, **_kwargs):
            return self

        def in_(self, column, values):
            self.filters[column] = values
            return self

        def eq(self, column, value):
            self.filters[column] = value
            return self

        def gte(self, column, value):
            self.filters[column] = value
            return self

        def or_(self, *_args, **_kwargs):
            return self

        def insert(self, payload):
            self.payload = payload
            return self

        def execute(self):
            if self.payload is not None:
                inserted.extend(self.payload)
                return SimpleNamespace(data=self.payload)
            if self.filters.get("status") == "failed":
                return SimpleNamespace(
                    data=[
                        {
                            "creator_id": "terminal-creator",
                            "completed_at": datetime.now(timezone.utc).isoformat(),
                            "started_at": None,
                            "created_at": None,
                        }
                    ]
                )
            return SimpleNamespace(data=[])

    class Client:
        def table(self, name):
            assert name == db.CREATOR_SYNC_JOBS_TABLE
            return Query()

    monkeypatch.setattr(db, "supabase_client", None)

    queued, skipped = db.queue_creator_sync_bulk(
        creator_ids, source="bootstrap_unsynced", client=Client()
    )

    assert (queued, skipped) == (1, 1)
    assert [job["creator_id"] for job in inserted] == ["healthy-creator"]


def test_bulk_enqueue_chunks_large_active_job_lookups(monkeypatch):
    creator_ids = [f"00000000-0000-0000-0000-{index:012d}" for index in range(1000)]
    active_ids = {creator_ids[50], creator_ids[950]}
    lookup_batches = []
    inserted_payload = []

    class Query:
        def __init__(self):
            self.lookup_ids = None
            self.insert_payload = None

        def select(self, *_args, **_kwargs):
            return self

        def in_(self, column, values):
            if column == "creator_id":
                self.lookup_ids = values
            return self

        def insert(self, payload):
            self.insert_payload = payload
            return self

        def execute(self):
            if self.lookup_ids is not None:
                lookup_batches.append(self.lookup_ids)
                return SimpleNamespace(
                    data=[{"creator_id": value} for value in self.lookup_ids if value in active_ids]
                )
            inserted_payload.extend(self.insert_payload)
            return SimpleNamespace(data=self.insert_payload)

    class Client:
        def table(self, name):
            assert name == db.CREATOR_SYNC_JOBS_TABLE
            return Query()

    monkeypatch.setattr(db, "supabase_client", None)

    queued, skipped = db.queue_creator_sync_bulk(creator_ids, client=Client())

    assert (queued, skipped) == (998, 2)
    assert [len(batch) for batch in lookup_batches] == [100] * 10
    assert [row["creator_id"] for row in inserted_payload] == [
        creator_id for creator_id in creator_ids if creator_id not in active_ids
    ]
