from datetime import datetime, timezone
from unittest.mock import MagicMock

from services.creator_metric_history import (
    creator_metric_history_in_rollout,
    persist_creator_metric_snapshot,
    prepare_historical_metric_import,
)


class IdempotentSnapshotTable:
    def __init__(self):
        self.rows = {}
        self.upsert_args = []

    def upsert(self, row, *, on_conflict, ignore_duplicates):
        self.upsert_args.append((row, on_conflict, ignore_duplicates))
        key = tuple(row[field] for field in on_conflict.split(","))
        if key not in self.rows or not ignore_duplicates:
            self.rows[key] = row
        return self

    def execute(self):
        return None


def test_worker_history_write_is_idempotent_and_defaults_to_expiry():
    table = IdempotentSnapshotTable()
    client = MagicMock()
    client.table.return_value = table
    sampled_at = datetime(2026, 12, 1, tzinfo=timezone.utc)

    for _ in range(2):
        assert persist_creator_metric_snapshot(
            client,
            creator_id="creator-1",
            sampled_at=sampled_at,
            subscriber_count=None,
            view_count=1200,
            video_count=12,
        )

    row = table.upsert_args[0][0]
    assert row["subscriber_count"] is None
    assert row["retention_basis"] == "public_api_30d"
    assert row["retention_expires_at"].startswith("2026-12-30")
    assert [args[1] for args in table.upsert_args] == [
        "creator_id,sampled_at,source_key",
        "creator_id,sampled_at,source_key",
    ]
    assert all(args[2] is True for args in table.upsert_args)
    assert len(table.rows) == 1


def test_worker_history_write_failure_does_not_propagate():
    client = MagicMock()
    client.table.return_value.upsert.return_value.execute.side_effect = RuntimeError("DB down")

    assert not persist_creator_metric_snapshot(
        client,
        creator_id="creator-1",
        sampled_at=datetime(2026, 12, 1, tzinfo=timezone.utc),
        subscriber_count=100,
        view_count=1200,
        video_count=12,
    )


def test_history_rollout_is_stable_and_disabled_by_zero():
    assert not creator_metric_history_in_rollout("creator-1", 0)
    assert creator_metric_history_in_rollout("creator-1", 100)
    assert creator_metric_history_in_rollout("creator-1", 1000)
    assert creator_metric_history_in_rollout("creator-1", 37) == creator_metric_history_in_rollout(
        "creator-1", 37
    )


def test_non_expiring_import_requires_a_per_row_approval_reference():
    payload = {
        "channel_id": "UCabcdefghijklmnopqrstuv",
        "source_label": "Licensed Export",
        "source_url": "https://vendor.example/history",
        "rights_attested": True,
        "rights_basis": "Written export license.",
        "points": [{"sampled_at": "2026-12-01T00:00:00Z", "view_count": 1200}],
    }
    imported_at = datetime(2026, 12, 30, tzinfo=timezone.utc)

    _, default_rows = prepare_historical_metric_import(payload, imported_at=imported_at)
    _, approved_rows = prepare_historical_metric_import(
        payload,
        imported_at=imported_at,
        retention_approval_reference="YT-API-APPROVAL-123",
    )

    assert default_rows[0]["retention_basis"] == "public_api_30d"
    assert default_rows[0]["retention_approval_reference"] is None
    assert default_rows[0]["retention_expires_at"].startswith("2027-01-28")
    assert approved_rows[0]["retention_basis"] == "youtube_approved"
    assert approved_rows[0]["retention_approval_reference"] == "YT-API-APPROVAL-123"
    assert approved_rows[0]["retention_expires_at"] is None


def test_distinct_source_identity_gets_distinct_import_source_keys():
    payload = {
        "channel_id": "UCabcdefghijklmnopqrstuv",
        "source_label": "Licensed Export",
        "source_url": "https://vendor.example/history?a=1",
        "rights_attested": True,
        "rights_basis": "Written export license.",
        "points": [{"sampled_at": "2026-12-01T00:00:00Z", "view_count": 1200}],
    }

    _, first_rows = prepare_historical_metric_import(payload)
    payload["source_label"] = "Licensed-Export"
    payload["source_url"] = "https://vendor.example/history?b=2"
    _, second_rows = prepare_historical_metric_import(payload)

    assert first_rows[0]["source_key"] != second_rows[0]["source_key"]


def test_snapshot_migration_enforces_append_only_and_hourly_expiry_cleanup():
    from pathlib import Path

    migration = (
        Path(__file__).parents[1] / "db/migrations/122_creator_metric_history.sql"
    ).read_text(encoding="utf-8")

    assert "BEFORE UPDATE ON public.creator_metric_snapshots" in migration
    assert "GRANT SELECT, INSERT ON public.creator_metric_snapshots TO service_role" in migration
    assert "17 * * * *" in migration
    assert "cron.unschedule(existing_job_id)" in migration
