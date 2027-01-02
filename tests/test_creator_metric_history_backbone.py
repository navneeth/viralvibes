from datetime import datetime, timezone
from unittest.mock import MagicMock

from services.creator_metric_history import (
    creator_metric_history_in_rollout,
    persist_creator_metric_snapshot,
    prepare_historical_metric_import,
)


def test_worker_history_write_is_idempotent_and_defaults_to_30_day_expiry():
    client = MagicMock()
    sampled_at = datetime(2026, 12, 1, tzinfo=timezone.utc)

    assert persist_creator_metric_snapshot(
        client,
        creator_id="creator-1",
        sampled_at=sampled_at,
        subscriber_count=None,
        view_count=1200,
        video_count=12,
    )

    row = client.table.return_value.upsert.call_args.args[0]
    assert row["subscriber_count"] is None
    assert row["retention_basis"] == "public_api_30d"
    assert row["retention_expires_at"].startswith("2026-12-31")
    assert client.table.return_value.upsert.call_args.kwargs["ignore_duplicates"] is True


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
    assert default_rows[0]["retention_expires_at"] is not None
    assert approved_rows[0]["retention_basis"] == "youtube_approved"
    assert approved_rows[0]["retention_approval_reference"] == "YT-API-APPROVAL-123"
    assert approved_rows[0]["retention_expires_at"] is None
