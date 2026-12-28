from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock
from xml.etree.ElementTree import fromstring

import pytest

import routes.admin as admin_routes
from constants import (
    CREATOR_SYNC_COVERAGE_MAX_AGE_HOURS,
    CREATOR_SYNC_PROGRESS_GRACE_HOURS,
    CREATOR_SYNC_READY_WARNING_HOURS,
    CREATOR_SYNC_STALL_HOURS,
)
from routes.admin import (
    _fetch_availability_health,
    _fetch_creator_freshness_slo,
    _fetch_creator_sync_health,
)
from views.admin import (
    _AvailabilityDoctorSection,
    _CreatorFreshnessSLOSection,
    _CreatorSyncHealthSection,
)


NOW = datetime(2026, 10, 26, 12, tzinfo=timezone.utc)


def _ago(hours):
    return (NOW - timedelta(hours=hours)).isoformat()


def _row(**changes):
    row = {
        "ready_jobs": 4,
        "retry_delayed_jobs": 3,
        "processing_jobs": 1,
        "oldest_ready_at": _ago(3),
        "oldest_processing_at": _ago(1),
        "last_successful_sync_at": _ago(0.5),
        "eligible_creators_without_job": 12,
        "oldest_eligible_since": _ago(96),
        "coverage_sampled_at": _ago(1),
        "coverage_min_subscribers": 10000,
    }
    return row | changes


def _fetch(row=None):
    client = MagicMock()
    client.rpc.return_value.execute.return_value.data = [_row() if row is None else row]
    return _fetch_creator_sync_health(client, NOW)


def _render(data):
    root = fromstring(str(_CreatorSyncHealthSection(data)))
    rows = {
        "".join(row[0].itertext()): "".join(row[1].itertext())
        for row in root.iter("div")
        if len(row) == 2 and all(child.tag == "span" for child in row)
    }
    return " ".join(root.itertext()), rows


def _slo_row(**changes):
    return {
        "sampled_at": _ago(1),
        "top_population": 100,
        "top_fresh_48h": 99,
        "population_10k": 10000,
        "fresh_10k_30d": 9000,
    } | changes


def _fetch_slo(rows):
    client = MagicMock()
    query = client.table.return_value.select.return_value.eq.return_value
    query.execute.return_value.data = rows
    return _fetch_creator_freshness_slo(client, NOW)


def test_freshness_slo_reads_snapshot_and_renders_exact_thresholds():
    data = _fetch_slo([_slo_row()])
    assert data["creator_freshness_slo"]["age_secs"] == 3600
    text = " ".join(fromstring(str(_CreatorFreshnessSLOSection(data))).itertext())
    assert "99 / 100 — Below target" in text
    assert "9,000 / 10,000 (90.00%) — On target" in text
    assert "Seven-day sustained performance is not measured" in text


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({"top_fresh_48h": 100, "fresh_10k_30d": 8999}, "8,999 / 10,000 (89.99%) — Below target"),
        (
            {"population_10k": 1000000, "fresh_10k_30d": 899999},
            "899,999 / 1,000,000 (89.99%) — Below target",
        ),
        ({"top_fresh_48h": 100}, "100 / 100 — On target"),
        ({"top_population": 99, "top_fresh_48h": 99}, "99 / 99 — Unavailable"),
        ({"population_10k": 0, "fresh_10k_30d": 0}, "0 / 0 — Unavailable"),
        ({"sampled_at": _ago(13)}, "stale; status unavailable"),
    ],
)
def test_freshness_slo_does_not_infer_health_from_stale_or_incomplete_data(changes, expected):
    data = _fetch_slo([_slo_row(**changes)])
    text = " ".join(fromstring(str(_CreatorFreshnessSLOSection(data))).itertext())
    assert expected in text
    if "sampled_at" in changes:
        assert "On target" not in text


@pytest.mark.parametrize(
    "rows",
    [
        [],
        [_slo_row(), _slo_row()],
        [_slo_row(sampled_at="invalid")],
        [_slo_row(sampled_at=(NOW + timedelta(hours=1)).isoformat())],
        [_slo_row(top_fresh_48h=101)],
        [_slo_row(fresh_10k_30d=True)],
        [_slo_row(population_10k=-1)],
    ],
)
def test_invalid_or_missing_freshness_slo_is_unavailable(rows):
    data = _fetch_slo(rows)
    assert data["creator_freshness_slo"] is None
    assert "Unavailable" in str(_CreatorFreshnessSLOSection(data))


def test_freshness_slo_read_failure_is_unavailable():
    client = MagicMock()
    client.table.return_value.select.return_value.eq.return_value.execute.side_effect = (
        RuntimeError("database unavailable")
    )
    assert _fetch_creator_freshness_slo(client, NOW)["creator_freshness_slo"] is None


def test_missing_freshness_snapshot_still_shows_targets():
    text = " ".join(fromstring(str(_CreatorFreshnessSLOSection({}))).itertext())
    assert "Top 100 within 48h (target: 100%)" in text
    assert "10k+ within 30d (target: 90%)" in text
    assert "Unavailable" in text


def test_availability_doctor_section_shows_counts_and_delayed_queue_gate():
    data = {
        "availability_health_available": True,
        "availability_suspected_active": 12,
        "availability_suspected_archived": 2,
        "availability_unavailable_active": 34,
        "availability_unavailable_archived": 3,
        "availability_due": 5,
        "availability_oldest_due_secs": 3600,
        "availability_last_checked_secs": 120,
        "creator_sync_health_available": True,
        "creator_sync_ready_jobs": 0,
        "creator_sync_delayed_jobs": 1,
        "creator_sync_processing_jobs": 0,
    }
    text = " ".join(fromstring(str(_AvailabilityDoctorSection(data))).itertext())
    assert all(
        value in text for value in ["Suspected (archived)", "12", "34", "5", "Blocked", "2m ago"]
    )


def test_availability_doctor_section_queue_clear_does_not_imply_doctor_ran():
    data = {
        "creator_sync_health_available": True,
        "creator_sync_ready_jobs": 0,
        "creator_sync_delayed_jobs": 0,
        "creator_sync_processing_jobs": 0,
    }
    text = " ".join(fromstring(str(_AvailabilityDoctorSection(data))).itertext())
    assert "Clear" in text
    assert "Unavailable" in text
    assert "Healthy" not in text


def test_availability_doctor_section_handles_unavailable_metrics():
    text = " ".join(fromstring(str(_AvailabilityDoctorSection({}))).itertext())
    assert "Unavailable" in text
    assert "Never" not in text


def test_availability_health_reads_counts_and_check_timestamps():
    client = MagicMock()
    client.rpc.return_value.execute.return_value.data = [
        {
            "suspected_active": 12,
            "suspected_archived": 2,
            "unavailable_active": 34,
            "unavailable_archived": 3,
            "due": 5,
            "oldest_due_at": _ago(3),
            "last_checked_at": _ago(1),
        }
    ]
    result = _fetch_availability_health(client, NOW)
    assert result["availability_health_available"]
    assert result["availability_suspected_active"] == 12
    assert result["availability_unavailable_archived"] == 3
    assert result["availability_due"] == 5
    assert result["availability_oldest_due_secs"] == 3 * 3600
    assert result["availability_last_checked_secs"] == 3600
    client.rpc.assert_called_once_with("get_creator_availability_health", {})


def test_availability_health_empty_backlog_is_not_an_error():
    client = MagicMock()
    client.rpc.return_value.execute.return_value.data = [
        {
            "suspected_active": 0,
            "suspected_archived": 0,
            "unavailable_active": 0,
            "unavailable_archived": 0,
            "due": 0,
            "oldest_due_at": None,
            "last_checked_at": None,
        }
    ]
    result = _fetch_availability_health(client, NOW)
    assert result["availability_health_available"]
    text = " ".join(fromstring(str(_AvailabilityDoctorSection(result))).itertext())
    assert "Never" in text


def test_availability_health_query_failure_is_unavailable():
    client = MagicMock()
    client.rpc.return_value.execute.side_effect = RuntimeError("timeout")
    result = _fetch_availability_health(client, NOW)
    assert not result["availability_health_available"]
    assert result["availability_due"] is None
    assert client.rpc.return_value.execute.call_count == 1


@pytest.mark.parametrize(
    "row",
    [
        {},
        {"suspected_active": True},
        {"suspected_active": -1},
        {
            "suspected_active": 0,
            "suspected_archived": 0,
            "unavailable_active": 0,
            "unavailable_archived": 0,
            "due": 1,
            "oldest_due_at": None,
        },
    ],
)
def test_availability_health_invalid_response_is_unavailable(row):
    client = MagicMock()
    client.rpc.return_value.execute.return_value.data = [row]
    result = _fetch_availability_health(client, NOW)
    assert not result["availability_health_available"]
    assert result["availability_due"] is None


def test_creator_sync_health_reads_aggregate_and_converts_ages():
    client = MagicMock()
    client.rpc.return_value.execute.return_value.data = [_row()]
    result = _fetch_creator_sync_health(client, NOW)

    assert result == {
        "creator_sync_health_available": True,
        "creator_sync_ready_jobs": 4,
        "creator_sync_delayed_jobs": 3,
        "creator_sync_processing_jobs": 1,
        "creator_sync_oldest_ready_secs": 3 * 3600,
        "creator_sync_oldest_processing_secs": 3600,
        "creator_sync_unqueued_stale": 12,
        "creator_sync_oldest_unqueued_secs": 96 * 3600,
        "creator_sync_last_success_secs": 1800,
        "creator_sync_coverage_available": True,
        "creator_sync_coverage_age_secs": 3600,
        "creator_sync_coverage_min_subscribers": 10000,
    }
    client.rpc.assert_called_once_with("get_creator_sync_health_v2", {})


@pytest.mark.parametrize("rows", [[], [_row(), _row()]])
def test_invalid_cardinality_is_unavailable(rows):
    client = MagicMock()
    client.rpc.return_value.execute.return_value.data = rows
    assert not _fetch_creator_sync_health(client, NOW)["creator_sync_health_available"]


@pytest.mark.parametrize(
    "changes",
    [
        {"ready_jobs": -1},
        {"retry_delayed_jobs": -1},
        {"processing_jobs": -1},
        {"ready_jobs": 1.5},
        {"ready_jobs": True},
        {"ready_jobs": None},
        {"oldest_ready_at": "invalid"},
        {"oldest_ready_at": None},
        {"oldest_processing_at": None},
        {"last_successful_sync_at": "invalid"},
    ],
)
def test_invalid_queue_metrics_are_unavailable(changes):
    result = _fetch(_row(**changes))
    assert not result["creator_sync_health_available"]
    assert result["creator_sync_ready_jobs"] is None


@pytest.mark.parametrize(
    "changes",
    [
        {"eligible_creators_without_job": -1},
        {"coverage_sampled_at": "invalid"},
        {"coverage_min_subscribers": -1},
        {"oldest_eligible_since": None},
        {"oldest_eligible_since": "invalid"},
        {"coverage_sampled_at": None},
    ],
)
def test_bad_or_missing_coverage_does_not_hide_queue_health(changes):
    result = _fetch(_row(**changes))
    assert result["creator_sync_health_available"]
    assert not result["creator_sync_coverage_available"]
    assert result["creator_sync_unqueued_stale"] is None
    text, rows = _render(result)
    assert "Healthy" in text
    assert rows["Eligible creators without a job"] == "Unavailable"


def test_zero_coverage_does_not_require_an_oldest_timestamp():
    result = _fetch(_row(eligible_creators_without_job=0, oldest_eligible_since=None))
    assert result["creator_sync_coverage_available"]


def test_read_timeout_is_not_retried(monkeypatch):
    monkeypatch.setattr(
        admin_routes, "_db_execute_readonly", lambda fn: pytest.fail("wrong policy")
    )
    client = MagicMock()
    import httpx

    client.rpc.return_value.execute.side_effect = httpx.ReadTimeout("slow query")
    result = _fetch_creator_sync_health(client, NOW)
    assert not result["creator_sync_health_available"]
    assert client.rpc.return_value.execute.call_count == 1


def test_creator_sync_health_section_renders_each_count():
    text, rows = _render(_fetch())
    assert "Healthy" in text
    assert rows["Ready jobs"] == "4"
    assert rows["Retry-delayed jobs"] == "3"
    assert rows["Processing jobs"] == "1"
    assert rows["Oldest processing age"] == "1h 0m"
    assert rows["Eligible creators without a job"] == "12"
    assert rows["Coverage minimum subscribers"] == "10,000"


@pytest.mark.parametrize(
    "wait_hours,success_hours,status",
    [
        (1, None, "Healthy"),
        (CREATOR_SYNC_READY_WARNING_HOURS, 25, "Healthy"),
        (CREATOR_SYNC_READY_WARNING_HOURS + 0.01, 1, "Behind"),
        (CREATOR_SYNC_STALL_HOURS, None, "Behind"),
        (CREATOR_SYNC_STALL_HOURS + 1, None, "Stalled"),
        (CREATOR_SYNC_STALL_HOURS + 1, CREATOR_SYNC_PROGRESS_GRACE_HOURS, "Behind"),
        (CREATOR_SYNC_STALL_HOURS + 1, CREATOR_SYNC_PROGRESS_GRACE_HOURS + 1, "Stalled"),
    ],
)
def test_health_depends_on_daily_schedule_wait_and_progress(wait_hours, success_hours, status):
    result = _fetch(
        _row(
            oldest_ready_at=_ago(wait_hours),
            last_successful_sync_at=_ago(success_hours) if success_hours is not None else None,
        )
    )
    text, _ = _render(result)
    assert status in text


def test_large_stale_coverage_does_not_change_idle_status():
    result = _fetch(
        _row(
            ready_jobs=0,
            processing_jobs=0,
            oldest_ready_at=None,
            oldest_processing_at=None,
            eligible_creators_without_job=927000,
            last_successful_sync_at=None,
            coverage_sampled_at=_ago(CREATOR_SYNC_COVERAGE_MAX_AGE_HOURS + 1),
        )
    )
    text, rows = _render(result)
    assert "Idle" in text
    assert "(stale)" in rows["Coverage updated"]
    assert rows["Eligible creators without a job"] == "927,000"


def test_stuck_processing_without_ready_jobs_is_not_healthy():
    result = _fetch(
        _row(
            ready_jobs=0,
            oldest_ready_at=None,
            oldest_processing_at=_ago(CREATOR_SYNC_STALL_HOURS + 1),
            last_successful_sync_at=None,
        )
    )
    text, _ = _render(result)
    assert "Stalled" in text


def test_failed_query_renders_every_metric_unavailable():
    client = MagicMock()
    client.rpc.side_effect = RuntimeError("RPC unavailable")
    result = _fetch_creator_sync_health(client, NOW)
    text, rows = _render(result)
    assert "Health metrics unavailable" in text
    assert set(rows) == {
        "Ready jobs",
        "Retry-delayed jobs",
        "Processing jobs",
        "Oldest ready wait",
        "Oldest processing age",
        "Eligible creators without a job",
        "Oldest eligible wait",
        "Coverage updated",
        "Coverage minimum subscribers",
        "Last successful sync",
    }
    assert all(value == "Unavailable" for value in rows.values())
