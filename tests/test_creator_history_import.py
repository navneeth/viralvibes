import asyncio
import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from starlette.testclient import TestClient

import db
import main
from routes.creator_history import import_creator_metric_history_route


VALID_IMPORT = {
    "channel_id": "UCabcdefghijklmnopqrstuv",
    "source_label": "Example Chart Vendor",
    "source_url": "https://example.com/chart?token=redacted",
    "rights_attested": True,
    "rights_basis": "Contract permits metric export and display.",
    "points": [
        {
            "sampled_at": "2026-10-01T00:00:00Z",
            "subscriber_count": 1_200_000,
            "view_count": 45_000_000,
        }
    ],
}


def test_history_import_route_requires_dedicated_bearer_token(monkeypatch):
    monkeypatch.delenv("CREATOR_HISTORY_IMPORT_TOKEN", raising=False)

    response = TestClient(main.app).post("/api/admin/creator-history/import", json=VALID_IMPORT)

    assert response.status_code == 503
    assert response.json()["error"] == "history import is not configured"


def test_history_import_route_rejects_missing_or_wrong_bearer(monkeypatch):
    monkeypatch.setenv("CREATOR_HISTORY_IMPORT_TOKEN", "test-import-token")

    client = TestClient(main.app)
    missing = client.post("/api/admin/creator-history/import", json=VALID_IMPORT)
    wrong = client.post(
        "/api/admin/creator-history/import",
        headers={"Authorization": "Bearer wrong-token"},
        json=VALID_IMPORT,
    )

    assert missing.status_code == 401
    assert wrong.status_code == 401
    assert missing.json()["error"] == "unauthorized"


def test_history_import_route_rejects_large_content(monkeypatch):
    monkeypatch.setenv("CREATOR_HISTORY_IMPORT_TOKEN", "test-import-token")

    response = TestClient(main.app).post(
        "/api/admin/creator-history/import",
        headers={
            "Authorization": "Bearer test-import-token",
            "Content-Length": "1000001",
        },
        content=b"{}",
    )

    assert response.status_code == 413
    assert response.json()["error"] == "request body exceeds 1 MB"


def test_history_import_route_upserts_valid_points(monkeypatch):
    monkeypatch.setenv("CREATOR_HISTORY_IMPORT_TOKEN", "test-import-token")
    db_client = MagicMock()
    db_client.rpc.return_value.execute.return_value = SimpleNamespace(
        data={"status": "imported", "points_inserted": 1}
    )
    monkeypatch.setattr(db, "supabase_client", db_client)

    response = TestClient(main.app).post(
        "/api/admin/creator-history/import",
        headers={"Authorization": "Bearer test-import-token"},
        json=VALID_IMPORT,
    )

    assert response.status_code == 200
    assert response.json()["points_submitted"] == 1
    assert response.json()["points_inserted"] == 1
    assert response.json()["retention_basis"] == "public_api_30d"
    rpc_name, rpc_args = db_client.rpc.call_args.args
    assert rpc_name == "import_creator_metric_snapshots"
    assert rpc_args["p_channel_id"] == VALID_IMPORT["channel_id"]
    assert rpc_args["p_rows"][0]["source_url"] == "https://example.com/chart"


def test_history_import_route_returns_not_found_for_archived_or_unknown_channel(monkeypatch):
    monkeypatch.setenv("CREATOR_HISTORY_IMPORT_TOKEN", "test-import-token")
    db_client = MagicMock()
    db_client.rpc.return_value.execute.return_value = SimpleNamespace(
        data={"status": "not_found", "points_inserted": 0}
    )
    monkeypatch.setattr(db, "supabase_client", db_client)

    response = TestClient(main.app).post(
        "/api/admin/creator-history/import",
        headers={"Authorization": "Bearer test-import-token"},
        json=VALID_IMPORT,
    )

    assert response.status_code == 404
    assert response.json()["error"] == "eligible creator channel not found"


@pytest.mark.parametrize(
    "payload,match",
    [
        ({**VALID_IMPORT, "rights_attested": False}, "rights_attested"),
        ({**VALID_IMPORT, "points": []}, "points"),
        ({**VALID_IMPORT, "source_url": "http://example.com/chart"}, "HTTPS"),
        ({**VALID_IMPORT, "source_url": "https://example.com:bad/chart"}, "valid HTTPS URL"),
        ({**VALID_IMPORT, "source_url": "https://example.com:65536/chart"}, "valid HTTPS URL"),
        (
            {
                **VALID_IMPORT,
                "points": [
                    {
                        "sampled_at": "0001-01-01T00:00:00+23:59",
                        "view_count": 1,
                    }
                ],
            },
            "valid ISO-8601",
        ),
    ],
)
def test_history_import_route_rejects_invalid_payload(monkeypatch, payload, match):
    monkeypatch.setenv("CREATOR_HISTORY_IMPORT_TOKEN", "test-import-token")

    response = TestClient(main.app).post(
        "/api/admin/creator-history/import",
        headers={"Authorization": "Bearer test-import-token"},
        json=payload,
    )

    assert response.status_code == 400
    assert match in response.json()["error"]


def test_history_import_route_rejects_large_stream_without_content_length(monkeypatch):
    monkeypatch.setenv("CREATOR_HISTORY_IMPORT_TOKEN", "test-import-token")

    async def oversized_stream():
        yield b"x" * 1_000_001

    request = SimpleNamespace(
        headers={"authorization": "Bearer test-import-token"},
        stream=oversized_stream,
    )
    response = asyncio.run(import_creator_metric_history_route(request))

    assert response.status_code == 413
    assert json.loads(response.body)["error"] == "request body exceeds 1 MB"


def test_history_import_route_rejects_non_object_json(monkeypatch):
    monkeypatch.setenv("CREATOR_HISTORY_IMPORT_TOKEN", "test-import-token")

    response = TestClient(main.app).post(
        "/api/admin/creator-history/import",
        headers={"Authorization": "Bearer test-import-token"},
        content=b"[]",
    )

    assert response.status_code == 400
    assert response.json()["error"] == "JSON body must be an object"


def test_history_import_route_rejects_non_ascii_bearer_token(monkeypatch):
    monkeypatch.setenv("CREATOR_HISTORY_IMPORT_TOKEN", "test-import-token")
    request = SimpleNamespace(headers={"authorization": "Bearer café"})

    response = asyncio.run(import_creator_metric_history_route(request))

    assert response.status_code == 401
    assert json.loads(response.body)["error"] == "unauthorized"


def test_history_import_route_rejects_ambiguous_channel(monkeypatch):
    monkeypatch.setenv("CREATOR_HISTORY_IMPORT_TOKEN", "test-import-token")
    db_client = MagicMock()
    db_client.rpc.return_value.execute.return_value = SimpleNamespace(
        data={"status": "ambiguous", "points_inserted": 0}
    )
    monkeypatch.setattr(db, "supabase_client", db_client)

    response = TestClient(main.app).post(
        "/api/admin/creator-history/import",
        headers={"Authorization": "Bearer test-import-token"},
        json=VALID_IMPORT,
    )

    assert response.status_code == 409
    assert "multiple eligible creators" in response.json()["error"]


def test_import_migration_locks_eligible_creator_and_inserts_atomically():
    from pathlib import Path

    migration = (
        Path(__file__).parents[1] / "db/migrations/123_creator_history_import_atomic.sql"
    ).read_text(encoding="utf-8")

    assert "creator.availability_status IS DISTINCT FROM 'unavailable'" in migration
    assert "creator.channel_name IS NOT NULL" in migration
    assert "creator.sync_status IN ('synced', 'synced_partial')" in migration
    assert "FOR UPDATE OF creator" in migration
    assert "ON CONFLICT (creator_id, sampled_at, source_key) DO NOTHING" in migration
    assert "TO service_role" in migration
