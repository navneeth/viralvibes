from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from starlette.testclient import TestClient

import db
import main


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
    db_client.table.return_value.select.return_value.eq.return_value.limit.return_value.execute.return_value = SimpleNamespace(
        data=[{"id": "creator-uuid", "archived_at": None}]
    )
    db_client.table.return_value.upsert.return_value.execute.return_value = SimpleNamespace(data=[])
    monkeypatch.setattr(db, "supabase_client", db_client)

    response = TestClient(main.app).post(
        "/api/admin/creator-history/import",
        headers={"Authorization": "Bearer test-import-token"},
        json=VALID_IMPORT,
    )

    assert response.status_code == 200
    assert response.json()["points_submitted"] == 1
    assert response.json()["retention_basis"] == "public_api_30d"
    upserted_rows = db_client.table.return_value.upsert.call_args.args[0]
    assert upserted_rows[0]["creator_id"] == "creator-uuid"
    assert upserted_rows[0]["source_url"] == "https://example.com/chart"
    assert db_client.table.return_value.upsert.call_args.kwargs["ignore_duplicates"] is True


def test_history_import_route_returns_not_found_for_archived_or_unknown_channel(monkeypatch):
    monkeypatch.setenv("CREATOR_HISTORY_IMPORT_TOKEN", "test-import-token")
    db_client = MagicMock()
    db_client.table.return_value.select.return_value.eq.return_value.limit.return_value.execute.return_value = SimpleNamespace(
        data=[]
    )
    monkeypatch.setattr(db, "supabase_client", db_client)

    response = TestClient(main.app).post(
        "/api/admin/creator-history/import",
        headers={"Authorization": "Bearer test-import-token"},
        json=VALID_IMPORT,
    )

    assert response.status_code == 404
    assert response.json()["error"] == "active creator channel not found"


@pytest.mark.parametrize(
    "payload,match",
    [
        ({**VALID_IMPORT, "rights_attested": False}, "rights_attested"),
        ({**VALID_IMPORT, "points": []}, "points"),
        ({**VALID_IMPORT, "source_url": "http://example.com/chart"}, "HTTPS"),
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
