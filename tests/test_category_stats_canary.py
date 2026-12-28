import json
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import httpx
import pytest
from supabase import create_client
from supabase.client import ClientOptions

import db
import secrets_loader
from worker.category_stats_canary import main, run_canary


def _stats():
    metric = {"min": 1, "p25": 2, "median": 3, "p75": 4, "max": 5}
    return {
        "count": 2,
        "subscribers": metric,
        "views": metric,
        "engagement": metric,
        "monthly_uploads": metric,
    }


@pytest.mark.parametrize(
    "category",
    [
        "Trailers",
        "News & Politics",
        "Film & Animation",
        "Travel & Events",
        "Howto & Style",
        "Education",
        "Entertainment",
    ],
)
def test_canary_runs_one_read_only_request(caplog, category):
    client = MagicMock()
    client.rpc.return_value.execute.return_value = SimpleNamespace(data=_stats())

    with caplog.at_level("INFO", logger="vv_category_stats_canary"):
        run_canary(client, category)

    client.rpc.assert_called_once_with("get_category_box_stats", {"p_category": category})
    client.rpc.return_value.execute.assert_called_once_with()
    client.table.assert_not_called()
    assert "2 creators" in caplog.text
    assert "Request finished after" in caplog.text


def test_canary_uses_postgrest_rpc_without_cache_request():
    requests = []

    def handle(request):
        requests.append(request)
        return httpx.Response(200, json=_stats())

    http = httpx.Client(transport=httpx.MockTransport(handle))
    client = create_client(
        "https://example.supabase.co",
        "test-key",
        options=ClientOptions(httpx_client=http),
    )
    run_canary(client, "Trailers")

    assert len(requests) == 1
    assert requests[0].method == "POST"
    assert requests[0].url.path == "/rest/v1/rpc/get_category_box_stats"
    assert json.loads(requests[0].content) == {"p_category": "Trailers"}


def test_canary_does_not_retry_failed_request():
    client = MagicMock()
    client.rpc.return_value.execute.side_effect = TimeoutError("request timed out")

    with pytest.raises(TimeoutError, match="timed out"):
        run_canary(client, "Trailers")

    client.rpc.return_value.execute.assert_called_once_with()
    client.table.assert_not_called()


@pytest.mark.parametrize("data", [None, {"count": 0}, {"count": 2}])
def test_canary_rejects_invalid_results(data):
    client = MagicMock()
    client.rpc.return_value.execute.return_value = SimpleNamespace(data=data)

    with pytest.raises(RuntimeError, match="Invalid or empty"):
        run_canary(client, "Trailers")
    client.table.assert_not_called()


def test_canary_rejects_unapproved_category():
    client = MagicMock()
    with pytest.raises(ValueError, match="not approved"):
        run_canary(client, "People & Blogs")
    client.rpc.assert_not_called()


def test_canary_requires_service_key(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["canary", "--category", "Trailers"])
    monkeypatch.setattr(secrets_loader, "load_secrets", lambda: None)
    monkeypatch.delenv("SUPABASE_SERVICE_KEY", raising=False)
    init = MagicMock()
    monkeypatch.setattr(db, "init_supabase", init)

    with pytest.raises(RuntimeError, match="SUPABASE_SERVICE_KEY"):
        main()
    init.assert_not_called()
