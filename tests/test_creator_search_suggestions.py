from types import SimpleNamespace

from starlette.testclient import TestClient


def test_suggestion_helper_calls_bounded_rpc_and_returns_compact_creator_rows(monkeypatch):
    import db

    rpc_calls = []

    class RpcCall:
        def execute(self):
            return SimpleNamespace(
                data=[
                    {
                        "creator": {
                            "id": "creator-1",
                            "channel_name": "MrBeast",
                            "custom_url": "@mrbeast",
                            "current_subscribers": 529000000,
                        },
                        "match_type": "exact_handle",
                    },
                    {"creator": None, "match_type": "invalid"},
                ]
            )

    class Client:
        def rpc(self, name, params):
            rpc_calls.append((name, params))
            return RpcCall()

    monkeypatch.setattr(db, "supabase_client", Client())
    monkeypatch.setattr(
        db, "_db_execute_readonly_without_read_timeout", lambda operation: operation()
    )

    suggestions = db.get_creator_search_suggestions("  MrBeast  ", limit=50)

    assert rpc_calls == [("suggest_creators", {"p_search": "MrBeast", "p_limit": 8})]
    assert suggestions == [
        {
            "id": "creator-1",
            "channel_name": "MrBeast",
            "custom_url": "@mrbeast",
            "current_subscribers": 529000000,
            "match_type": "exact_handle",
        }
    ]


def test_suggestion_helper_skips_blank_and_zero_limit_requests(monkeypatch):
    import db

    class Client:
        def rpc(self, *_args, **_kwargs):
            raise AssertionError("RPC should not run")

    monkeypatch.setattr(db, "supabase_client", Client())

    assert db.get_creator_search_suggestions("   ") == []
    assert db.get_creator_search_suggestions("creator", limit=0) == []


def test_search_suggestion_endpoint_returns_canonical_profile_links(monkeypatch):
    import routes.creators as creator_routes
    import main

    monkeypatch.setattr(
        creator_routes,
        "get_creator_search_suggestions",
        lambda search, limit: [
            {
                "id": "creator-1",
                "channel_name": "MrBeast",
                "custom_url": "@mrbeast",
                "channel_thumbnail_url": None,
                "current_subscribers": 529000000,
                "match_type": "exact_handle",
            }
        ],
    )

    response = TestClient(main.app).get(
        "/creators/search-suggest?q=MrBeast",
        headers={"HX-Request": "true"},
    )

    assert response.status_code == 200
    assert 'id="creator-search-suggestions"' in response.text
    assert 'href="/creators/@mrbeast"' in response.text
    assert "MrBeast" in response.text
    assert "529.0M subscribers" in response.text
