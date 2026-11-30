from types import SimpleNamespace
from unittest.mock import MagicMock

from fasthtml.common import to_xml

import db
from components.modals import ExportModal
from views.my_dashboards import (
    _estimated_30_day_subscriber_growth,
    render_watchlist_pulse,
)


def test_watchlist_growth_is_normalized_to_30_days():
    assert (
        _estimated_30_day_subscriber_growth(
            {"subscribers_change_30d": 300, "growth_window_days": 15}
        )
        == 600
    )
    assert (
        _estimated_30_day_subscriber_growth(
            {"subscribers_change_30d": 300, "growth_window_days": 30}
        )
        == 300
    )
    assert (
        _estimated_30_day_subscriber_growth(
            {"subscribers_change_30d": 600, "growth_window_days": 60}
        )
        == 300
    )


def test_watchlist_growth_is_unavailable_for_unreliable_measurements():
    assert _estimated_30_day_subscriber_growth({}) is None
    assert (
        _estimated_30_day_subscriber_growth(
            {"subscribers_change_30d": 100, "growth_window_days": 6}
        )
        is None
    )
    assert (
        _estimated_30_day_subscriber_growth(
            {
                "subscribers_change_30d": 100,
                "growth_window_days": 30,
                "hidden_subscriber_count": True,
            }
        )
        is None
    )
    assert (
        _estimated_30_day_subscriber_growth(
            {
                "subscribers_change_30d": 100,
                "growth_window_days": 30,
                "sync_status": "synced_partial",
            }
        )
        is None
    )
    assert (
        _estimated_30_day_subscriber_growth(
            {"subscribers_change_30d": float("nan"), "growth_window_days": 30}
        )
        is None
    )


def test_watchlist_ranks_normalized_growth_and_discloses_estimate():
    creators = [
        {
            "channel_name": "Largest Raw Delta",
            "subscribers_change_30d": 900,
            "growth_window_days": 90,
            "primary_category": "Music",
        },
        {
            "channel_name": "Fastest Estimated Growth",
            "subscribers_change_30d": 400,
            "growth_window_days": 10,
        },
        {
            "channel_name": "Unavailable Growth",
            "subscribers_change_30d": None,
            "growth_window_days": None,
        },
    ]

    html = to_xml(render_watchlist_pulse(creators, "pro"))

    assert html.index("Fastest Estimated Growth") < html.index("Largest Raw Delta")
    assert html.index("Largest Raw Delta") < html.index("Unavailable Growth")
    assert "Estimated 30-day subscriber growth" in html
    assert "Your 50 most recently saved creators are ranked" in html
    assert "Estimated 30-day rate from a 10-day observation window." in html


def test_watchlist_uses_legacy_category_when_primary_category_is_empty():
    html = to_xml(
        render_watchlist_pulse(
            [
                {
                    "channel_name": "Creator",
                    "category": "Legacy Music",
                    "primary_category": "",
                }
            ],
            "pro",
        )
    )

    assert "Legacy Music" in html


def test_free_watchlist_pulse_shows_upgrade_gate():
    html = to_xml(render_watchlist_pulse([{"channel_name": "Private Saved Creator"}], "free"))

    assert "Available on Pro and Agency plans." in html
    assert 'href="/pricing"' in html
    assert "Private Saved Creator" not in html


def test_export_modal_accepts_plan_gate_and_hides_download_for_free_users():
    html = to_xml(ExportModal("dashboard-1", "Playlist", can_export=False))

    assert "Playlist exports are available on Pro and Agency plans." in html
    assert 'href="/export/dashboard-1/json"' not in html
    assert 'href="/pricing?upgrade=pro"' in html


def test_watchlist_query_fetches_growth_window_and_does_not_sort_raw_delta(monkeypatch):
    favourites_query = MagicMock()
    favourites_query.select.return_value = favourites_query
    favourites_query.eq.return_value = favourites_query
    favourites_query.order.return_value = favourites_query
    favourites_query.limit.return_value = favourites_query
    favourites_query.execute.return_value = SimpleNamespace(data=[{"creator_id": "creator-1"}])
    creators_query = MagicMock()
    creators_query.select.return_value = creators_query
    creators_query.in_.return_value = creators_query
    creators_query.execute.return_value = SimpleNamespace(data=[])
    client = MagicMock()
    client.table.side_effect = [favourites_query, creators_query]
    monkeypatch.setattr(db, "supabase_client", client)

    db.get_favourite_creators_with_stats("user-1", limit=50)

    favourites_query.order.assert_called_once_with("created_at", desc=True)
    selected_columns = creators_query.select.call_args.args[0]
    assert "growth_window_days" in selected_columns
    assert "hidden_subscriber_count" in selected_columns
    assert "category" in selected_columns
    creators_query.order.assert_not_called()


def test_watchlist_query_falls_back_when_growth_window_migration_is_pending(monkeypatch):
    favourites_query = MagicMock()
    favourites_query.select.return_value = favourites_query
    favourites_query.eq.return_value = favourites_query
    favourites_query.order.return_value = favourites_query
    favourites_query.limit.return_value = favourites_query
    favourites_query.execute.return_value = SimpleNamespace(data=[{"creator_id": "creator-1"}])

    creators_query = MagicMock()
    creators_query.select.return_value = creators_query
    creators_query.in_.return_value = creators_query
    creators_query.execute.side_effect = [
        Exception("Could not find the 'growth_window_days' column in the schema cache"),
        SimpleNamespace(data=[{"id": "creator-1", "category": "Music"}]),
    ]
    client = MagicMock()
    client.table.side_effect = [favourites_query, creators_query, creators_query]
    monkeypatch.setattr(db, "supabase_client", client)

    creators = db.get_favourite_creators_with_stats("user-1", limit=50)

    assert creators == [{"id": "creator-1", "category": "Music"}]
    fallback_columns = creators_query.select.call_args_list[1].args[0]
    assert "growth_window_days" not in fallback_columns
    assert "category" in fallback_columns
