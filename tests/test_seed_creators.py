import asyncio
import csv
from unittest.mock import AsyncMock, MagicMock

from scripts import seed_creators
from services.channel_utils import ChannelIDValidator


def test_csv_plain_name_uses_name_discovery(tmp_path, monkeypatch):
    csv_path = tmp_path / "creators.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=["Channel Name"])
        writer.writeheader()
        writer.writerow({"Channel Name": "Example Creator"})

    resolver = MagicMock()
    resolver.resolve_handle_to_channel_id = AsyncMock()
    resolver.discover_channel_by_name = AsyncMock(return_value="UC1234567890123456789012")
    monkeypatch.setattr(seed_creators.random, "shuffle", lambda rows: None)

    creators, stats = asyncio.run(
        seed_creators.resolve_csv(
            str(csv_path),
            resolver,
            ChannelIDValidator(),
            quota_budget=seed_creators._SEARCH_COST,
        )
    )

    assert [creator.channel_id for creator in creators] == ["UC1234567890123456789012"]
    resolver.discover_channel_by_name.assert_awaited_once_with("Example Creator")
    resolver.resolve_handle_to_channel_id.assert_not_awaited()
    assert stats.quota_units_used == seed_creators._SEARCH_COST
