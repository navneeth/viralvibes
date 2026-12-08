import asyncio
import json
from unittest.mock import AsyncMock, MagicMock

from scripts.channel_summary_audit import (
    fetch_channel,
    make_model_result,
    model_cache_path,
    validate_summary,
    verify_extraction,
)
from scripts.channel_summary_dashboard import dashboard
from services.channel_utils import YouTubeResolver


def _channel():
    return {
        "handle": "@testcreator",
        "creator_id": "UC1234567890123456789012",
        "title": "Test Creator",
        "description": "A channel about practical science and experiments.",
        "videos": [
            {"evidence_id": "video:abcdefghijk", "title": "Testing a Simple Physics Experiment"},
            {"evidence_id": "video:abcdefghijl", "title": "How This Science Experiment Works"},
        ],
    }


def test_extraction_requires_two_real_video_evidence_ids():
    channel = _channel()
    raw = json.dumps(
        {
            "topics": [
                {
                    "topic": "Science experiments",
                    "evidence_ids": ["video:abcdefghijk", "video:abcdefghijl"],
                },
                {"topic": "Unsupported topic", "evidence_ids": ["video:not-real"]},
            ],
            "formats": [],
        }
    )

    result = verify_extraction(channel, raw)

    assert result["topics"] == [
        {
            "topic": "Science experiments",
            "evidence_ids": ["video:abcdefghijk", "video:abcdefghijl"],
        }
    ]
    assert result["dropped"] == 1


def test_summary_rejects_unknown_evidence_ids_and_keeps_cited_claims():
    channel = _channel()
    result = validate_summary(
        json.dumps(
            {
                "claims": [
                    {
                        "text": "The channel covers experiments.",
                        "evidence_ids": ["video:abcdefghijk"],
                    },
                    {"text": "It is based in Canada.", "evidence_ids": ["made-up"]},
                ]
            }
        ),
        channel,
    )

    assert result["claims"] == [
        {"text": "The channel covers experiments.", "evidence_ids": ["video:abcdefghijk"]}
    ]
    assert result["dropped"] == 1


def test_model_cache_path_changes_when_evidence_changes(tmp_path):
    channel = _channel()
    first = model_cache_path(tmp_path, "qwen3b", "model-a", channel)
    channel["videos"][0]["title"] = "A different title"
    second = model_cache_path(tmp_path, "qwen3b", "model-a", channel)

    assert first != second


def test_model_cache_path_changes_when_model_revision_changes(tmp_path):
    channel = _channel()
    first = model_cache_path(tmp_path, "qwen3b", "model-a", channel, "commit-a")
    second = model_cache_path(tmp_path, "qwen3b", "model-a", channel, "commit-b")

    assert first != second


class _Resolver:
    async def resolve_handle_to_channel_id(self, _handle):
        return "UC1234567890123456789012"

    async def get_channel_data(self, _channel_id):
        return {
            "channel_name": "Test Creator",
            "channel_description": "Description",
            "channel_url": "https://youtube.com/channel/UC1234567890123456789012",
            "uploads_playlist_id": "UU1234567890123456789012",
        }

    async def get_recent_upload_evidence(self, *_args, **_kwargs):
        return [{"evidence_id": f"video:{index}", "title": "Example"} for index in range(10)]


def test_fetch_channel_uses_resolver_and_marks_sufficient_sample():
    result = asyncio.run(fetch_channel("@testcreator", _Resolver()))

    assert result["status"] == "ok"
    assert result["creator_id"] == "UC1234567890123456789012"
    assert len(result["videos"]) == 10


def test_model_result_without_embedder_is_explicitly_review_only():
    result = make_model_result(
        _channel(),
        {"topics": [], "formats": [], "dropped": 0},
        {
            "claims": [
                {
                    "text": "The channel covers experiments.",
                    "evidence_ids": ["video:abcdefghijk"],
                }
            ],
            "dropped": 0,
        },
        None,
        "example/model",
    )

    assert result["support_score"] is None
    assert result["sentence_scores"][0]["flagged"] is True
    assert result["review_only_metrics"] is True


def test_recent_upload_evidence_filters_unusable_items():
    resolver = YouTubeResolver(api_key="test-key")
    youtube = MagicMock()
    resolver._get_youtube_client = MagicMock(return_value=youtube)
    resolver._execute_async = AsyncMock(
        return_value={
            "items": [
                {
                    "contentDetails": {"videoId": "abcdefghijk"},
                    "snippet": {
                        "title": "A real upload",
                        "description": "Evidence description",
                        "publishedAt": "2026-01-01T00:00:00Z",
                    },
                },
                {
                    "contentDetails": {"videoId": "abcdefghijl"},
                    "snippet": {"title": "Private video"},
                },
                {"contentDetails": {}, "snippet": {"title": "No video ID"}},
            ]
        }
    )

    result = asyncio.run(
        resolver.get_recent_upload_evidence("UC1234567890123456789012", max_results=30)
    )

    assert result == [
        {
            "evidence_id": "video:abcdefghijk",
            "video_id": "abcdefghijk",
            "title": "A real upload",
            "description": "Evidence description",
            "published_at": "2026-01-01T00:00:00Z",
            "url": "https://www.youtube.com/watch?v=abcdefghijk",
        }
    ]
    resolver._execute_async.assert_awaited_once()
    youtube.playlistItems.return_value.list.assert_called_once_with(
        part="snippet,contentDetails",
        playlistId="UU1234567890123456789012",
        maxResults=30,
    )


def test_dashboard_writes_shards_and_skips_on_first_page(tmp_path):
    rows = [
        {"handle": "@one", "title": "One", "models": {}, "evidence": [], "wiki": None},
        {"handle": "@two", "title": "Two", "models": {}, "evidence": [], "wiki": None},
    ]
    skipped = [{"handle": "@skip", "status": "insufficient_data"}]

    files = dashboard(rows, skipped, ["qwen3b"], tmp_path, shard=1)

    assert [path.name for path in files] == ["dashboard.html", "dashboard-2.html"]
    assert "@skip" in files[0].read_text(encoding="utf-8")
    assert "@skip" not in files[1].read_text(encoding="utf-8")
    assert all("__DATA__" not in path.read_text(encoding="utf-8") for path in files)
