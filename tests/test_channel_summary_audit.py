import asyncio
import json
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from googleapiclient.errors import HttpError

from scripts.channel_summary_audit import (
    _atomic_json_write,
    _cache_key,
    aggregate_knowledge_reviews,
    aggregate_pairwise_reviews,
    build_pairwise_review_records,
    evidence_for_channel,
    fetch_channel,
    knowledge_prompt,
    make_model_result,
    model_cache_path,
    summary_prompt,
    validate_knowledge_probe,
    validate_summary,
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


def test_summary_rejects_unknown_evidence_ids_and_keeps_cited_claims():
    channel = _channel()
    result = validate_summary(
        json.dumps(
            {
                "summary": {
                    "text": "A practical science channel focused on experiments.",
                    "evidence_ids": ["description:0", "video:abcdefghijk"],
                },
                "known_for": [
                    {
                        "text": "The channel covers experiments.",
                        "evidence_ids": ["video:abcdefghijk"],
                    },
                    {"text": "It is based in Canada.", "evidence_ids": ["made-up"]},
                    {
                        "text": "Mixed invented evidence.",
                        "evidence_ids": ["video:abcdefghijk", "made-up"],
                    },
                ],
                "content_focus": [],
                "formats": [],
            }
        ),
        channel,
    )

    assert result["summary"] == "A practical science channel focused on experiments."
    assert result["known_for"] == [
        {"text": "The channel covers experiments.", "evidence_ids": ["video:abcdefghijk"]}
    ]
    assert result["dropped"] == 2


def test_summary_prompt_requests_cited_creator_profile_without_overclaiming():
    prompt = summary_prompt(_channel())

    assert '"summary":{"text":str,"evidence_ids":[str]}' in prompt
    assert '"known_for"' in prompt
    assert '"content_focus"' in prompt
    assert "Do not claim fame" in prompt
    assert "Candidate topic labels" not in prompt


def test_video_descriptions_are_included_as_evidence():
    channel = _channel()
    channel["videos"][0].update(
        video_id="abcdefghijk",
        description="A detailed walkthrough of the experiment setup.",
    )

    evidence = evidence_for_channel(channel)

    assert {
        "evidence_id": "video-description:abcdefghijk",
        "text": "A detailed walkthrough of the experiment setup.",
        "kind": "video_description",
        "url": None,
        "published_at": None,
    } in evidence


def test_knowledge_probe_is_closed_book_and_validated():
    prompt = knowledge_prompt(_channel())
    result = validate_knowledge_probe(
        json.dumps(
            {
                "recognition": "known",
                "known_for": ["Technology reviews"],
                "confidence": "medium",
            }
        )
    )

    assert "@testcreator" in prompt
    assert "practical science and experiments" not in prompt
    assert "Do not browse" in prompt
    assert result["recognition"] == "known"
    assert validate_knowledge_probe('{"recognition":"guess","known_for":[],"confidence":"high"}') is None


def test_blinded_pairwise_reviews_keep_model_key_separate_and_aggregate_scores():
    rows = [
        {
            "handle": "@testcreator",
            "creator_id": "UC1234567890123456789012",
            "title": "Test Creator",
            "evidence": [{"evidence_id": "video:1", "text": "Testing a Simple Physics Experiment"}],
            "models": {
                "small-model": {
                    "status": "ok",
                    "summary": "A science channel.",
                    "known_for": [],
                    "content_focus": [],
                    "profile_formats": [],
                },
                "large-model": {
                    "status": "ok",
                    "summary": "A channel about experiments.",
                    "known_for": [],
                    "content_focus": [],
                    "profile_formats": [],
                },
            },
        }
    ]

    reviews, key = build_pairwise_review_records(rows, ["small-model", "large-model"], seed=2)
    reviews[0].update(
        preferred="A",
        accuracy_A="5",
        accuracy_B="3",
        coverage_A="4",
        coverage_B="4",
        clarity_A="4",
        clarity_B="2",
    )

    scores = aggregate_pairwise_reviews(reviews, key)
    winner = key[0]["model_A"]
    winning_score = next(score for score in scores if score["model"] == winner)
    losing_score = next(score for score in scores if score["model"] != winner)

    assert len(reviews) == 1
    assert "small-model" not in reviews[0]
    assert "large-model" not in reviews[0]
    assert "video:1" in reviews[0]["evidence"]
    assert winning_score["wins"] == 1
    assert winning_score["win_rate"] == 1.0
    assert losing_score["losses"] == 1


def test_knowledge_reviews_aggregate_separately_from_summary_preferences():
    leaderboard = aggregate_knowledge_reviews(
        [
            {"model": "model-a", "benchmark_match": "match"},
            {"model": "model-a", "benchmark_match": "partial"},
            {"model": "model-a", "benchmark_match": "miss"},
            {"model": "model-b", "benchmark_match": ""},
        ]
    )

    assert leaderboard == [
        {
            "model": "model-a",
            "match": 1,
            "partial": 1,
            "miss": 1,
            "reviewed": 3,
            "match_rate": 0.5,
        }
    ]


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


def test_cache_key_distinguishes_handles_that_share_a_slug():
    assert _cache_key("@a/b") != _cache_key("@a?b")


def test_atomic_cache_writes_are_unique_and_older_fetches_do_not_win(tmp_path):
    path = tmp_path / "channel.json"
    _atomic_json_write(path, {"fetched_at": "2026-12-08T12:00:00+00:00", "value": "new"})
    _atomic_json_write(path, {"fetched_at": "2026-12-08T11:00:00+00:00", "value": "old"})

    def write(index):
        _atomic_json_write(path, {"value": index})

    with ThreadPoolExecutor(max_workers=8) as executor:
        list(executor.map(write, range(32)))

    assert json.loads(path.read_text(encoding="utf-8"))["value"] in range(32)
    assert not list(tmp_path.glob("*.tmp"))
    assert (tmp_path / ".cache-write.lock").exists()


class _Resolver:
    def __init__(self):
        self.video_request = None

    async def resolve_handle_to_channel_id(self, _handle):
        return "UC1234567890123456789012"

    async def get_channel_data(self, _channel_id):
        return {
            "channel_name": "Test Creator",
            "channel_description": "Description",
            "channel_url": "https://youtube.com/channel/UC1234567890123456789012",
            "uploads_playlist_id": "UU1234567890123456789012",
        }

    async def get_recent_upload_evidence(self, channel_id, uploads_playlist_id, max_results):
        self.video_request = (channel_id, uploads_playlist_id, max_results)
        return [{"evidence_id": f"video:{index}", "title": "Example"} for index in range(10)]


def test_fetch_channel_uses_resolver_and_marks_sufficient_sample():
    resolver = _Resolver()
    result = asyncio.run(fetch_channel("@testcreator", resolver))

    assert result["status"] == "ok"
    assert result["creator_id"] == "UC1234567890123456789012"
    assert len(result["videos"]) == 10
    assert resolver.video_request == (
        "UC1234567890123456789012",
        "UU1234567890123456789012",
        30,
    )


def test_fetch_channel_does_not_store_request_uri_or_api_key(tmp_path):
    class _FailingResolver:
        async def resolve_handle_to_channel_id(self, _handle):
            return "UC1234567890123456789012"

        async def get_channel_data(self, _channel_id):
            raise RuntimeError("https://youtube.example/request?key=secret-key")

    result = asyncio.run(fetch_channel("@testcreator", _FailingResolver()))

    assert result["status"] == "error"
    assert "secret-key" not in result["error"]
    assert "youtube.example" not in result["error"]


@pytest.mark.parametrize("n_videos", [0, 51, True])
def test_fetch_channel_rejects_invalid_sample_limits(n_videos):
    with pytest.raises(ValueError, match="n_videos"):
        asyncio.run(fetch_channel("@testcreator", _Resolver(), n_videos=n_videos))


def test_model_result_without_embedder_is_explicitly_review_only():
    result = make_model_result(
        _channel(),
        {
            "summary": "A practical science channel focused on experiments.",
            "summary_evidence_ids": ["description:0", "video:abcdefghijk"],
            "known_for": [
                {"text": "Practical science experiments", "evidence_ids": ["video:abcdefghijk"]}
            ],
            "content_focus": [
                {"text": "Hands-on physics demonstrations", "evidence_ids": ["video:abcdefghijk"]}
            ],
            "formats": [
                {"text": "Step-by-step experiments", "evidence_ids": ["video:abcdefghijl"]}
            ],
            "claims": [
                {
                    "text": "A practical science channel focused on experiments.",
                    "evidence_ids": ["description:0", "video:abcdefghijk"],
                    "section": "summary",
                },
                {
                    "text": "Practical science experiments",
                    "evidence_ids": ["video:abcdefghijk"],
                    "section": "known_for",
                },
                {
                    "text": "Hands-on physics demonstrations",
                    "evidence_ids": ["video:abcdefghijk"],
                    "section": "content_focus",
                },
                {
                    "text": "Step-by-step experiments",
                    "evidence_ids": ["video:abcdefghijl"],
                    "section": "formats",
                },
            ],
            "dropped": 0,
        },
        None,
        "example/model",
    )

    assert result["support_score"] is None
    assert result["sentence_scores"][0]["flagged"] is True
    assert result["review_only_metrics"] is True
    assert result["summary"] == "A practical science channel focused on experiments."
    assert result["known_for"][0]["text"] == "Practical science experiments"
    assert result["content_focus"][0]["text"] == "Hands-on physics demonstrations"
    assert result["profile_formats"][0]["text"] == "Step-by-step experiments"
    assert result["sentence_scores"][1]["sentence"].startswith("Known for:")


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
        maxResults=50,
    )


def test_youtube_resolver_uses_finite_http_timeout(monkeypatch):
    from services import channel_utils

    build = MagicMock(return_value=object())
    monkeypatch.setattr(channel_utils, "build", build)
    resolver = YouTubeResolver(api_key="test-key")

    resolver._get_youtube_client()

    assert build.call_args.kwargs["http"].timeout == channel_utils.YOUTUBE_HTTP_TIMEOUT_SECONDS


def test_handle_search_api_errors_propagate():
    resolver = YouTubeResolver(api_key="test-key")
    youtube = MagicMock()
    resolver._get_youtube_client = MagicMock(return_value=youtube)
    resolver._execute_async = AsyncMock(
        side_effect=[
            {"items": []},
            {"items": []},
            HttpError(
                resp=SimpleNamespace(status=503, reason="Temporary"),
                content=b"temporary outage",
            ),
        ]
    )

    with pytest.raises(HttpError):
        asyncio.run(resolver.resolve_handle_to_channel_id("@testcreator"))


def test_recent_upload_evidence_pages_past_private_entries():
    resolver = YouTubeResolver(api_key="test-key")
    youtube = MagicMock()
    resolver._get_youtube_client = MagicMock(return_value=youtube)
    resolver._execute_async = AsyncMock(
        side_effect=[
            {
                "items": [
                    {
                        "contentDetails": {"videoId": f"private{index}"},
                        "snippet": {"title": "Private video"},
                    }
                    for index in range(50)
                ],
                "nextPageToken": "next-page",
            },
            {
                "items": [
                    {
                        "contentDetails": {"videoId": f"usable{index}"},
                        "snippet": {"title": f"Usable title {index}"},
                    }
                    for index in range(12)
                ]
            },
        ]
    )

    result = asyncio.run(
        resolver.get_recent_upload_evidence("UC1234567890123456789012", max_results=10)
    )

    assert len(result) == 10
    assert resolver._execute_async.await_count == 2
    requests = youtube.playlistItems.return_value.list.call_args_list
    assert requests[0].kwargs["maxResults"] == 50
    assert requests[1].kwargs["pageToken"] == "next-page"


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
    assert '"handle": "@one"' in files[0].read_text(encoding="utf-8")
    assert '"handle": "@two"' in files[1].read_text(encoding="utf-8")
    assert all("__DATA__" not in path.read_text(encoding="utf-8") for path in files)

    replacement = dashboard(rows[:1], [], ["qwen3b"], tmp_path, shard=1)
    assert len(replacement) == 1
    assert not (tmp_path / "dashboard-2.html").exists()


def test_dashboard_escapes_mixed_case_closing_script_tags(tmp_path):
    row = {
        "handle": "@xss",
        "title": "</ScRiPt><script>alert(1)</script>",
        "models": {},
        "evidence": [],
        "wiki": None,
    }

    page = dashboard([row], [], [], tmp_path)[0].read_text(encoding="utf-8")

    assert "</ScRiPt>" not in page
    assert r"\u003c/ScRiPt\u003e" in page


def test_dashboard_review_filter_accounts_for_review_required_without_flagged_scores(tmp_path):
    row = {
        "handle": "@review",
        "title": "Review me",
        "models": {
            "qwen3b": {
                "status": "ok",
                "review_required": True,
                "claims": [{"text": "Claim"}],
                "sentence_scores": [{"sentence": "Claim", "flagged": False, "support": 0.9}],
            }
        },
        "evidence": [],
        "wiki": None,
    }

    page = dashboard([row], [], ["qwen3b"], tmp_path)[0].read_text(encoding="utf-8")

    assert "result.review_required" in page
    assert "Review required" in page
