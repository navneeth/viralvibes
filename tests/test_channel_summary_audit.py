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
    fetch_channel,
    fetch_wikipedia,
    make_model_result,
    model_cache_path,
    summary_prompt,
    validate_summary,
    validate_summary_detailed,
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
                {
                    "topic": "Mixed invented evidence",
                    "evidence_ids": ["video:abcdefghijk", "video:invented"],
                },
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
    assert result["dropped"] == 2


def test_summary_is_one_creator_paragraph_with_valid_citations():
    channel = _channel()
    result = validate_summary(
        json.dumps(
            {
                "summary": "The channel covers practical science and experiments.",
                "evidence_ids": ["description:0", "video:abcdefghijk"],
            }
        ),
        channel,
    )

    assert result["summary"] == "The channel covers practical science and experiments."
    assert result["summary_evidence_ids"] == ["description:0", "video:abcdefghijk"]
    assert len(result["claims"]) == 1


def test_summary_accepts_uncited_creator_text_as_unverified_draft():
    result, error = validate_summary_detailed(
        "This creator makes videos about practical science.", _channel()
    )

    assert result["summary"] == "This creator makes videos about practical science."
    assert result["citation_status"] == "not_required"
    assert error is None
    assert result["claims"] == []

    model_result = make_model_result(_channel(), result, None, "example/model")
    assert model_result["summary"] == result["summary"]
    assert model_result["review_required"] is False
    assert model_result["status"] == "ok"
    assert model_result["publication_status"] == "draft"
    assert model_result["verification_status"] == "unverified_model_knowledge"
    assert model_result["sentence_scores"] == []
    assert model_result["support_score"] is None


def test_summary_prompt_does_not_require_citations():
    prompt = summary_prompt(_channel())

    assert "No citations or evidence IDs are needed" in prompt
    assert "pretrained knowledge" in prompt
    assert "plain-text summary" in prompt
    assert "no JSON or markdown" in prompt
    assert "return only json" not in prompt.lower()
    assert "output only json" not in prompt.lower()


@pytest.mark.parametrize(
    "raw",
    [
        "[adult swim] creates animated comedy and entertainment videos.",
        "The channel sometimes shows JSON-like text such as {} in its videos.",
    ],
)
def test_summary_accepts_bracketed_names_and_embedded_object_literals(raw):
    result, error = validate_summary_detailed(raw, _channel())

    assert result["summary"] == raw
    assert error is None


def test_summary_still_rejects_malformed_json_arrays():
    result, error = validate_summary_detailed('[{"summary": ', _channel())

    assert result is None
    assert error == "response was malformed JSON rather than a plain summary"


def test_summary_reports_malformed_json_without_losing_failure_reason():
    result, error = validate_summary_detailed('{"summary": ', _channel())

    assert result is None
    assert error == "response was malformed JSON rather than a plain summary"


def test_summary_ignores_unknown_optional_citations_but_keeps_text():
    result, error = validate_summary_detailed(
        json.dumps({"summary": "A creator profile summary.", "evidence_ids": ["made-up"]}),
        _channel(),
    )

    assert result["summary"] == "A creator profile summary."
    assert result["summary_evidence_ids"] == []
    assert result["citation_status"] == "optional_unrecognized"
    assert error is None
    assert result["claims"] == []

    model_result = make_model_result(_channel(), result, None, "example/model")
    assert model_result["sentence_scores"] == []
    assert model_result["support_score"] is None
    assert model_result["review_required"] is False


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


def test_wikipedia_discards_unrelated_title_match():
    response = SimpleNamespace(
        raise_for_status=lambda: None,
        json=lambda: {
            "query": {
                "pages": [{"title": "JVC GR-C1", "extract": "Unrelated camera page", "pageid": 123}]
            }
        },
    )
    session = SimpleNamespace(get=lambda *_args, **_kwargs: response)

    result = fetch_wikipedia(_channel(), session=session)

    assert result == {"status": "unverified", "title_overlap": False}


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
            "summary": "The channel covers experiments.",
            "summary_evidence_ids": ["video:abcdefghijk"],
            "citation_status": "valid",
            "claims": [
                {"text": "The channel covers experiments.", "evidence_ids": ["video:abcdefghijk"]}
            ],
            "dropped": 0,
        },
        None,
        "example/model",
    )

    assert result["support_score"] is None
    assert result["sentence_scores"][0]["flagged"] is True
    assert result["review_only_metrics"] is True
    assert result["summary"] == "The channel covers experiments."
    assert result["publication_status"] == "draft"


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


def test_exact_handle_api_errors_propagate():
    resolver = YouTubeResolver(api_key="test-key")
    youtube = MagicMock()
    resolver._get_youtube_client = MagicMock(return_value=youtube)
    resolver._execute_async = AsyncMock(
        side_effect=HttpError(
            resp=SimpleNamespace(status=503, reason="Temporary"),
            content=b"temporary outage",
        )
    )

    with pytest.raises(HttpError):
        asyncio.run(resolver.resolve_handle_to_channel_id("@testcreator"))

    youtube.channels.return_value.list.assert_called_once_with(
        part="id,snippet", forHandle="testcreator"
    )
    resolver._execute_async.assert_awaited_once()


def test_discovery_uses_name_search_only_after_exact_filters_miss():
    resolver = YouTubeResolver(api_key="test-key")
    youtube = MagicMock()
    resolver._get_youtube_client = MagicMock(return_value=youtube)
    channel_id = "UC1234567890123456789012"
    resolver._execute_async = AsyncMock(
        side_effect=[
            {"items": []},
            {"items": []},
            {"items": [{"id": {"channelId": channel_id}}]},
        ]
    )

    result = asyncio.run(resolver.discover_channel_by_name("Example Creator"))

    assert result == channel_id
    assert [call.kwargs for call in youtube.channels.return_value.list.call_args_list] == [
        {"part": "id,snippet", "forHandle": "Example Creator"},
        {"part": "id,snippet", "forUsername": "Example Creator"},
    ]
    youtube.search.return_value.list.assert_called_once_with(
        part="snippet", q="Example Creator", type="channel", maxResults=1
    )
    assert resolver._execute_async.await_count == 3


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


def test_dashboard_renders_unverified_model_knowledge_summary(tmp_path):
    row = {
        "handle": "@creator",
        "title": "Creator",
        "models": {
            "qwen3b": {
                "status": "ok",
                "review_required": False,
                "publication_status": "draft",
                "verification_status": "unverified_model_knowledge",
                "summary": "A creator profile summary.",
                "sentence_scores": [],
            }
        },
        "evidence": [],
        "wiki": None,
    }

    page = dashboard([row], [], ["qwen3b"], tmp_path)[0].read_text(encoding="utf-8")

    assert "A creator profile summary." in page
    assert "Unverified · model knowledge" in page
    assert "draft" in page
