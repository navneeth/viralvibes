"""Kaggle audit helpers for evidence-grounded channel summaries."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import random
import re
import tempfile
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from itertools import combinations
from pathlib import Path
from typing import Any
from urllib.parse import quote

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from services.youtube_errors import is_quota_exhausted_error

logger = logging.getLogger(__name__)

MODELS = {
    "qwen3b": "Qwen/Qwen2.5-3B-Instruct",
    "qwen1_5b": "Qwen/Qwen2.5-1.5B-Instruct",
    "phi35": "microsoft/Phi-3.5-mini-instruct",
    "smollm2": "HuggingFaceTB/SmolLM2-1.7B-Instruct",
}
DEFAULT_HANDLES = [
    "@mkbhd",
    "@veritasium",
    "@kurzgesagt",
    "@3blue1brown",
    "@vsauce",
    "@LinusTechTips",
    "@Computerphile",
    "@numberphile",
    "@CGPGrey",
    "@TomScottGo",
    "@minutephysics",
    "@SmarterEveryDay",
    "@vlogbrothers",
    "@crashcourse",
    "@MarkRober",
    "@NileRed",
    "@TheBackyardScientist",
    "@standupmaths",
    "@Wendoverproductions",
    "@RealEngineering",
    "@Fireship",
    "@Mrwhosetheboss",
    "@AliAbdaal",
    "@mattdavella",
    "@DoctorMike",
    "@hubermanlab",
    "@lexfridman",
    "@MrBeast",
    "@PewDiePie",
    "@markiplier",
    "@jacksepticeye",
    "@DanTDM",
    "@smosh",
    "@DudePerfect",
    "@GoodMythicalMorning",
    "@CaseyNeistat",
    "@emmachamberlain",
    "@ludwig",
    "@pokimane",
    "@Valkyrae",
    "@CoComelon",
    "@joerogan",
    "@JoshuaWeissman",
    "@babishculinaryuniverse",
    "@SORTEDfood",
    "@gordonramsay",
    "@buzzfeedtasty",
    "@NikkieTutorials",
    "@JennaMarbles",
    "@TechWithTim",
]

N_VIDEOS = 30
MIN_VIDEOS = 10
SUPPORT_THRESHOLD = 0.35
EMBEDDING_MODEL = "sentence-transformers/all-MiniLM-L6-v2"
PROMPT_VERSION = "creator-profile-plain-text-v1"
SCORING_VERSION = "cited-evidence-cosine-v1"
WIKIPEDIA_API = "https://en.wikipedia.org/w/api.php"
USER_AGENT = "ViralVibesChannelSummaryAudit/1.0 (https://github.com/navneeth/viralvibes)"

EXTRACTION_RULES = (
    'Return only JSON: {"topics":[{"topic":str,"evidence_ids":[str]}],'
    '"formats":[{"format":str,"evidence_ids":[str]}]}. Use only supplied evidence IDs. '
    "Each item must cite at least two distinct video evidence IDs. Include only clear, recurring "
    "topics or formats, at most 6 topics and 4 formats."
)
SUMMARY_RULES = (
    "Return only a plain-text summary, with no JSON or markdown. Write one concise, creator-level paragraph of 1-2 sentences "
    "for a public profile. Use your pretrained knowledge when you recognize the creator, using the "
    "handle, channel title, description, and recent titles to identify the right channel. Describe "
    "the creator and the channel's main subject or style; do not summarize videos one by one. Prefer "
    "stable, well-known facts, avoid current statistics and unsupported specifics, and omit details "
    "you are unsure about. No citations or evidence IDs are needed. Do not include markdown or extra keys."
)
KNOWLEDGE_RULES = (
    "Using only your pretrained knowledge, return JSON: "
    '{"recognition":"known|uncertain|unknown","known_for":[str],'
    '"confidence":"low|medium|high"}. Do not browse or use evidence from another task. '
    "If you cannot identify this YouTube creator confidently, use unknown and an empty "
    "known_for list. Never guess based only on the handle."
)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _slug(value: str) -> str:
    slug = re.sub(r"[^a-zA-Z0-9._-]", "_", value.lstrip("@").lower()).strip("._-")
    return slug or "channel"


def _cache_key(value: str) -> str:
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()[:12]
    return f"{_slug(value)}-{digest}"


def _safe_error(error: Exception) -> str:
    status = getattr(getattr(error, "resp", None), "status", None)
    if not isinstance(status, int):
        status = None
    code = getattr(error, "code", None)
    if not isinstance(code, (str, int)) or not re.fullmatch(r"[A-Za-z0-9_-]{1,24}", str(code)):
        code = None
    details = [type(error).__name__]
    if status is not None:
        details.append(f"http_status={status}")
    if code is not None:
        details.append(f"code={code}")
    return ", ".join(details)


@contextmanager
def _cache_write_lock(path: Path, timeout: float = 30.0):
    lock_path = path.parent / ".cache-write.lock"
    deadline = time.monotonic() + timeout
    lock_file = lock_path.open("a+b")
    try:
        if os.name == "nt":
            import msvcrt

            lock_file.seek(0, os.SEEK_END)
            if lock_file.tell() == 0:
                lock_file.write(b"\0")
                lock_file.flush()
            while True:
                lock_file.seek(0)
                try:
                    msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"Timed out waiting for cache lock {lock_path.name}")
                    time.sleep(0.05)
            try:
                yield
            finally:
                lock_file.seek(0)
                msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            while True:
                try:
                    fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"Timed out waiting for cache lock {lock_path.name}")
                    time.sleep(0.05)
            try:
                yield
            finally:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
    finally:
        lock_file.close()


def _atomic_json_write(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            json.dump(payload, stream, ensure_ascii=False, indent=2)

        with _cache_write_lock(path):
            if isinstance(payload, dict) and payload.get("fetched_at"):
                try:
                    current = json.loads(path.read_text(encoding="utf-8"))
                    current_time = datetime.fromisoformat(current.get("fetched_at", ""))
                    incoming_time = datetime.fromisoformat(payload["fetched_at"])
                    if current_time > incoming_time:
                        return
                except (OSError, ValueError, TypeError, json.JSONDecodeError):
                    pass
            os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _read_fresh_cache(path: Path, max_age_days: int) -> dict | None:
    try:
        record = json.loads(path.read_text(encoding="utf-8"))
        fetched_at = datetime.fromisoformat(record["fetched_at"])
        if fetched_at.tzinfo is None:
            fetched_at = fetched_at.replace(tzinfo=timezone.utc)
        if _utc_now() - fetched_at <= timedelta(days=max_age_days):
            return record
    except (OSError, ValueError, KeyError, TypeError):
        return None
    return None


async def fetch_channel(handle: str, resolver: Any, n_videos: int = N_VIDEOS) -> dict:
    """Resolve a handle and collect channel metadata plus recent upload evidence."""
    if isinstance(n_videos, bool) or not isinstance(n_videos, int) or not 1 <= n_videos <= 50:
        raise ValueError("n_videos must be an integer between 1 and 50")
    try:
        channel_id = await resolver.resolve_handle_to_channel_id(handle)
        if not channel_id:
            return {"handle": handle, "status": "not_found"}
        channel = await resolver.get_channel_data(channel_id)
        if not channel:
            return {"handle": handle, "creator_id": channel_id, "status": "not_found"}
        videos = await resolver.get_recent_upload_evidence(
            channel_id,
            uploads_playlist_id=channel.get("uploads_playlist_id"),
            max_results=n_videos,
        )
        return {
            "handle": handle,
            "creator_id": channel_id,
            "title": channel.get("channel_name") or "Unknown channel",
            "description": (channel.get("channel_description") or "")[:1500],
            "channel_url": channel.get("channel_url"),
            "videos": videos,
            "status": "ok" if len(videos) >= MIN_VIDEOS else "insufficient_data",
        }
    except Exception as error:
        if is_quota_exhausted_error(error):
            raise
        safe_error = _safe_error(error)
        logger.warning("Channel fetch failed for %s (%s)", handle, safe_error)
        return {"handle": handle, "status": "error", "error": safe_error}


async def fetch_channels(
    handles: list[str],
    resolver: Any,
    cache_dir: Path,
    *,
    n_videos: int = N_VIDEOS,
    cache_max_age_days: int = 7,
    force_refresh: bool = False,
) -> tuple[list[dict], list[dict]]:
    """Fetch/cache channel records sequentially; stop immediately on quota exhaustion."""
    if isinstance(n_videos, bool) or not isinstance(n_videos, int) or not 1 <= n_videos <= 50:
        raise ValueError("n_videos must be an integer between 1 and 50")
    cache_dir.mkdir(parents=True, exist_ok=True)
    unique_handles = list(
        dict.fromkeys(str(handle).strip() for handle in handles if str(handle).strip())
    )
    records = []
    for handle in unique_handles:
        cache_path = cache_dir / f"n-{n_videos}" / f"{_cache_key(handle)}.json"
        cached = None if force_refresh else _read_fresh_cache(cache_path, cache_max_age_days)
        if cached is not None and cached.get("handle") != handle:
            cached = None
        if cached is not None:
            record = cached
        else:
            record = await fetch_channel(handle, resolver, n_videos=n_videos)
            if record.get("status") != "error":
                record["fetched_at"] = _utc_now().isoformat()
                _atomic_json_write(cache_path, record)
        records.append(record)
    return (
        [record for record in records if record.get("status") == "ok"],
        [record for record in records if record.get("status") != "ok"],
    )


def _http_session() -> requests.Session:
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})
    session.mount(
        "https://",
        HTTPAdapter(
            max_retries=Retry(
                total=4,
                backoff_factor=1,
                status_forcelist=(429, 500, 502, 503, 504),
                allowed_methods=frozenset({"GET"}),
            )
        ),
    )
    return session


def fetch_wikipedia(channel: dict, session: requests.Session | None = None) -> dict:
    """Fetch one optional Wikipedia lead; it is context, never a truth label."""
    session = session or _http_session()
    try:
        response = session.get(
            WIKIPEDIA_API,
            params={
                "action": "query",
                "generator": "search",
                "gsrsearch": f"{channel['title']} YouTube",
                "gsrlimit": 5,
                "prop": "extracts|pageprops",
                "exintro": 1,
                "explaintext": 1,
                "format": "json",
                "formatversion": 2,
            },
            timeout=30,
        )
        response.raise_for_status()
        pages = response.json().get("query", {}).get("pages", [])
        saw_unverified_page = False
        for page in pages:
            if "disambiguation" in page.get("pageprops", {}):
                continue
            title = page.get("title") or ""
            if not title:
                continue
            channel_terms = set(re.findall(r"\w+", channel.get("title", "").casefold()))
            page_terms = set(re.findall(r"\w+", title.casefold()))
            if not channel_terms & page_terms:
                saw_unverified_page = True
                continue
            return {
                "status": "ok",
                "title": title,
                "url": "https://en.wikipedia.org/wiki/"
                + quote(title.replace(" ", "_"), safe="_()"),
                "text": (page.get("extract") or "")[:2000],
                "title_overlap": bool(channel_terms & page_terms),
                "page_id": page.get("pageid"),
            }
        if saw_unverified_page:
            return {"status": "unverified", "title_overlap": False}
        return {"status": "none"}
    except Exception as error:
        safe_error = _safe_error(error)
        logger.warning("Wikipedia lookup failed for %s (%s)", channel.get("handle"), safe_error)
        return {"status": "error", "error": safe_error}


def fetch_wikipedia_cached(
    channel: dict, cache_dir: Path, *, cache_max_age_days: int = 30, force_refresh: bool = False
) -> dict:
    cache_path = cache_dir / f"{channel['creator_id']}.json"
    cached = None if force_refresh else _read_fresh_cache(cache_path, cache_max_age_days)
    if cached is not None:
        return cached
    record = fetch_wikipedia(channel)
    if record.get("status") != "error":
        record["fetched_at"] = _utc_now().isoformat()
        _atomic_json_write(cache_path, record)
    return record


def evidence_for_channel(channel: dict) -> list[dict]:
    evidence = []
    description = channel.get("description") or ""
    for index, sentence in enumerate(re.split(r"(?<=[.!?])\s+|\n+", description)):
        sentence = sentence.strip()
        if len(sentence.split()) >= 4:
            evidence.append(
                {"evidence_id": f"description:{index}", "text": sentence, "kind": "description"}
            )
    for video in channel.get("videos", []):
        title = (video.get("title") or "").strip()
        if title:
            evidence.append(
                {
                    "evidence_id": video["evidence_id"],
                    "text": title,
                    "kind": "video",
                    "url": video.get("url"),
                    "published_at": video.get("published_at"),
                }
            )
    return evidence


def _format_evidence(evidence: list[dict]) -> str:
    return "\n".join(f"[{item['evidence_id']}] {item['text']}" for item in evidence)


def extraction_prompt(channel: dict) -> str:
    videos = [item for item in evidence_for_channel(channel) if item["kind"] == "video"]
    return (
        f"Channel: {channel.get('title', '')}\nChannel description:\n"
        f"{channel.get('description', '')[:1500]}\n\nRecent video titles with evidence IDs:\n"
        f"{_format_evidence(videos)}\n\n{EXTRACTION_RULES}"
    )


def summary_prompt(channel: dict) -> str:
    titles = [item["text"] for item in evidence_for_channel(channel) if item["kind"] == "video"]
    return (
        "Write one summary for the whole creator/channel, not one summary per video.\n"
        f"Creator handle: {channel.get('handle', '')}\n"
        f"Channel title: {channel.get('title', '')}\n"
        f"Channel description: {(channel.get('description') or '')[:1200]}\n\n"
        "Recent video titles:\n"
        f"{chr(10).join(f'- {title}' for title in titles)}"
        f"\n\n{SUMMARY_RULES}"
    )


def knowledge_prompt(channel: dict) -> str:
    """Ask about prior creator familiarity without supplying channel evidence."""
    return (
        f"Creator handle: {channel.get('handle', '')}\n"
        f"Channel title: {channel.get('title', '')}\n\n{KNOWLEDGE_RULES}"
    )


def _parse_json_object(raw: str) -> dict | None:
    if not isinstance(raw, str):
        return None
    start = raw.find("{")
    if start < 0:
        return None
    try:
        parsed, _ = json.JSONDecoder().raw_decode(raw[start:])
    except json.JSONDecodeError:
        return None
    return parsed if isinstance(parsed, dict) else None


def validate_knowledge_probe(raw: str) -> dict | None:
    parsed = _parse_json_object(raw)
    if parsed is None:
        return None
    recognition = parsed.get("recognition")
    confidence = parsed.get("confidence")
    known_for = parsed.get("known_for")
    if recognition not in {"known", "uncertain", "unknown"}:
        return None
    if confidence not in {"low", "medium", "high"}:
        return None
    if not isinstance(known_for, list) or not all(
        isinstance(item, str) and item.strip() for item in known_for
    ):
        return None
    return {
        "recognition": recognition,
        "known_for": [item.strip()[:250] for item in known_for[:3]],
        "confidence": confidence,
    }


def verify_extraction(channel: dict, raw: str) -> dict | None:
    """Validate cited IDs exist and are distinct video titles; does not prove entailment."""
    parsed = _parse_json_object(raw)
    if parsed is None:
        return None
    video_ids = {
        item["evidence_id"] for item in evidence_for_channel(channel) if item["kind"] == "video"
    }
    result: dict[str, Any] = {"topics": [], "formats": [], "dropped": 0}
    for key, label in (("topics", "topic"), ("formats", "format")):
        items = parsed.get(key, [])
        if not isinstance(items, list):
            result["dropped"] += 1
            continue
        for item in items:
            if not isinstance(item, dict):
                result["dropped"] += 1
                continue
            value = item.get(label)
            ids = item.get("evidence_ids", [])
            valid_ids = []
            if isinstance(ids, list) and all(isinstance(value, str) for value in ids):
                if set(ids).issubset(video_ids):
                    valid_ids = list(dict.fromkeys(ids))
            if isinstance(value, str) and value.strip() and len(valid_ids) >= 2:
                result[key].append({label: value.strip()[:160], "evidence_ids": valid_ids})
            else:
                result["dropped"] += 1
    return result


def validate_summary_detailed(raw: str, channel: dict) -> tuple[dict | None, str | None]:
    """Normalize a creator-level summary; citations are optional review metadata."""
    if not isinstance(raw, str) or not raw.strip():
        return None, "empty model response"
    parsed = _parse_json_object(raw)
    if parsed is not None and not ("summary" in parsed or isinstance(parsed.get("claims"), list)):
        parsed = None
    valid_ids = {item["evidence_id"] for item in evidence_for_channel(channel)}
    summary_text = ""
    supplied_ids: list[str] = []
    if parsed is not None:
        summary_value = parsed.get("summary")
        if isinstance(summary_value, dict):
            summary_text = summary_value.get("text", "")
            supplied_ids = summary_value.get("evidence_ids", [])
        elif isinstance(summary_value, str):
            summary_text = summary_value
            supplied_ids = parsed.get("evidence_ids", [])
        elif isinstance(parsed.get("claims"), list):
            legacy_claims = [item for item in parsed["claims"] if isinstance(item, dict)]
            summary_text = " ".join(
                item["text"].strip()
                for item in legacy_claims
                if isinstance(item.get("text"), str) and item["text"].strip()
            )
            supplied_ids = [
                evidence_id
                for item in legacy_claims
                for evidence_id in item.get("evidence_ids", [])
                if isinstance(evidence_id, str)
            ]
    else:
        response_prefix = raw.lstrip()
        malformed_json = response_prefix.startswith(("{", "```"))
        if response_prefix.startswith("["):
            try:
                json.loads(response_prefix)
            except json.JSONDecodeError:
                bracketed_name = re.match(r'^\[[^\]{}"`\r\n]{1,80}\](?:\s|$)', response_prefix)
                malformed_json = bracketed_name is None
            else:
                malformed_json = True
        if malformed_json:
            return None, "response was malformed JSON rather than a plain summary"
        supplied_ids = re.findall(r"\[((?:description|video):[A-Za-z0-9_-]+)\]", raw)
        summary_text = re.sub(r"\[((?:description|video):[A-Za-z0-9_-]+)\]", "", raw)
        summary_text = re.sub(r"\s+", " ", summary_text).strip()

    if not isinstance(summary_text, str) or not summary_text.strip():
        return None, "response contained no summary text"
    if not isinstance(supplied_ids, list) or not all(
        isinstance(value, str) for value in supplied_ids
    ):
        supplied_ids = []
    citations = list(dict.fromkeys(supplied_ids))
    unknown_ids = sorted(set(citations) - valid_ids)
    citations = [evidence_id for evidence_id in citations if evidence_id in valid_ids]
    if unknown_ids:
        citation_status = "optional_unrecognized"
    elif citations:
        citation_status = "optional_valid"
    else:
        citation_status = "not_required"
    claim = {"text": summary_text.strip()[:1000], "evidence_ids": citations}
    return (
        {
            "summary": claim["text"],
            "summary_evidence_ids": citations,
            "citation_status": citation_status,
            "claims": [claim] if citations else [],
            "dropped": 0,
        },
        None,
    )


def validate_summary(raw: str, channel: dict) -> dict | None:
    """Return a usable creator summary, even when it needs citation review."""
    validated, _ = validate_summary_detailed(raw, channel)
    return validated


def score_claim_support(claims: list[dict], channel: dict, embedder: Any) -> list[dict]:
    """Score only cited evidence with embeddings; values are review signals, not confidence."""
    evidence_by_id = {item["evidence_id"]: item for item in evidence_for_channel(channel)}
    if not claims:
        return []
    scores = []
    for claim in claims:
        cited = [evidence_by_id[item] for item in claim["evidence_ids"] if item in evidence_by_id]
        if not cited or embedder is None:
            scores.append(
                {
                    "sentence": claim["text"],
                    "support": None,
                    "closest_evidence": "No embedding score available",
                    "evidence_ids": claim["evidence_ids"],
                    "flagged": True,
                }
            )
            continue
        vectors = embedder.encode(
            [claim["text"], *[item["text"] for item in cited]],
            convert_to_tensor=True,
            normalize_embeddings=True,
        )
        similarities = vectors[1:] @ vectors[0]
        best_index = int(similarities.argmax().item())
        best_score = float(similarities[best_index].item())
        evidence = cited[best_index]
        scores.append(
            {
                "sentence": claim["text"],
                "support": round(best_score, 3),
                "closest_evidence": evidence["text"],
                "closest_evidence_id": evidence["evidence_id"],
                "evidence_ids": claim["evidence_ids"],
                "flagged": best_score < SUPPORT_THRESHOLD,
            }
        )
    return scores


def source_fingerprint(channel: dict) -> str:
    source = {
        "handle": channel.get("handle"),
        "creator_id": channel.get("creator_id"),
        "title": channel.get("title"),
        "description": channel.get("description"),
        "videos": [
            {key: video.get(key) for key in ("evidence_id", "title", "published_at")}
            for video in channel.get("videos", [])
        ],
    }
    return hashlib.sha256(json.dumps(source, sort_keys=True).encode("utf-8")).hexdigest()[:16]


def model_cache_path(
    out_dir: Path,
    model_key: str,
    model_name: str,
    channel: dict,
    model_revision: str = "",
) -> Path:
    signature = hashlib.sha256(
        "|".join(
            (
                model_name,
                model_revision,
                PROMPT_VERSION,
                SCORING_VERSION,
                EMBEDDING_MODEL,
                str(SUPPORT_THRESHOLD),
                source_fingerprint(channel),
            )
        ).encode("utf-8")
    ).hexdigest()[:16]
    return out_dir / "models" / _slug(model_key) / signature / f"{_slug(channel['handle'])}.json"


def load_model_result(
    out_dir: Path,
    model_key: str,
    model_name: str,
    channel: dict,
    model_revision: str = "",
) -> dict | None:
    path = model_cache_path(out_dir, model_key, model_name, channel, model_revision)
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def save_model_result(
    out_dir: Path,
    model_key: str,
    model_name: str,
    channel: dict,
    result: dict,
    model_revision: str = "",
) -> None:
    _atomic_json_write(
        model_cache_path(out_dir, model_key, model_name, channel, model_revision), result
    )


def make_model_result(
    channel: dict,
    summary: dict,
    embedder: Any,
    model_name: str,
    model_revision: str = "",
) -> dict:
    scores = score_claim_support(summary["claims"], channel, embedder)
    claims = summary["claims"]
    review_required = (
        not summary["summary"] or summary["dropped"] > 0 or any(item["flagged"] for item in scores)
    )
    return {
        "status": "ok" if not review_required else "needs_review",
        "review_required": review_required,
        "publication_status": "draft",
        "verification_status": "unverified_model_knowledge",
        "model": model_name,
        "model_revision": model_revision,
        "summary": summary["summary"],
        "summary_evidence_ids": summary["summary_evidence_ids"],
        "citation_status": summary["citation_status"],
        "claims": claims,
        "dropped_summary_claims": summary["dropped"],
        "sentence_scores": scores,
        "support_score": (
            round(
                sum(item["support"] for item in scores if item["support"] is not None)
                / sum(item["support"] is not None for item in scores),
                3,
            )
            if any(item["support"] is not None for item in scores)
            else None
        ),
        "review_only_metrics": True,
    }


def compare_model_summaries(model_results: dict[str, dict], embedder: Any) -> dict | None:
    usable = [result for result in model_results.values() if result.get("summary")]
    if len(usable) < 2 or embedder is None:
        return None
    vectors = embedder.encode(
        [item["summary"] for item in usable],
        convert_to_tensor=True,
        normalize_embeddings=True,
    )
    similarities = []
    for left in range(len(usable)):
        for right in range(left + 1, len(usable)):
            similarities.append(float((vectors[left] @ vectors[right]).item()))
    return {
        "summary_similarity": round(sum(similarities) / len(similarities), 3),
        "review_only_metric": True,
    }


def merge_results(
    channels: list[dict],
    wikipedia: dict[str, dict],
    model_results: dict[str, dict[str, dict]],
    embedder: Any,
) -> list[dict]:
    rows = []
    for channel in channels:
        handle = channel["handle"]
        per_model = {
            key: records[handle] for key, records in model_results.items() if handle in records
        }
        rows.append(
            {
                "handle": handle,
                "creator_id": channel["creator_id"],
                "title": channel["title"],
                "channel_url": channel.get("channel_url"),
                "evidence": evidence_for_channel(channel),
                "wiki": wikipedia.get(handle),
                "models": per_model,
                "cross": compare_model_summaries(per_model, embedder),
            }
        )
    return rows


def build_pairwise_review_records(
    rows: list[dict], model_keys: list[str], *, seed: int = 17
) -> tuple[list[dict], list[dict]]:
    """Build blinded per-creator comparisons for available profile paragraphs."""
    rng = random.Random(seed)
    reviews = []
    key = []
    for row in rows:
        models = row.get("models", {})
        available = [
            model_key
            for model_key in model_keys
            if model_key in models and models[model_key].get("summary")
        ]
        for left, right in combinations(available, 2):
            model_a, model_b = (right, left) if rng.getrandbits(1) else (left, right)
            result_a, result_b = models[model_a], models[model_b]
            comparison_id = hashlib.sha256(
                f"{row['creator_id']}|{'|'.join(sorted((left, right)))}".encode("utf-8")
            ).hexdigest()[:16]
            evidence_text = "\n".join(
                f"[{item['evidence_id']}] {item['text']}" for item in row.get("evidence", [])
            )
            reviews.append(
                {
                    "comparison_id": comparison_id,
                    "handle": row.get("handle", ""),
                    "creator_id": row["creator_id"],
                    "channel_title": row.get("title", ""),
                    "evidence": evidence_text,
                    "summary_A": result_a["summary"],
                    "summary_B": result_b["summary"],
                    "accuracy_A": "",
                    "accuracy_B": "",
                    "coverage_A": "",
                    "coverage_B": "",
                    "clarity_A": "",
                    "clarity_B": "",
                    "preferred": "",
                    "notes": "",
                }
            )
            key.append(
                {
                    "comparison_id": comparison_id,
                    "model_A": model_a,
                    "model_B": model_b,
                }
            )
    return reviews, key


def aggregate_pairwise_reviews(reviews: list[dict], key: list[dict]) -> list[dict]:
    """Aggregate reviewer preferences and 1-5 scores by model."""
    key_by_id = {item["comparison_id"]: item for item in key}
    metrics: dict[str, dict[str, Any]] = {}

    def entry(model_key: str) -> dict[str, Any]:
        return metrics.setdefault(
            model_key,
            {
                "model": model_key,
                "wins": 0,
                "ties": 0,
                "losses": 0,
                "comparisons": 0,
                "accuracy_scores": [],
                "coverage_scores": [],
                "clarity_scores": [],
            },
        )

    for review in reviews:
        mapping = key_by_id.get(review.get("comparison_id"))
        if mapping is None:
            continue
        score_a, score_b = entry(mapping["model_A"]), entry(mapping["model_B"])
        preferred = str(review.get("preferred", "")).strip().upper()
        if preferred in {"A", "B", "TIE"}:
            score_a["comparisons"] += 1
            score_b["comparisons"] += 1
            if preferred == "TIE":
                score_a["ties"] += 1
                score_b["ties"] += 1
            else:
                winner, loser = (score_a, score_b) if preferred == "A" else (score_b, score_a)
                winner["wins"] += 1
                loser["losses"] += 1
        for criterion in ("accuracy", "coverage", "clarity"):
            for side, score in (("A", score_a), ("B", score_b)):
                try:
                    value = float(review.get(f"{criterion}_{side}", ""))
                except (TypeError, ValueError):
                    continue
                if 1 <= value <= 5:
                    score[f"{criterion}_scores"].append(value)

    results = []
    for score in metrics.values():
        for criterion in ("accuracy", "coverage", "clarity"):
            values = score.pop(f"{criterion}_scores")
            score[f"mean_{criterion}"] = round(sum(values) / len(values), 2) if values else None
        score["win_rate"] = (
            round((score["wins"] + 0.5 * score["ties"]) / score["comparisons"], 3)
            if score["comparisons"]
            else None
        )
        results.append(score)
    return sorted(results, key=lambda item: (-item["wins"], item["model"]))


def aggregate_knowledge_reviews(reviews: list[dict]) -> list[dict]:
    """Aggregate curator judgments against a separately maintained benchmark."""
    metrics: dict[str, dict[str, int]] = {}
    for review in reviews:
        model_key = review.get("model")
        match = str(review.get("benchmark_match", "")).strip().lower()
        if not model_key or match not in {"match", "partial", "miss"}:
            continue
        score = metrics.setdefault(
            model_key,
            {"model": model_key, "match": 0, "partial": 0, "miss": 0, "reviewed": 0},
        )
        score[match] += 1
        score["reviewed"] += 1
    results = []
    for score in metrics.values():
        score["match_rate"] = round(
            (score["match"] + 0.5 * score["partial"]) / score["reviewed"], 3
        )
        results.append(score)
    return sorted(results, key=lambda item: (-item["match_rate"], item["model"]))
