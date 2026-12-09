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
PROMPT_VERSION = "direct-creator-profile-and-knowledge-v4"
SCORING_VERSION = "cited-evidence-cosine-v1"
WIKIPEDIA_API = "https://en.wikipedia.org/w/api.php"
USER_AGENT = "ViralVibesChannelSummaryAudit/1.0 (https://github.com/navneeth/viralvibes)"

SUMMARY_RULES = (
    'Return only JSON with this shape: {"summary":{"text":str,"evidence_ids":[str]},'
    '"known_for":[{"text":str,"evidence_ids":[str]}],'
    '"content_focus":[{"text":str,"evidence_ids":[str]}],'
    '"formats":[{"text":str,"evidence_ids":[str]}]}. Write a concise 2-3 sentence '
    "creator/channel overview that says what the channel is about and what it is known for, "
    "grounded in the supplied description and recent video titles. Do not claim fame, audience, "
    "expertise, upload cadence, quality, or video details that the evidence does not establish. "
    "Use cautious wording such as 'the channel describes itself as' or 'recent titles focus on' "
    "when that is all the evidence supports. Add at most 3 known_for items, 3 content_focus items, "
    "and 2 formats. Each field item must cite one or more supplied evidence IDs. If a section has "
    "no support, return an empty list for it. Never invent or paraphrase an evidence ID."
)
KNOWLEDGE_RULES = (
    'Using only your pretrained knowledge, return JSON: {"recognition":"known|uncertain|unknown",'
    '"known_for":[str],"confidence":"low|medium|high"}. Do not browse or use any evidence '
    "from the other task. If you cannot identify this YouTube creator confidently, use unknown "
    "and an empty known_for list. Never guess based only on the handle."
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
        for page in pages:
            if "disambiguation" in page.get("pageprops", {}):
                continue
            title = page.get("title") or ""
            if not title:
                continue
            channel_terms = set(re.findall(r"\w+", channel.get("title", "").casefold()))
            page_terms = set(re.findall(r"\w+", title.casefold()))
            return {
                "status": "ok",
                "title": title,
                "url": "https://en.wikipedia.org/wiki/"
                + quote(title.replace(" ", "_"), safe="_()"),
                "text": (page.get("extract") or "")[:2000],
                "title_overlap": bool(channel_terms & page_terms),
                "page_id": page.get("pageid"),
            }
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
        description = (video.get("description") or "").strip()
        if description:
            evidence.append(
                {
                    "evidence_id": f"video-description:{video['video_id']}",
                    "text": description[:500],
                    "kind": "video_description",
                    "url": video.get("url"),
                    "published_at": video.get("published_at"),
                }
            )
    return evidence


def _format_evidence(evidence: list[dict]) -> str:
    return "\n".join(f"[{item['evidence_id']}] {item['text']}" for item in evidence)


def summary_prompt(channel: dict) -> str:
    evidence = evidence_for_channel(channel)
    return (
        f"Creator handle: {channel.get('handle', '')}\n"
        f"Channel title: {channel.get('title', '')}\n\n"
        f"Evidence with IDs:\n{_format_evidence(evidence)}"
        f"\n\n{SUMMARY_RULES}"
    )


def knowledge_prompt(channel: dict) -> str:
    """Ask for prior creator familiarity without supplying evidence or browsing."""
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


def validate_summary(raw: str, channel: dict) -> dict | None:
    """Validate creator-profile sections and keep only claims with known evidence IDs."""
    parsed = _parse_json_object(raw)
    if parsed is None:
        return None
    valid_ids = {item["evidence_id"] for item in evidence_for_channel(channel)}
    summary_item = parsed.get("summary")
    if not isinstance(summary_item, dict):
        return None

    def validate_item(item: Any, max_length: int) -> dict | None:
        if not isinstance(item, dict):
            return None
        text = item.get("text")
        ids = item.get("evidence_ids", [])
        if not isinstance(text, str) or not text.strip():
            return None
        if not isinstance(ids, list) or not ids or not all(isinstance(value, str) for value in ids):
            return None
        if not set(ids).issubset(valid_ids):
            return None
        return {"text": text.strip()[:max_length], "evidence_ids": list(dict.fromkeys(ids))}

    profile_summary = validate_item(summary_item, 1000)
    if profile_summary is None:
        return None

    sections = {"known_for": 3, "content_focus": 3, "formats": 2}
    profile = {
        "summary": profile_summary["text"],
        "summary_evidence_ids": profile_summary["evidence_ids"],
        **{section: [] for section in sections},
        "claims": [],
        "dropped": 0,
    }
    profile["claims"].append({**profile_summary, "section": "summary"})
    dropped = 0
    for section, limit in sections.items():
        items = parsed.get(section)
        if not isinstance(items, list):
            dropped += 1
            continue
        for index, item in enumerate(items):
            validated = validate_item(item, 500)
            if validated is None or index >= limit:
                dropped += 1
                continue
            profile[section].append(validated)
            profile["claims"].append({**validated, "section": section})
    profile["dropped"] = dropped
    return profile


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


def score_claim_support(claims: list[dict], channel: dict, embedder: Any) -> list[dict]:
    """Score only cited evidence with embeddings; values are review signals, not confidence."""
    evidence_by_id = {item["evidence_id"]: item for item in evidence_for_channel(channel)}
    section_labels = {
        "known_for": "Known for",
        "content_focus": "Content focus",
        "formats": "Format",
    }
    if not claims:
        return []
    scores = []
    for claim in claims:
        section_label = section_labels.get(claim.get("section"))
        display_text = f"{section_label}: {claim['text']}" if section_label else claim["text"]
        cited = [evidence_by_id[item] for item in claim["evidence_ids"] if item in evidence_by_id]
        if not cited or embedder is None:
            scores.append(
                {
                    "sentence": display_text,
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
                "sentence": display_text,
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
            {key: video.get(key) for key in ("evidence_id", "title", "description", "published_at")}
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
        not summary["summary"]
        or summary["dropped"] > 0
        or any(item["flagged"] for item in scores)
    )
    return {
        "status": "ok" if claims else "needs_review",
        "review_required": review_required,
        "model": model_name,
        "model_revision": model_revision,
        "summary": summary["summary"],
        "summary_evidence_ids": summary["summary_evidence_ids"],
        "known_for": summary["known_for"],
        "content_focus": summary["content_focus"],
        "profile_formats": summary["formats"],
        "claims": claims,
        "topics": [
            {"topic": item["text"], "evidence_ids": item["evidence_ids"]}
            for item in summary["content_focus"]
        ],
        "formats": [
            {"format": item["text"], "evidence_ids": item["evidence_ids"]}
            for item in summary["formats"]
        ],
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
    """Build blinded per-creator A/B summaries and a separate model mapping key."""
    rng = random.Random(seed)
    reviews = []
    key = []
    for row in rows:
        models = row.get("models", {})
        available = [
            model_key
            for model_key in model_keys
            if model_key in models
            and models[model_key].get("status") == "ok"
            and models[model_key].get("summary")
        ]
        for left, right in combinations(available, 2):
            model_a, model_b = (right, left) if rng.getrandbits(1) else (left, right)
            result_a, result_b = models[model_a], models[model_b]
            pair_signature = "|".join(sorted((left, right)))
            comparison_id = hashlib.sha256(
                f"{row['creator_id']}|{pair_signature}".encode("utf-8")
            ).hexdigest()[:16]

            def format_profile(result: dict) -> str:
                sections = [f"Summary: {result.get('summary', '')}"]
                for label, field in (
                    ("Known for", "known_for"),
                    ("Content focus", "content_focus"),
                    ("Formats", "profile_formats"),
                ):
                    values = result.get(field, [])
                    if values:
                        sections.append(
                            f"{label}: "
                            + "; ".join(
                                f"{item['text']} [{', '.join(item.get('evidence_ids', []))}]"
                                for item in values
                            )
                        )
                return "\n".join(sections)

            evidence_text = "\n".join(
                f"[{item['evidence_id']}] {item['text']}" for item in row.get("evidence", [])
            )
            reviews.append(
                {
                    "comparison_id": comparison_id,
                    "handle": row["handle"],
                    "creator_id": row["creator_id"],
                    "channel_title": row["title"],
                    "evidence": evidence_text,
                    "summary_A": format_profile(result_a),
                    "summary_B": format_profile(result_b),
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
    """Aggregate blinded preferences and 1-5 reviewer scores by model."""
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
        model_a, model_b = mapping["model_A"], mapping["model_B"]
        score_a, score_b = entry(model_a), entry(model_b)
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
    for model_key, score in metrics.items():
        comparisons = score.pop("comparisons")
        score["win_rate"] = round(
            (score["wins"] + 0.5 * score["ties"]) / comparisons, 3
        ) if comparisons else None
        for criterion in ("accuracy", "coverage", "clarity"):
            values = score.pop(f"{criterion}_scores")
            score[f"mean_{criterion}"] = round(sum(values) / len(values), 2) if values else None
        score["comparisons"] = comparisons
        results.append(score)
    return sorted(results, key=lambda item: (item["win_rate"] is None, -(item["win_rate"] or 0)))


def aggregate_knowledge_reviews(reviews: list[dict]) -> list[dict]:
    """Aggregate curator judgments against a separately maintained knowledge benchmark."""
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
