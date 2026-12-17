"""Pydantic v2 설정·계약 스키마 및 불변 Producer↔Publisher 로더.

책임(SRP):
- config/channels.json, config/affiliate.json 강타입 검증(Fail-Fast)
- Producer 계약 2종 로드 및 무결성 검증:
  1) social-release-v2 (topics/<slug>/<ch>/releases/<release_id>/{bundle.json,release_manifest.json})
     — scripts/social_artifacts.py의 payload_snapshot.files + payload_hash + 경로이탈/심볼릭링크 검증 준수
  2) video/legacy 계약 (episodes/<id>/release_manifest.<ch>.json 또는 검증된 upload_meta.<ch>.json + social[.ch]/social_bundle.json)
- 비KR 채널에서 한국어 원본으로 폴백하는 silent corruption 원천 차단
"""
from __future__ import annotations

import hashlib
import json
import os
import re
from enum import StrEnum
from pathlib import Path
from typing import Any, Literal
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, field_validator

_VALID_WEEKDAYS = frozenset({"MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN"})
_SLOT_HHMM_RE = re.compile(r"^([01]?\d|2[0-3]):([0-5]\d)$")

SOCIAL_V2_SCHEMA = "social-release-v2"
MANIFEST_SCHEMA_VERSION = "channelcast-manifest-v1"


def resolve_project_root(base_dir: Path | None = None) -> Path:
    """현재 작업 디렉터리 또는 CHANNELCAST_HOME 환경변수 기준 프로젝트 루트를 반환한다."""
    if base_dir is not None:
        return base_dir.resolve()
    env_home = os.getenv("CHANNELCAST_HOME")
    if env_home:
        return Path(env_home).expanduser().resolve()
    return Path.cwd().resolve()


def resolve_channels_config_path(path: Path | None = None) -> Path:
    if path is not None:
        return path.expanduser().resolve()
    env_path = os.getenv("CHANNELCAST_CONFIG")
    if env_path:
        return Path(env_path).expanduser().resolve()
    cwd = resolve_project_root()
    for cand in (cwd / "config" / "channels.json", cwd / "channels.json"):
        if cand.exists():
            return cand
    return cwd / "config" / "channels.json"


def resolve_affiliate_config_path(path: Path | None = None) -> Path:
    if path is not None:
        return path.expanduser().resolve()
    env_path = os.getenv("CHANNELCAST_AFFILIATE_CONFIG")
    if env_path:
        return Path(env_path).expanduser().resolve()
    return resolve_project_root() / "config" / "affiliate.json"


def resolve_db_path(path: Path | None = None) -> Path:
    if path is not None:
        return path.expanduser().resolve()
    env_path = os.getenv("CHANNELCAST_DB")
    if env_path:
        return Path(env_path).expanduser().resolve()
    return resolve_project_root() / "data" / "channelcast" / "state.db"


PROJECT_ROOT = resolve_project_root()
CHANNELS_CONFIG_PATH = resolve_channels_config_path()
AFFILIATE_CONFIG_PATH = resolve_affiliate_config_path()
DEFAULT_DB_PATH = resolve_db_path()


class Platform(StrEnum):
    YOUTUBE = "youtube"
    INSTAGRAM = "instagram"
    FACEBOOK = "facebook"
    THREADS = "threads"


class Target(StrEnum):
    SHORT = "short"
    IG_REEL = "ig_reel"
    IG_CAROUSEL = "ig_carousel"
    FB_REEL = "fb_reel"
    FB_ALBUM = "fb_album"
    THREADS = "threads"


TARGET_TO_PLATFORM: dict[Target, Platform] = {
    Target.SHORT: Platform.YOUTUBE,
    Target.IG_REEL: Platform.INSTAGRAM,
    Target.IG_CAROUSEL: Platform.INSTAGRAM,
    Target.FB_REEL: Platform.FACEBOOK,
    Target.FB_ALBUM: Platform.FACEBOOK,
    Target.THREADS: Platform.THREADS,
}


# ---------------------------------------------------------------------------
# Config Schemas (channels.json / affiliate.json)
# ---------------------------------------------------------------------------

class YouTubeBrandingConfig(BaseModel):
    model_config = ConfigDict(extra="ignore")

    country: str = ""
    description: str = ""
    keywords: str = ""


class YouTubeChannelConfig(BaseModel):
    model_config = ConfigDict(extra="ignore")

    enabled: bool = True
    channelId: str = ""
    categoryId: str = "27"
    clientSecretPath: str = "~/.config/channelcast/client_secret.json"
    tokenPath: str = ""
    autoDubbing: bool = False
    uploadCaptions: bool = False
    captionLanguages: list[str] = Field(default_factory=list)
    localizationLanguages: list[str] = Field(default_factory=list)
    branding: YouTubeBrandingConfig | None = None


class MetaChannelConfig(BaseModel):
    model_config = ConfigDict(extra="ignore")

    enabled: bool = True
    handle: str = ""
    instagramAccountId: str = ""
    facebookPageId: str = ""
    threadsUserId: str = ""
    tokenPath: str = ""
    captionMaxChars: int = 2200
    carouselDelayDays: int = 2
    threadsDelayDays: int = 4


class ChannelProfile(BaseModel):
    model_config = ConfigDict(extra="ignore")

    name: str
    handle: str
    language: str
    country: str
    timezone: str = "Asia/Seoul"
    preferredSlotsLocal: list[str] = Field(default_factory=lambda: ["18:00"])
    preferredDays: list[str] = Field(default_factory=lambda: ["FRI", "SAT", "SUN"])
    titleMaxChars: int = 40
    titleAvoidChars: list[str] = Field(default_factory=lambda: ["#", "[", "]"])
    maxTags: int = 5
    youtube: YouTubeChannelConfig = Field(default_factory=YouTubeChannelConfig)
    meta: MetaChannelConfig = Field(default_factory=MetaChannelConfig)

    @field_validator("timezone")
    @classmethod
    def _valid_timezone(cls, v: str) -> str:
        try:
            ZoneInfo(v)
        except Exception as exc:
            raise ValueError(f"Invalid IANA timezone: '{v}'") from exc
        return v

    @field_validator("preferredSlotsLocal")
    @classmethod
    def _non_empty_slots(cls, v: list[str]) -> list[str]:
        if not v:
            raise ValueError("preferredSlotsLocal requires at least one HH:MM slot.")
        for slot in v:
            if not _SLOT_HHMM_RE.match(slot):
                raise ValueError(f"Invalid HH:MM slot format: '{slot}'")
        return v

    @field_validator("preferredDays")
    @classmethod
    def _valid_days(cls, v: list[str]) -> list[str]:
        for d in v:
            if d.upper() not in _VALID_WEEKDAYS:
                raise ValueError(f"Invalid weekday token '{d}' (expected MON..SUN).")
        return v


class MediaHostingConfig(BaseModel):
    model_config = ConfigDict(extra="ignore")

    provider: Literal["s3", "r2"] = "s3"
    metaAppId: str = ""
    bucket: str = ""
    region: str = "ap-northeast-2"
    endpointUrl: str = ""
    prefix: str = "meta-publish/"
    presignExpirySec: int = 3600
    gcpProject: str = ""
    autoCleanupAfterPublish: bool = False


class ComplianceConfig(BaseModel):
    """선언형 사전 컴플라이언스·오염 차단 규칙 (브랜드·언어별 설정 외부화)."""

    model_config = ConfigDict(extra="ignore")

    blockedPatterns: list[str] = Field(
        default_factory=lambda: [
            r"(?:\bTODO\s*[:\]]|\[TODO\])",
            r"\bTBD\b",
        ]
    )
    foreignDisallowedPatterns: list[str] = Field(default_factory=list)
    affiliateUrlPatterns: list[str] = Field(
        default_factory=lambda: [
            r"amzn\.to",
            r"amazon\.",
        ]
    )

    @field_validator("blockedPatterns", "foreignDisallowedPatterns", "affiliateUrlPatterns")
    @classmethod
    def _valid_regexes(cls, v: list[str]) -> list[str]:
        for pat in v:
            try:
                re.compile(pat)
            except re.error as exc:
                raise ValueError(f"Invalid compliance regex '{pat}': {exc}") from exc
        return v


class GovernanceConfig(BaseModel):
    model_config = ConfigDict(extra="ignore")

    youtubeDailyQuotaCap: int = 8500
    youtubeQuotaScope: str = "gcp:youtube-default"
    dailyPublishLimit: dict[str, int] = Field(
        default_factory=lambda: {"youtube": 2, "instagram": 2, "facebook": 2, "threads": 3}
    )
    minCooldownSec: int = 1800
    circuitOpenMinutes: int = 30
    tokenWarnDays: int = 14
    tokenHighDays: int = 7
    tokenCriticalDays: int = 1
    compliance: ComplianceConfig = Field(default_factory=ComplianceConfig)


class ChannelsConfig(BaseModel):
    model_config = ConfigDict(extra="ignore")

    defaultChannel: str = "default"
    channels: dict[str, ChannelProfile]
    mediaHosting: MediaHostingConfig = Field(default_factory=MediaHostingConfig)
    governance: GovernanceConfig = Field(default_factory=GovernanceConfig)

    def get_channel(self, channel_key: str) -> ChannelProfile:
        if channel_key not in self.channels:
            raise KeyError(f"알 수 없는 채널 키 '{channel_key}'. 사용 가능: {', '.join(self.channels)}")
        return self.channels[channel_key]


class BookAffiliateLink(BaseModel):
    model_config = ConfigDict(extra="ignore")

    provider: str = ""
    url: str = ""
    label: str = ""


class BookAffiliateEntry(BaseModel):
    model_config = ConfigDict(extra="ignore")

    author: str = ""
    dmKeyword: str = ""
    links: dict[str, BookAffiliateLink] = Field(default_factory=dict)


class ResolvedAffiliate(BaseModel):
    active: bool = False
    provider: str = ""
    url: str = ""
    label: str = ""
    disclosure: str = ""
    dmKeyword: str = ""
    youtubeShoppingEnabled: bool = False


class AffiliateConfig(BaseModel):
    model_config = ConfigDict(extra="ignore")

    disclosures: dict[str, str] = Field(default_factory=dict)
    books: dict[str, BookAffiliateEntry] = Field(default_factory=dict)
    youtubeShopping: dict[str, Any] = Field(default_factory=lambda: {"enabled": False})

    def resolve(self, book_title: str, channel_key: str) -> ResolvedAffiliate:
        entry = self.books.get(book_title.strip())
        link = entry.links.get(channel_key) if entry else None
        url = (link.url if link else "").strip()
        provider = (link.provider if link else "").strip()
        disclosure = self.disclosures.get(provider, "") if url else ""
        label = (link.label if link and link.label else book_title).strip()
        return ResolvedAffiliate(
            active=bool(url),
            provider=provider,
            url=url,
            label=label,
            disclosure=disclosure,
            dmKeyword=entry.dmKeyword if entry else "",
            youtubeShoppingEnabled=bool(self.youtubeShopping.get("enabled", False)),
        )


# ---------------------------------------------------------------------------
# Producer ↔ Publisher Immutable Release Contracts
# ---------------------------------------------------------------------------

class VideoPayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    path: str
    sha256: str = ""
    durationSec: float = 0.0
    hasLicensedBgmOnly: bool = True


class YouTubePayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    title: str
    description: str
    tags: list[str] = Field(default_factory=list)
    categoryId: str = "27"
    privacyStatus: Literal["private", "unlisted", "public"] = "private"
    madeForKids: bool = False
    embeddable: bool = True
    publicStatsViewable: bool = True
    license: str = "youtube"
    defaultLanguage: str = "ko"
    defaultAudioLanguage: str = "ko"
    pinnedComment: str = ""
    credits: str = ""
    localizations: dict[str, dict[str, str]] = Field(default_factory=dict)
    subtitleTracks: dict[str, str] = Field(default_factory=dict)


class InstagramPayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    caption: str = ""
    reelsCaption: str = ""
    reelsCover: str = ""
    carouselFiles: list[str] = Field(default_factory=list)
    dmKeyword: str = ""


class FacebookPayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    post: str = ""
    reelsDescription: str = ""
    albumFiles: list[str] = Field(default_factory=list)


class ThreadsPayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    posts: list[str] = Field(default_factory=list)
    topicTag: str = ""
    firstPostImage: str = ""


class SocialPayload(BaseModel):
    model_config = ConfigDict(extra="ignore")

    schemaVersion: str = ""
    releaseId: str = ""
    instagram: InstagramPayload | None = None
    facebook: FacebookPayload | None = None
    threads: ThreadsPayload | None = None


class ReleaseManifest(BaseModel):
    """ChannelCast가 소비하는 단일 정규화 출고 계약 (Read-Only)."""

    model_config = ConfigDict(extra="ignore")

    schemaVersion: str = "1.0"
    episodeId: str
    channelKey: str
    language: str
    sourcePath: str = ""
    topicDir: str = ""
    gatesPassed: bool = True
    bookTitle: str = ""
    bookAuthor: str = ""
    video: VideoPayload | None = None
    youtube: YouTubePayload | None = None
    social: SocialPayload | None = None
    affiliate: ResolvedAffiliate = Field(default_factory=ResolvedAffiliate)


# ---------------------------------------------------------------------------
# Loaders & Hash Integrity Helpers
# ---------------------------------------------------------------------------

def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _canonical_payload_hash(rows: list[dict[str, Any]]) -> str:
    """scripts/social_artifacts.py의 sha256_canonical('payload', rows)와 바이트 단위 일치."""
    raw = (
        f"{SOCIAL_V2_SCHEMA}|payload|".encode()
        + json.dumps(rows, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    )
    return hashlib.sha256(raw).hexdigest()


def expand_path(raw: str) -> Path:
    return Path(raw).expanduser().resolve()


def load_channels_config(path: Path | None = None) -> ChannelsConfig:
    resolved = resolve_channels_config_path(path)
    return ChannelsConfig.model_validate_json(resolved.read_text(encoding="utf-8"))


def load_affiliate_config(path: Path | None = None) -> AffiliateConfig:
    resolved = resolve_affiliate_config_path(path)
    if not resolved.exists():
        return AffiliateConfig()
    return AffiliateConfig.model_validate_json(resolved.read_text(encoding="utf-8"))


def _resolve_path(raw: str, base_dir: Path, project_root: Path) -> Path:
    p = Path(raw)
    if p.is_absolute():
        return p
    cand_base = (base_dir / p).resolve()
    if cand_base.exists():
        return cand_base
    return (project_root / p).resolve()


def _check_safe_subpath(root: Path, rel: str) -> Path:
    target = root / rel
    if target.is_symlink():
        raise ValueError(f"심볼릭 링크 허용 금지: {rel}")
    resolved_root = root.resolve()
    resolved_target = target.resolve()
    try:
        resolved_target.relative_to(resolved_root)
    except ValueError as exc:
        raise ValueError(f"디렉터리 경로 이탈 감지: {rel}") from exc
    return resolved_target


def verify_social_release_v2(release_dir: Path) -> dict[str, Any]:
    """scripts/social_artifacts.py의 social-release-v2 봉인 무결성 검증.

    검증 항목:
    - schema_version == "social-release-v2"
    - payload_snapshot.files가 비어 있지 않으며 payload_hash 재계산 일치
    - 모든 봉인 파일의 존재·심볼릭링크/경로이탈 차단·bytes·sha256 일치
    - bundle.json의 files 순서가 payload_snapshot 순서와 1:1 일치
    """
    manifest_path = release_dir / "release_manifest.json"
    bundle_path = release_dir / "bundle.json"
    if not manifest_path.exists() or not bundle_path.exists():
        raise FileNotFoundError(f"social-release-v2 필수 파일 누락: {release_dir}")

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    schema_ver = manifest.get("schema_version") or manifest.get("schemaVersion")
    if schema_ver != SOCIAL_V2_SCHEMA:
        raise ValueError(f"지원하지 않는 소셜 스키마 버전: {schema_ver}")

    snap = manifest.get("payload_snapshot")
    if not isinstance(snap, dict):
        raise ValueError("release_manifest.json에 payload_snapshot이 없습니다.")

    rows = snap.get("files")
    if not isinstance(rows, list) or not rows:
        raise ValueError("payload_snapshot.files가 비어 있어 봉인 검증 불가")

    expected_payload_hash = snap.get("payload_hash")
    recomputed_payload_hash = _canonical_payload_hash(rows)
    if expected_payload_hash != recomputed_payload_hash:
        raise ValueError(
            f"payload_hash 변조/불일치: expected={str(expected_payload_hash)[:12]} actual={recomputed_payload_hash[:12]}"
        )

    for row in rows:
        rel = row.get("relative_path")
        if not rel:
            raise ValueError(f"payload_snapshot 행에 relative_path 누락: {row}")
        target = _check_safe_subpath(release_dir, rel)
        if not target.exists() or not target.is_file():
            raise FileNotFoundError(f"봉인 파일 누락: {target}")
        if "bytes" in row and target.stat().st_size != int(row["bytes"]):
            raise ValueError(f"봉인 파일 크기 불일치 ({rel}): expected={row['bytes']} actual={target.stat().st_size}")
        actual_sha = file_sha256(target)
        if actual_sha != row.get("sha256"):
            raise ValueError(
                f"봉인 SHA-256 불일치 ({rel}): expected={str(row.get('sha256'))[:12]} actual={actual_sha[:12]}"
            )

    bundle = json.loads(bundle_path.read_text(encoding="utf-8"))
    bundle_rels = [str(x.get("relativePath") or "") for x in (bundle.get("files") or []) if isinstance(x, dict)]
    snap_non_bundle = [str(r["relative_path"]) for r in rows if r.get("role") != "bundle"]
    if bundle_rels != snap_non_bundle:
        raise ValueError(f"bundle.json 파일 순서/목록 불일치: bundle={bundle_rels} != snapshot={snap_non_bundle}")

    return {"manifest": manifest, "bundle": bundle, "releaseDir": release_dir}


def _release_sort_key(rel_dir: Path) -> tuple[str, float]:
    try:
        m = json.loads((rel_dir / "release_manifest.json").read_text(encoding="utf-8"))
        ts = str(m.get("releasedAt") or m.get("released_at") or m.get("created_at") or "")
    except Exception:
        ts = ""
    return (ts, rel_dir.stat().st_mtime)


def _find_latest_release_dir(channel_root: Path) -> Path | None:
    """topics/<slug>/<ch>/releases/<release_id>/ 최신 본 또는 release/ 탐색."""
    releases_parent = channel_root / "releases"
    if releases_parent.exists() and releases_parent.is_dir():
        candidates = sorted(
            (d for d in releases_parent.iterdir() if d.is_dir() and (d / "release_manifest.json").exists()),
            key=_release_sort_key,
        )
        if candidates:
            return candidates[-1]
    legacy_rel = channel_root / "release"
    if legacy_rel.exists() and (legacy_rel / "release_manifest.json").exists():
        return legacy_rel
    return None


def _extract_files_by_role(release_dir: Path, bundle: dict[str, Any], role: str) -> list[str]:
    entries = [
        x for x in (bundle.get("files") or [])
        if isinstance(x, dict) and x.get("role") == role and x.get("relativePath")
    ]
    entries.sort(key=lambda x: int(x.get("logicalIndex") or 0))
    return [str(_check_safe_subpath(release_dir, str(x["relativePath"]))) for x in entries]


def _load_social_from_topics(topic_dir: Path, channel_key: str, default_channel: str = "default") -> SocialPayload | None:
    """topics/<slug>/{instagram,facebook,threads}/releases/<id>/ (비기본 채널은 topic_dir/<ch>/) 로드."""
    base = topic_dir if channel_key == default_channel else (topic_dir / channel_key)
    if not base.exists():
        return None

    ig: InstagramPayload | None = None
    fb: FacebookPayload | None = None
    th: ThreadsPayload | None = None
    release_ids: list[str] = []

    ig_rel = _find_latest_release_dir(base / "instagram")
    if ig_rel is not None:
        v = verify_social_release_v2(ig_rel)
        b = v["bundle"]
        release_ids.append(str(v["manifest"].get("release_id") or ""))
        slides = _extract_files_by_role(ig_rel, b, "carousel_slide")
        covers = _extract_files_by_role(ig_rel, b, "reels_cover")
        cap = str(b.get("caption") or "")
        ig = InstagramPayload(
            caption=cap,
            reelsCaption=str(b.get("reelsCaption") or cap),
            reelsCover=covers[0] if covers else "",
            carouselFiles=slides,
            dmKeyword=str(b.get("dmKeyword") or ""),
        )

    fb_rel = _find_latest_release_dir(base / "facebook")
    if fb_rel is not None:
        v = verify_social_release_v2(fb_rel)
        b = v["bundle"]
        release_ids.append(str(v["manifest"].get("release_id") or ""))
        body = str(b.get("body") or b.get("post") or "")
        visuals = _extract_files_by_role(fb_rel, b, "fb_visual")
        first_para = body.split("\n\n")[0].strip() if body else ""
        fb = FacebookPayload(
            post=body,
            reelsDescription=str(b.get("reelsDescription") or first_para[:280]),
            albumFiles=visuals,
        )

    th_rel = _find_latest_release_dir(base / "threads")
    if th_rel is not None:
        v = verify_social_release_v2(th_rel)
        b = v["bundle"]
        release_ids.append(str(v["manifest"].get("release_id") or ""))
        items = list(b.get("items") or [])
        if items:
            first_item = items[0]
            posts = [
                str((p.get("text") if isinstance(p, dict) else p) or "").strip()
                for p in (first_item.get("posts") or [])
                if str((p.get("text") if isinstance(p, dict) else p) or "").strip()
            ]
            vis_rel = first_item.get("visualRelativePath")
            first_img = str(_check_safe_subpath(th_rel, vis_rel)) if vis_rel else ""
            th = ThreadsPayload(
                posts=posts,
                topicTag=str(first_item.get("topicTag") or ""),
                firstPostImage=first_img,
            )

    if not any((ig, fb, th)):
        return None
    return SocialPayload(
        schemaVersion=SOCIAL_V2_SCHEMA,
        releaseId="|".join(r for r in release_ids if r),
        instagram=ig,
        facebook=fb,
        threads=th,
    )


def _load_social_from_episode(episode_dir: Path, channel_key: str, default_channel: str = "default") -> SocialPayload | None:
    """episodes/<id>/social[.ch]/social_bundle.json 로드 (비기본 채널의 기본 채널 폴백 엄금)."""
    bundle_dir = (episode_dir / "social") if channel_key == default_channel else (episode_dir / f"social.{channel_key}")
    bundle_path = bundle_dir / "social_bundle.json"
    if not bundle_path.exists():
        return None
    b = json.loads(bundle_path.read_text(encoding="utf-8"))
    ig_raw = b.get("instagram") or {}
    fb_raw = b.get("facebook") or {}
    th_raw = b.get("threads") or {}
    fb_post = fb_raw.get("post", "")
    first_para = fb_post.split("\n\n")[0].strip() if fb_post else ""
    reels_desc = fb_raw.get("reelsDescription") or first_para[:280]
    return SocialPayload(
        schemaVersion=str(b.get("procedureVersion", "social-bundle-v2.0")),
        instagram=InstagramPayload(
            caption=ig_raw.get("caption", ""),
            reelsCaption=ig_raw.get("reelsCaption") or ig_raw.get("caption", ""),
            reelsCover=str((episode_dir / ig_raw["reelsCover"]).resolve()) if ig_raw.get("reelsCover") else "",
            carouselFiles=[str((episode_dir / rel).resolve()) for rel in (ig_raw.get("carouselFiles") or [])],
            dmKeyword=ig_raw.get("dmKeyword", ""),
        ) if ig_raw else None,
        facebook=FacebookPayload(
            post=fb_post,
            reelsDescription=reels_desc,
            albumFiles=[str((episode_dir / rel).resolve()) for rel in (fb_raw.get("albumFiles") or [])],
        ) if fb_raw else None,
        threads=ThreadsPayload(
            posts=list(th_raw.get("posts") or []),
            topicTag=th_raw.get("topicTag") or "",
            firstPostImage=str((episode_dir / th_raw["firstPostImage"]).resolve()) if th_raw.get("firstPostImage") else "",
        ) if th_raw else None,
    )


def load_release_manifest(
    episode_dir: Path,
    channel_key: str,
    channels_cfg: ChannelsConfig | None = None,
    affiliate_cfg: AffiliateConfig | None = None,
    project_root: Path | None = None,
    topic_dir: Path | None = None,
) -> ReleaseManifest | None:
    """지정 에피소드·채널의 출고 계약을 Read-Only로 로드한다.

    우선순위:
    1. 직접 지정된 manifest JSON 파일 또는 release_manifest.<ch>.json / manifest.<ch>.json
    2. upload_meta[.ch].json + social-release-v2 또는 social[.ch]/social_bundle.json
    해당 채널의 출고 파일이 전혀 없으면 None 반환(기본 채널 폴백 전면 차단).
    """
    cfg = channels_cfg or load_channels_config()
    aff_cfg = affiliate_cfg or load_affiliate_config()
    root = resolve_project_root(project_root)
    profile = cfg.get_channel(channel_key)
    is_default_channel = channel_key == cfg.defaultChannel

    explicit_manifest: Path | None = None
    if episode_dir.is_file() and episode_dir.suffix.lower() == ".json":
        raw_single = json.loads(episode_dir.read_text(encoding="utf-8"))
        if raw_single.get("channelKey") in (None, "", channel_key):
            explicit_manifest = episode_dir
            episode_dir = episode_dir.parent
        else:
            return None
    else:
        candidates = [
            episode_dir / f"release_manifest.{channel_key}.json",
            episode_dir / f"manifest.{channel_key}.json",
        ]
        if is_default_channel:
            candidates.extend([episode_dir / "release_manifest.json", episode_dir / "manifest.json"])
        for cand in candidates:
            if cand.exists():
                explicit_manifest = cand
                break

    if explicit_manifest is not None and explicit_manifest.exists():
        raw = json.loads(explicit_manifest.read_text(encoding="utf-8"))
        manifest = ReleaseManifest.model_validate(raw)
        manifest.sourcePath = str(explicit_manifest.resolve())
        if topic_dir:
            manifest.topicDir = str(topic_dir.resolve())
            if manifest.social is None:
                manifest.social = _load_social_from_topics(topic_dir, channel_key, cfg.defaultChannel)
        if manifest.bookTitle and not manifest.affiliate.active:
            manifest.affiliate = aff_cfg.resolve(manifest.bookTitle, channel_key)
        if manifest.video and manifest.video.path:
            manifest.video.path = str(_resolve_path(manifest.video.path, episode_dir, root))
        return manifest

    meta_path = (episode_dir / "upload_meta.json") if is_default_channel else (episode_dir / f"upload_meta.{channel_key}.json")
    social = _load_social_from_topics(topic_dir, channel_key, cfg.defaultChannel) if topic_dir else None
    if social is None:
        social = _load_social_from_episode(episode_dir, channel_key, cfg.defaultChannel)

    if not meta_path.exists() and social is None:
        return None

    ep_id = episode_dir.name
    yt_payload: YouTubePayload | None = None
    video_payload: VideoPayload | None = None
    book_title = ""
    book_author = ""
    resolved_aff = ResolvedAffiliate()

    if meta_path.exists():
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        ep_id = meta.get("episodeId") or ep_id
        script_path = episode_dir / "script.json"
        if script_path.exists():
            sc = json.loads(script_path.read_text(encoding="utf-8"))
            book_title = (sc.get("book") or {}).get("title", "")
            book_author = (sc.get("book") or {}).get("author", "")
        if book_title:
            resolved_aff = aff_cfg.resolve(book_title, channel_key)
        elif isinstance(meta.get("affiliate"), dict):
            resolved_aff = ResolvedAffiliate.model_validate(meta["affiliate"])

        v_path = (root / "output" / f"{ep_id}.mp4") if is_default_channel else (root / "output" / f"{ep_id}.{channel_key}.mp4")
        if v_path.exists():
            video_payload = VideoPayload(
                path=str(v_path.resolve()),
                sha256=file_sha256(v_path),
                hasLicensedBgmOnly=True,
            )

        sub_dir = episode_dir / "generated" / "subtitles"
        subtitle_tracks: dict[str, str] = {}
        if profile.youtube.uploadCaptions and sub_dir.exists():
            for lang in profile.youtube.captionLanguages:
                cand = sub_dir / f"{lang}.srt"
                if cand.exists():
                    subtitle_tracks[lang] = str(cand.resolve())

        credits_text = ""
        if is_default_channel and meta.get("appendCredits", True):
            gen_dir = episode_dir / "generated"
            if gen_dir.exists():
                credit_files = sorted(gen_dir.glob("description_credits*.txt"))
                if credit_files:
                    credits_text = credit_files[-1].read_text(encoding="utf-8").strip()

        raw_locs = dict(meta.get("localizations") or {})
        if profile.youtube.localizationLanguages:
            allowed_locs = set(profile.youtube.localizationLanguages)
            raw_locs = {k: v for k, v in raw_locs.items() if k in allowed_locs}

        yt_payload = YouTubePayload(
            title=meta.get("title", ""),
            description=meta.get("description", ""),
            tags=list(meta.get("tags") or []),
            categoryId=str(meta.get("categoryId") or profile.youtube.categoryId),
            privacyStatus=meta.get("privacyStatus", "private"),
            madeForKids=bool(meta.get("madeForKids", False)),
            embeddable=bool(meta.get("embeddable", True)),
            publicStatsViewable=bool(meta.get("publicStatsViewable", True)),
            license=meta.get("license", "youtube"),
            defaultLanguage=meta.get("defaultLanguage") or profile.language,
            defaultAudioLanguage=meta.get("defaultAudioLanguage") or profile.language,
            pinnedComment=meta.get("pinnedComment", ""),
            credits=credits_text,
            localizations=raw_locs,
            subtitleTracks=subtitle_tracks,
        )

        # Fallback: load inline platforms.{instagram,facebook,threads} from upload_meta.<ch>.json when social bundle absent
        if social is None and isinstance(meta.get("platforms"), dict):
            plat_raw = meta["platforms"]
            ig_p = plat_raw.get("instagram") or {}
            fb_p = plat_raw.get("facebook") or {}
            th_p = plat_raw.get("threads") or {}
            ig_obj = (
                InstagramPayload(
                    caption=str(ig_p.get("caption") or ""),
                    reelsCaption=str(ig_p.get("reelsCaption") or ig_p.get("caption") or ""),
                )
                if ig_p
                else None
            )
            fb_body = str(fb_p.get("post") or fb_p.get("description") or "")
            fb_obj = (
                FacebookPayload(
                    post=fb_body,
                    reelsDescription=str(fb_p.get("reelsDescription") or fb_p.get("description") or fb_body[:280]),
                )
                if fb_p
                else None
            )
            th_posts = list(th_p.get("posts") or ([th_p["text"]] if th_p.get("text") else []))
            th_obj = ThreadsPayload(posts=[str(x) for x in th_posts if str(x).strip()], topicTag=str(th_p.get("topicTag") or "")) if th_posts else None
            if any((ig_obj, fb_obj, th_obj)):
                social = SocialPayload(schemaVersion="upload-meta-platforms-1.0", instagram=ig_obj, facebook=fb_obj, threads=th_obj)

    return ReleaseManifest(
        schemaVersion="legacy-compat-1.0",
        episodeId=ep_id,
        channelKey=channel_key,
        language=profile.language,
        sourcePath=str(meta_path.resolve() if meta_path.exists() else episode_dir.resolve()),
        topicDir=str(topic_dir.resolve()) if topic_dir else "",
        gatesPassed=True,
        bookTitle=book_title,
        bookAuthor=book_author,
        video=video_payload,
        youtube=yt_payload,
        social=social,
        affiliate=resolved_aff,
    )
