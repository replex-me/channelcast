"""ChannelCast 격리 회귀 테스트 스위트 (tmp_path 전용 — 실제 에피소드 무수정).

독립 시니어 코드 리뷰에서 지적된 모든 CRITICAL/HIGH/MEDIUM 회귀 케이스 포함.
"""
from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import httpx
import pytest

from channelcast.adapters import (
    AdapterRegistry,
    FacebookAdapter,
    InstagramAdapter,
    ThreadsAdapter,
    YouTubeShortsAdapter,
)
from channelcast.auth import AuthRequiredError, TokenLifecycleManager, load_youtube_credentials
from channelcast.contracts import (
    AffiliateConfig,
    ChannelProfile,
    ChannelsConfig,
    FacebookPayload,
    GovernanceConfig,
    InstagramPayload,
    MediaHostingConfig,
    MetaChannelConfig,
    Platform,
    ReleaseManifest,
    SocialPayload,
    Target,
    ThreadsPayload,
    VideoPayload,
    YouTubeChannelConfig,
    YouTubePayload,
    _canonical_payload_hash,
    file_sha256,
    load_release_manifest,
    verify_social_release_v2,
)
from channelcast.gates import GateContext, PreflightGateChain
from channelcast.governance import VelocityAndCircuitGovernor
from channelcast.http_client import MetaApiError, ResilientMetaClient, sanitize_secret_text
from channelcast.ledger import PublishingLedger
from channelcast.orchestrator import ChannelCastOrchestrator
from channelcast.scheduler import compute_channel_target_slot, compute_next_slot
from channelcast.state_machine import InvalidStateTransitionError, JobStatus, StepStatus, validate_transition


class DummyNotifier:
    def __init__(self) -> None:
        self.events: list[tuple[str, str, str]] = []

    def notify(self, level: str, title: str, message: str, context: dict[str, Any] | None = None) -> None:
        self.events.append((level, title, message))


class DummyMediaHost:
    def __init__(self) -> None:
        self.staged: list[str] = []
        self.cleaned: bool = False

    def stage(self, local_path: Path, key_prefix: str) -> str:
        self.staged.append(local_path.name)
        return f"https://staging.example.com/{key_prefix}/{local_path.name}"

    def cleanup(self) -> None:
        self.cleaned = True


def _sample_channels_cfg(tmp_path: Path) -> ChannelsConfig:
    return ChannelsConfig(
        defaultChannel="kr",
        channels={
            "kr": ChannelProfile(
                name="애크미",
                handle="@애크미.테스트",
                language="ko",
                country="KR",
                timezone="Asia/Seoul",
                preferredSlotsLocal=["12:00", "18:00"],
                preferredDays=["FRI", "SAT", "SUN"],
                titleMaxChars=30,
                titleAvoidChars=["#", "[", "]", "!"],
                maxTags=5,
                youtube=YouTubeChannelConfig(enabled=True, channelId="UC_KR", tokenPath=str(tmp_path / "yt_kr.json")),
                meta=MetaChannelConfig(
                    enabled=True,
                    handle="@acmekorea",
                    instagramAccountId="IG_KR",
                    facebookPageId="FB_KR",
                    threadsUserId="TH_KR",
                    tokenPath=str(tmp_path / "meta_kr.json"),
                ),
            ),
            "en": ChannelProfile(
                name="AcmeGlobal",
                handle="@AcmeGlobal",
                language="en",
                country="US",
                timezone="America/New_York",
                preferredSlotsLocal=["17:00", "12:00"],
                preferredDays=["FRI", "SAT", "SUN"],
                titleMaxChars=50,
                titleAvoidChars=["#", "[", "]", "|"],
                maxTags=5,
                youtube=YouTubeChannelConfig(
                    enabled=True,
                    channelId="UC_EN",
                    tokenPath=str(tmp_path / "yt_en.json"),
                    uploadCaptions=True,
                    captionLanguages=["es", "pt"],
                ),
                meta=MetaChannelConfig(
                    enabled=True,
                    handle="@acmeglobal",
                    instagramAccountId="IG_EN",
                    facebookPageId="FB_EN",
                    threadsUserId="TH_EN",
                    tokenPath=str(tmp_path / "meta_en.json"),
                ),
            ),
            "es": ChannelProfile(
                name="Acme Español",
                handle="@acmeespanol",
                language="es",
                country="MX",
                timezone="America/Mexico_City",
                preferredSlotsLocal=["18:00"],
                preferredDays=["FRI", "SAT", "SUN"],
                youtube=YouTubeChannelConfig(enabled=False),
                meta=MetaChannelConfig(
                    enabled=True,
                    handle="@acmeespanol",
                    instagramAccountId="IG_ES",
                    facebookPageId="FB_ES",
                    threadsUserId="TH_ES",
                    tokenPath=str(tmp_path / "meta_es.json"),
                ),
            ),
        },
        mediaHosting=MediaHostingConfig(bucket="test-bucket"),
        governance=GovernanceConfig(youtubeDailyQuotaCap=8500, minCooldownSec=0),
    )


def _make_real_social_v2_release(rel_dir: Path, channel: str, bundle_payload: dict[str, Any], extra_files: dict[str, bytes]) -> None:
    """scripts/social_artifacts.py와 바이트 단위 동일한 social-release-v2 구조 생성."""
    rel_dir.mkdir(parents=True, exist_ok=True)
    for rel, content in extra_files.items():
        fp = rel_dir / rel
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_bytes(content)

    bundle_path = rel_dir / "bundle.json"
    bundle_path.write_text(json.dumps(bundle_payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    rows: list[dict[str, Any]] = []
    for entry in bundle_payload["files"]:
        fp = rel_dir / entry["relativePath"]
        rows.append(
            {
                "role": entry["role"],
                "logical_index": entry["logicalIndex"],
                "relative_path": entry["relativePath"],
                "bytes": fp.stat().st_size,
                "sha256": file_sha256(fp),
            }
        )
    rows.append(
        {
            "role": "bundle",
            "logical_index": 1,
            "relative_path": "bundle.json",
            "bytes": bundle_path.stat().st_size,
            "sha256": file_sha256(bundle_path),
        }
    )
    snap = {
        "schema_version": "social-release-v2",
        "channel": channel,
        "files": rows,
        "payload_hash": _canonical_payload_hash(rows),
    }
    (rel_dir / "release_manifest.json").write_text(
        json.dumps({"schema_version": "social-release-v2", "release_id": f"rel-{channel}-01", "payload_snapshot": snap}, indent=2),
        encoding="utf-8",
    )


# ---------------------------------------------------------------------------
# 1. C1 회귀: 실제 social-release-v2 스키마(releases/<id>/, payload_snapshot, dict files, body, items)
# ---------------------------------------------------------------------------

def test_social_release_v2_real_schema_parsing_and_tamper_detection(tmp_path: Path) -> None:
    cfg = _sample_channels_cfg(tmp_path)
    ep_dir = tmp_path / "episodes" / "ep01"
    ep_dir.mkdir(parents=True)
    topic_dir = tmp_path / "topics" / "no-rules"

    # IG release
    ig_rel = topic_dir / "instagram" / "releases" / "rel-ig-01"
    _make_real_social_v2_release(
        ig_rel,
        "instagram",
        {
            "schemaVersion": "social-release-v2",
            "channel": "instagram",
            "caption": "인스타 캡션 본문",
            "files": [
                {"role": "carousel_slide", "logicalIndex": 1, "relativePath": "carousel/01_cover.png", "kind": "image"},
                {"role": "carousel_slide", "logicalIndex": 2, "relativePath": "carousel/02_body.png", "kind": "image"},
                {"role": "reels_cover", "logicalIndex": 1, "relativePath": "instagram_reels_cover.png", "kind": "image"},
                {"role": "caption", "logicalIndex": 1, "relativePath": "caption.txt", "kind": "text"},
            ],
        },
        {
            "carousel/01_cover.png": b"png1",
            "carousel/02_body.png": b"png2",
            "instagram_reels_cover.png": b"cover",
            "caption.txt": "인스타 캡션 본문".encode(),
        },
    )

    # FB release (body 키 + fb_visual role)
    fb_rel = topic_dir / "facebook" / "releases" / "rel-fb-01"
    _make_real_social_v2_release(
        fb_rel,
        "facebook",
        {
            "schemaVersion": "social-release-v2",
            "channel": "facebook",
            "body": "페이스북 현장 칼럼 첫 문단\n\n둘째 문단 본문",
            "files": [
                {"role": "fb_visual", "logicalIndex": 1, "relativePath": "visuals/01_chart.png", "kind": "image"},
                {"role": "post", "logicalIndex": 1, "relativePath": "post.txt", "kind": "text"},
            ],
        },
        {
            "visuals/01_chart.png": b"fbpng",
            "post.txt": "페이스북 현장 칼럼 첫 문단\n\n둘째 문단 본문".encode(),
        },
    )

    # Threads release (items[*].{topicTag, posts[*].text, visualRelativePath})
    th_rel = topic_dir / "threads" / "releases" / "rel-th-01"
    _make_real_social_v2_release(
        th_rel,
        "threads",
        {
            "schemaVersion": "social-release-v2",
            "channel": "threads",
            "files": [
                {"role": "threads_visual", "logicalIndex": 1, "relativePath": "item_01_visual.png", "kind": "image"},
                {"role": "threads_preview", "logicalIndex": 1, "relativePath": "threads_preview.txt", "kind": "text"},
            ],
            "items": [
                {
                    "index": 1,
                    "day": 1,
                    "topicTag": "직장인",
                    "posts": [{"text": "스레드 첫 글"}, {"text": "스레드 둘째 글"}],
                    "visualRelativePath": "item_01_visual.png",
                }
            ],
        },
        {"item_01_visual.png": b"thpng", "threads_preview.txt": "스레드 첫 글\n스레드 둘째 글".encode()},
    )

    manifest = load_release_manifest(ep_dir, "kr", channels_cfg=cfg, project_root=tmp_path, topic_dir=topic_dir)
    assert manifest is not None and manifest.social is not None
    assert len(manifest.social.instagram.carouselFiles) == 2
    assert manifest.social.instagram.reelsCover.endswith("instagram_reels_cover.png")
    assert manifest.social.facebook.post.startswith("페이스북 현장 칼럼")
    assert len(manifest.social.facebook.albumFiles) == 1
    assert manifest.social.threads.posts == ["스레드 첫 글", "스레드 둘째 글"]
    assert manifest.social.threads.topicTag == "직장인"

    # 파일 변조 시 verify_social_release_v2 즉시 차단
    (ig_rel / "carousel/01_cover.png").write_bytes(b"TAMPERED")
    with pytest.raises(ValueError, match="크기 불일치|SHA-256 불일치"):
        verify_social_release_v2(ig_rel)


# ---------------------------------------------------------------------------
# 2. C2 회귀: 비-UTC 타임존(KR +09:00 vs EN -05:00)에서 claim_due_jobs 정확성
# ---------------------------------------------------------------------------

def test_utc_normalized_claim_due_jobs_across_timezones(tmp_path: Path) -> None:
    ledger = PublishingLedger(tmp_path / "state.db")
    # KR 12:00+09:00 == 03:00 UTC, EN 12:00-05:00 == 17:00 UTC
    j_kr, _ = ledger.upsert_planned_job(
        episode_id="ep01", channel_key="kr", platform=Platform.INSTAGRAM, target=Target.IG_REEL,
        content_sha256="sha_kr", manifest_path=str(tmp_path), scheduled_at="2026-12-18T12:00:00+09:00",
    )
    j_en, _ = ledger.upsert_planned_job(
        episode_id="ep01", channel_key="en", platform=Platform.INSTAGRAM, target=Target.IG_REEL,
        content_sha256="sha_en", manifest_path=str(tmp_path), scheduled_at="2026-12-18T12:00:00-05:00",
    )

    # 2026-12-18 04:00 UTC(=한국 13:00, 뉴욕 12-17 23:00): KR만 도래, EN은 13시간 남음!
    claimed1 = ledger.claim_next_due_job("w1", now_iso="2026-12-18T04:00:00+00:00")
    assert claimed1 is not None and claimed1["job_id"] == j_kr["job_id"]
    ledger.transition_job(j_kr["job_id"], JobStatus.PUBLISHED, expected_lease_owner="w1")

    # EN은 아직 도래 전(17:00 UTC)이므로 12:00 UTC에는 None
    claimed2 = ledger.claim_next_due_job("w1", now_iso="2026-12-18T12:00:00+00:00")
    assert claimed2 is None

    # 17:00 UTC 도달 시 EN 정확히 도래
    claimed3 = ledger.claim_next_due_job("w1", now_iso="2026-12-18T17:00:00+00:00")
    assert claimed3 is not None and claimed3["job_id"] == j_en["job_id"]


# ---------------------------------------------------------------------------
# 3. C3 회귀: defer_captions=True 시 무한 이연 방지 + post_comment 선행 완료
# ---------------------------------------------------------------------------

def test_youtube_defer_captions_runs_comment_first_and_finishes_next_day(tmp_path: Path) -> None:
    cfg = _sample_channels_cfg(tmp_path)
    ledger = PublishingLedger(tmp_path / "state.db")
    ep_dir = tmp_path / "episodes" / "ep01"
    ep_dir.mkdir(parents=True)
    video = tmp_path / "output" / "ep01.en.mp4"
    video.parent.mkdir(parents=True)
    video.write_bytes(b"en-mp4")
    es_srt = ep_dir / "es.srt"
    es_srt.write_text("1\n00:00:00,000 --> 00:00:01,000\nHola\n", encoding="utf-8")

    manifest = ReleaseManifest(
        episodeId="ep01", channelKey="en", language="en", gatesPassed=True,
        video=VideoPayload(path=str(video), sha256=file_sha256(video), durationSec=50.0),
        youtube=YouTubePayload(
            title="Why Companies Keep Adding Rules",
            description="Sharp book insight.",
            tags=["Culture"],
            defaultLanguage="en",
            defaultAudioLanguage="en",
            pinnedComment="Book: No Rules Rules",
            localizations={"es": {"title": "Por que?", "description": "Desc"}},
            subtitleTracks={"es": str(es_srt)},
        ),
    )
    (ep_dir / "release_manifest.en.json").write_text(manifest.model_dump_json(), encoding="utf-8")

    calls: list[str] = []

    class FakeYT:
        def channels(self):
            m = MagicMock()
            m.list.return_value.execute.return_value = {"items": [{"id": "UC_EN", "snippet": {"title": "AcmeGlobal"}}]}
            return m
        def videos(self):
            m = MagicMock()
            m.insert.side_effect = lambda **kw: (calls.append("insert"), MagicMock(next_chunk=lambda **nk: (None, {"id": "VID_9"})))[1]
            m.update.side_effect = lambda **kw: (calls.append("update"), MagicMock(execute=lambda: {"id": "VID_9"}))[1]
            return m
        def commentThreads(self):
            m = MagicMock()
            m.insert.side_effect = lambda **kw: (calls.append("comment"), MagicMock(execute=lambda: {"id": "CMT_9"}))[1]
            return m
        def captions(self):
            m = MagicMock()
            m.insert.side_effect = lambda **kw: (calls.append("caption:es"), MagicMock(execute=lambda: {"id": "CAP_9"}))[1]
            return m

    reg = AdapterRegistry()
    reg.register(YouTubeShortsAdapter(youtube_client_factory=lambda p, ni: FakeYT()))
    orch = ChannelCastOrchestrator(
        channels_cfg=cfg, affiliate_cfg=AffiliateConfig(), ledger=ledger, registry=reg,
        media_host=DummyMediaHost(), notifier=DummyNotifier(), project_root=tmp_path,
    )
    job_id = orch.plan_episode(ep_dir, channel_keys=["en"], targets=[Target.SHORT])[0].job_id

    # 1일차(defer_captions=True): insert -> update -> comment 완료 후 caption:es만 이연!
    r1 = orch.execute_job(ledger.get_job(job_id), defer_captions=True)
    assert r1.outcome == "DEFERRED"
    assert calls == ["insert", "update", "comment"]
    assert r1.external_id == "VID_9"

    # 2일차(똑같이 defer_captions=True로 Dagu 실행해도): 이번 실행에서 upload_video를 안 했으므로 caption:es 정상 완료!
    r2 = orch.execute_job(ledger.get_job(job_id), defer_captions=True)
    assert r2.outcome == "PUBLISHED"
    assert calls == ["insert", "update", "comment", "caption:es"]


# ---------------------------------------------------------------------------
# 4. C4 & H8 회귀: IG Carousel / FB Album primary_external_id가 최종 게시 ID인지 검증
# ---------------------------------------------------------------------------

def test_instagram_carousel_and_fb_album_record_final_post_id(tmp_path: Path) -> None:
    cfg = _sample_channels_cfg(tmp_path)
    (tmp_path / "meta_kr.json").write_text(
        json.dumps({"pageAccessToken": "FB_TOK", "instagramAccessToken": "IG_TOK"}), encoding="utf-8"
    )
    ledger = PublishingLedger(tmp_path / "state.db")

    ep_dir = tmp_path / "episodes" / "ep01"
    ep_dir.mkdir(parents=True)
    s1 = ep_dir / "01.png"
    s2 = ep_dir / "02.png"
    s1.write_bytes(b"img1")
    s2.write_bytes(b"img2")

    manifest = ReleaseManifest(
        episodeId="ep01", channelKey="kr", language="ko",
        social=SocialPayload(
            instagram=InstagramPayload(caption="인스타 캡션", carouselFiles=[str(s1), str(s2)]),
            facebook=FacebookPayload(post="페북 칼럼 본문", albumFiles=[str(s1)]),
        ),
    )
    (ep_dir / "release_manifest.kr.json").write_text(manifest.model_dump_json(), encoding="utf-8")

    class FakeHttp:
        def post(self, url: str, *, data=None, headers=None, timeout=None, idempotent=False):
            if url.endswith("/media"):
                if data.get("is_carousel_item") == "true":
                    return {"id": f"CHILD_{len(data['image_url'])}"}
                return {"id": "PARENT_999"}
            if url.endswith("/media_publish"):
                return {"id": "FINAL_IG_POST_777"}
            if url.endswith("/photos"):
                return {"id": "UNPUB_PHOTO_111"}
            if url.endswith("/feed"):
                return {"id": "FINAL_FB_POST_888"}
            return {}
        def wait_container_ready(self, base, cid, tok, **kw):
            return "FINISHED"

    http = FakeHttp()
    reg = AdapterRegistry()
    reg.register(InstagramAdapter(http_client=http))
    reg.register(FacebookAdapter(http_client=http))
    orch = ChannelCastOrchestrator(
        channels_cfg=cfg, ledger=ledger, registry=reg,
        media_host=DummyMediaHost(), notifier=DummyNotifier(), project_root=tmp_path,
    )

    items = orch.plan_episode(ep_dir, channel_keys=["kr"], targets=[Target.IG_CAROUSEL, Target.FB_ALBUM])
    by_t = {it.target: it.job_id for it in items}

    r_ig = orch.execute_job(ledger.get_job(by_t[Target.IG_CAROUSEL]))
    assert r_ig.outcome == "PUBLISHED"
    assert r_ig.external_id == "FINAL_IG_POST_777"
    assert ledger.get_job(by_t[Target.IG_CAROUSEL])["primary_external_id"] == "FINAL_IG_POST_777"

    r_fb = orch.execute_job(ledger.get_job(by_t[Target.FB_ALBUM]))
    assert r_fb.outcome == "PUBLISHED"
    assert r_fb.external_id == "FINAL_FB_POST_888"
    assert ledger.get_job(by_t[Target.FB_ALBUM])["primary_external_id"] == "FINAL_FB_POST_888"


# ---------------------------------------------------------------------------
# 5. C5 & M1 회귀: 스페인어 "todo" 정상 통과 + 비KR 한글 1자 차단 + 내부 TODO 차단
# ---------------------------------------------------------------------------

def test_spanish_word_todo_passes_while_internal_todo_and_hangul_blocked(tmp_path: Path) -> None:
    cfg = _sample_channels_cfg(tmp_path)
    # 스페인어 정상 포스트에 "todo" 포함 → 통과해야 함!
    es_manifest = ReleaseManifest(
        episodeId="ep01", channelKey="es", language="es",
        social=SocialPayload(threads=ThreadsPayload(posts=["Cuando todo parece bloqueado, mira las reglas."])),
    )
    rep_es = PreflightGateChain.static_only().run(
        GateContext(manifest=es_manifest, profile=cfg.get_channel("es"), channels_cfg=cfg, platform=Platform.THREADS, target=Target.THREADS)
    )
    assert rep_es.passed

    # 비KR 채널에 한글 단 1자("책")라도 들어가면 차단!
    leak_manifest = ReleaseManifest(
        episodeId="ep01", channelKey="es", language="es",
        social=SocialPayload(threads=ThreadsPayload(posts=["Todo bien 책"])),
    )
    rep_leak = PreflightGateChain.static_only().run(
        GateContext(manifest=leak_manifest, profile=cfg.get_channel("es"), channels_cfg=cfg, platform=Platform.THREADS, target=Target.THREADS)
    )
    assert not rep_leak.passed
    assert any(f.rule_code == "PREFLIGHT_LANG_HANGUL_LEAK" for f in rep_leak.hard_fails)

    # 내부 마커 "TODO:" 는 차단!
    todo_manifest = ReleaseManifest(
        episodeId="ep01", channelKey="es", language="es",
        social=SocialPayload(threads=ThreadsPayload(posts=["TODO: agregar enlace de afiliado"])),
    )
    rep_todo = PreflightGateChain.static_only().run(
        GateContext(manifest=todo_manifest, profile=cfg.get_channel("es"), channels_cfg=cfg, platform=Platform.THREADS, target=Target.THREADS)
    )
    assert any(f.rule_code == "AFFILIATE_INTERNAL_TODO_LEAK" for f in rep_todo.hard_fails)


# ---------------------------------------------------------------------------
# 6. H1 & H2 회귀: 만료 23시간 전 토큰은 EXPIRED가 아닌 D-1 갱신 대상 + 시크릿 마스킹
# ---------------------------------------------------------------------------

def test_token_23h_remaining_triggers_refresh_and_masks_secrets(tmp_path: Path) -> None:
    cfg = _sample_channels_cfg(tmp_path)
    for prof in cfg.channels.values():
        prof.youtube.enabled = False
    cfg.channels["en"].meta.enabled = False
    cfg.channels["es"].meta.enabled = False

    now = datetime(2026, 12, 17, 0, 0, tzinfo=UTC)
    tok_path = tmp_path / "meta_kr.json"
    tok_path.write_text(
        json.dumps(
            {
                "tokenType": "system_user_permanent",
                "pageAccessToken": "PERM_FB",
                "instagramAccessToken": "PERM_IG",
                "threadsAccessToken": "SECRET_OLD_TOKEN",
                "threadsExpiresAt": (now + timedelta(hours=23)).isoformat(timespec="seconds"),
            }
        ),
        encoding="utf-8",
    )

    transport = httpx.MockTransport(
        lambda req: httpx.Response(200, json={"access_token": "NEW_TH_TOK", "expires_in": 60 * 86400})
    )
    ledger = PublishingLedger(tmp_path / "state.db")
    notifier = DummyNotifier()
    mgr = TokenLifecycleManager(cfg, ledger, notifier, http_client=ResilientMetaClient(client=httpx.Client(transport=transport)))

    results = mgr.run_watchdog(refresh_meta=True, now=now)
    by_key = {r.token_key: r for r in results}
    assert by_key["threads:kr"].status == "ACTIVE"
    assert by_key["threads:kr"].days_remaining == 60
    # 갱신 성공 시 중복 WARN 알림 없이 INFO 알림 1건만
    assert [lvl for lvl, _, _ in notifier.events] == ["INFO"]

    # 시크릿 쿼리 마스킹 검증
    sanitized = sanitize_secret_text("https://graph.threads.net/refresh?access_token=SUPER_SECRET_123&client_secret=XYZ")
    assert "SUPER_SECRET_123" not in sanitized
    assert "XYZ" not in sanitized
    assert "REDACTED" in sanitized


# ---------------------------------------------------------------------------
# 7. H3 & M3 회귀: 비멱등 POST 재시도 금지 + X-Business-Use-Case-Usage 파싱
# ---------------------------------------------------------------------------

def test_resilient_client_does_not_retry_non_idempotent_post_and_parses_buc_header() -> None:
    calls = {"post": 0, "get": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "POST":
            calls["post"] += 1
            return httpx.Response(502, json={"error": {"code": 2, "message": "bad gateway"}})
        calls["get"] += 1
        return httpx.Response(
            200,
            json={"ok": True},
            headers={"X-Business-Use-Case-Usage": json.dumps({"123": [{"call_count": 42, "total_time": 18}]})},
        )

    client = ResilientMetaClient(client=httpx.Client(transport=httpx.MockTransport(handler)))
    with pytest.raises(MetaApiError):
        client.post("https://graph.facebook.com/v22.0/page/feed", data={"message": "hi"})
    assert calls["post"] == 1  # 비멱등 POST는 절대 중복 재시도 금지!

    client.get("https://graph.facebook.com/v22.0/me")
    assert client.last_usage.call_count_pct == 42


# ---------------------------------------------------------------------------
# 8. H4 회귀: 월요일 계획 시 Day 3 Carousel이 Day 1 Reel(금요일)보다 뒤(일요일)에 배치
# ---------------------------------------------------------------------------

def test_day1_anchor_keeps_carousel_after_reel_on_monday(tmp_path: Path) -> None:
    cfg = _sample_channels_cfg(tmp_path)
    kr = cfg.get_channel("kr")
    ledger = PublishingLedger(tmp_path / "state.db")

    mon = datetime(2026, 12, 14, 9, 0, tzinfo=timezone(timedelta(hours=9)))
    anchor = compute_next_slot(kr, now=mon)  # 금요일 2026-12-18T12:00:00+09:00
    assert anchor.startswith("2026-12-18T12:00:00")

    carousel_slot = compute_channel_target_slot("kr", kr, Platform.INSTAGRAM, Target.IG_CAROUSEL, ledger, now=mon, anchor_local_iso=anchor)
    threads_slot = compute_channel_target_slot("kr", kr, Platform.THREADS, Target.THREADS, ledger, now=mon, anchor_local_iso=anchor)
    assert carousel_slot.startswith("2026-12-20T12:00:00")  # 금+2일 = 일요일
    assert threads_slot.startswith("2026-12-22T12:00:00")   # 금+4일 = 화요일


# ---------------------------------------------------------------------------
# 9. Threads 부분 실패 재개 + 서킷 수동 잠금 유지(M4) + 비대화형 OAuth Fail-Fast
# ---------------------------------------------------------------------------

def test_threads_resume_and_manual_circuit_lock_preserved(tmp_path: Path) -> None:
    cfg = _sample_channels_cfg(tmp_path)
    (tmp_path / "meta_kr.json").write_text(json.dumps({"threadsAccessToken": "TH_TOK"}), encoding="utf-8")
    ledger = PublishingLedger(tmp_path / "state.db")

    # 수동 잠금(hard_trip=True) 후 일반 실패(hard_trip=False)가 와도 30분 자동 해제로 완화되지 않아야 함
    vel = VelocityAndCircuitGovernor(ledger, GovernanceConfig(minCooldownSec=0))
    assert vel.record_failure("en", Platform.THREADS, hard_trip=True) == "OPEN_MANUAL"
    assert vel.record_failure("en", Platform.THREADS, hard_trip=False) == "OPEN_MANUAL"
    ok, code, _ = vel.check_can_publish("en", Platform.THREADS)
    assert not ok and code == "GOVERNANCE_CIRCUIT_OPEN_MANUAL"

    # 비대화형 YouTube 인증 즉시 실패 검증
    with pytest.raises(AuthRequiredError):
        load_youtube_credentials(tmp_path / "no.json", tmp_path / "no_tok.json", non_interactive=True)

    # 터미널 상태 재전이 불가 검증
    with pytest.raises(InvalidStateTransitionError):
        validate_transition(JobStatus.PUBLISHED, JobStatus.SCHEDULED)

    # Threads 3번째 포스트 실패 → 2차 재개 시 1~2번 미중복
    ep_dir = tmp_path / "episodes" / "ep01"
    ep_dir.mkdir(parents=True)
    manifest = ReleaseManifest(
        episodeId="ep01", channelKey="kr", language="ko",
        social=SocialPayload(threads=ThreadsPayload(posts=["첫째", "둘째", "셋째"], topicTag="직장인")),
    )
    (ep_dir / "release_manifest.kr.json").write_text(manifest.model_dump_json(), encoding="utf-8")

    posted: list[tuple[str, str | None]] = []
    fail_once = {"flag": False}

    class FakeHttp:
        def post(self, url: str, *, data=None, headers=None, timeout=None, idempotent=False):
            if url.endswith("/threads"):
                txt = data["text"]
                if txt == "셋째" and not fail_once["flag"]:
                    fail_once["flag"] = True
                    raise MetaApiError("tmp", status_code=500, error_code=2)
                posted.append((txt, data.get("reply_to_id")))
                return {"id": f"C{len(posted)}"}
            return {"id": f"P_{data['creation_id']}"}

    reg = AdapterRegistry()
    reg.register(ThreadsAdapter(http_client=FakeHttp()))
    orch = ChannelCastOrchestrator(
        channels_cfg=cfg, ledger=ledger, registry=reg,
        media_host=DummyMediaHost(), notifier=DummyNotifier(), project_root=tmp_path,
    )
    job_id = orch.plan_episode(ep_dir, channel_keys=["kr"], targets=[Target.THREADS])[0].job_id
    r1 = orch.execute_job(ledger.get_job(job_id))
    assert r1.outcome == "RETRY_SCHEDULED"
    # 실패 스텝이 FAILED로 기록되었는지 확인 (H5)
    steps_after_fail = {s["step_key"]: s for s in ledger.get_steps(job_id)}
    assert steps_after_fail["create_post:2"]["status"] == StepStatus.FAILED.value
    assert steps_after_fail["publish_post:0"]["status"] == StepStatus.DONE.value
    assert steps_after_fail["publish_post:1"]["status"] == StepStatus.DONE.value

    r2 = orch.execute_job(ledger.get_job(job_id))
    assert r2.outcome == "PUBLISHED"
    assert r2.external_id == "P_C1"
    assert posted == [("첫째", None), ("둘째", "P_C1"), ("셋째", "P_C2")]
