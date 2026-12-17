"""Pre-flight Specification Gate 체인 (정적 계약 게이트 + 런타임 거버넌스 게이트 분리).

HARD_FAIL이 1건이라도 나오면 외부 API를 단 1회도 호출하지 않고 즉시 차단한다.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Protocol

from .contracts import (
    ChannelProfile,
    ChannelsConfig,
    Platform,
    ReleaseManifest,
    Target,
    file_sha256,
)
from .governance import QuotaGovernor, VelocityAndCircuitGovernor
from .plugins import GATE_GROUP, discover_plugins

HANGUL_RE = re.compile(r"[가-힣]")
KANA_RE = re.compile(r"[\u3040-\u30ff]")
CJK_RE = re.compile(r"[\u4e00-\u9fff]")


class Severity(StrEnum):
    HARD_FAIL = "HARD_FAIL"
    WARN = "WARN"


@dataclass(frozen=True)
class GateFinding:
    rule_code: str
    severity: Severity
    message: str


@dataclass(frozen=True)
class GateReport:
    findings: list[GateFinding]

    @property
    def passed(self) -> bool:
        return not any(f.severity == Severity.HARD_FAIL for f in self.findings)

    @property
    def hard_fails(self) -> list[GateFinding]:
        return [f for f in self.findings if f.severity == Severity.HARD_FAIL]

    @property
    def warnings(self) -> list[GateFinding]:
        return [f for f in self.findings if f.severity == Severity.WARN]


@dataclass(frozen=True)
class GateContext:
    manifest: ReleaseManifest
    profile: ChannelProfile
    channels_cfg: ChannelsConfig
    platform: Platform
    target: Target
    estimated_quota: int = 0
    quota_governor: QuotaGovernor | None = None
    velocity_governor: VelocityAndCircuitGovernor | None = None


class PreflightRule(Protocol):
    def evaluate(self, ctx: GateContext) -> list[GateFinding]: ...


def _collect_target_texts(manifest: ReleaseManifest, target: Target) -> list[str]:
    texts: list[str] = []
    if target == Target.SHORT and manifest.youtube:
        yt = manifest.youtube
        texts.extend([yt.title, yt.description, yt.pinnedComment, yt.credits, *yt.tags])
    elif target == Target.IG_REEL and manifest.social and manifest.social.instagram:
        texts.append(manifest.social.instagram.reelsCaption or manifest.social.instagram.caption)
    elif target == Target.IG_CAROUSEL and manifest.social and manifest.social.instagram:
        texts.append(manifest.social.instagram.caption)
    elif target == Target.FB_REEL and manifest.social and manifest.social.facebook:
        texts.append(manifest.social.facebook.reelsDescription)
    elif target == Target.FB_ALBUM and manifest.social and manifest.social.facebook:
        texts.append(manifest.social.facebook.post)
    elif target == Target.THREADS and manifest.social and manifest.social.threads:
        texts.extend(manifest.social.threads.posts)
        if manifest.social.threads.topicTag:
            texts.append(manifest.social.threads.topicTag)
    return [t for t in texts if t and t.strip()]


def _check_foreign_social_path(channel_key: str, file_path: str, default_channel: str) -> bool:
    """비기본 채널 소셜 미디어 경로에 채널 키가 격리되어 있는지 확인."""
    if channel_key == default_channel:
        return True
    norm = file_path.replace("\\", "/")
    return (
        f"social.{channel_key}/" in norm
        or f"/{channel_key}/" in norm
        or f".{channel_key}." in Path(norm).name
    )


class ContractIntegrityGate:
    """출고 게이트 통과 여부, 파일 존재, 영상 SHA-256 일치, 비기본 채널 경로 격리 검증."""

    def evaluate(self, ctx: GateContext) -> list[GateFinding]:
        out: list[GateFinding] = []
        m = ctx.manifest
        ch = m.channelKey
        default_ch = ctx.channels_cfg.defaultChannel
        if not m.gatesPassed:
            out.append(GateFinding("CONTRACT_GATES_NOT_PASSED", Severity.HARD_FAIL, "출고 게이트(gatesPassed) 미통과 에피소드"))

        if ctx.target in (Target.SHORT, Target.IG_REEL, Target.FB_REEL):
            if not m.video or not m.video.path:
                out.append(GateFinding("CONTRACT_VIDEO_MISSING", Severity.HARD_FAIL, f"[{ch}] 영상 경로가 비어 있습니다."))
            else:
                vpath = Path(m.video.path)
                if not vpath.exists():
                    out.append(GateFinding("CONTRACT_VIDEO_NOT_FOUND", Severity.HARD_FAIL, f"영상 파일 없음: {vpath}"))
                else:
                    if ch != default_ch and f".{ch}." not in vpath.name and f"/{ch}/" not in str(vpath).replace("\\", "/"):
                        out.append(
                            GateFinding(
                                "CONTRACT_FOREIGN_VIDEO_PATH",
                                Severity.HARD_FAIL,
                                f"비기본 채널({ch}) 영상 파일명/경로 격리 위반: {vpath.name}",
                            )
                        )
                    if m.video.sha256:
                        actual = file_sha256(vpath)
                        if actual != m.video.sha256:
                            out.append(
                                GateFinding(
                                    "CONTRACT_VIDEO_SHA_MISMATCH",
                                    Severity.HARD_FAIL,
                                    f"영상 SHA-256 불일치: expected={m.video.sha256[:12]} actual={actual[:12]}",
                                )
                            )

        if ctx.target == Target.IG_REEL:
            ig = m.social.instagram if m.social else None
            if not ig or not (ig.reelsCaption or ig.caption).strip():
                out.append(GateFinding("CONTRACT_IG_REEL_CAPTION_EMPTY", Severity.HARD_FAIL, "IG Reel 캡션이 비어 있습니다."))
            elif ig.reelsCover:
                if not Path(ig.reelsCover).exists():
                    out.append(GateFinding("CONTRACT_MEDIA_NOT_FOUND", Severity.HARD_FAIL, f"IG Reel 커버 없음: {ig.reelsCover}"))
                elif not _check_foreign_social_path(ch, ig.reelsCover, default_ch):
                    out.append(GateFinding("CONTRACT_FOREIGN_SOCIAL_PATH", Severity.HARD_FAIL, f"비기본 채널({ch}) Reel 커버 경로 격리 위반: {ig.reelsCover}"))

        if ctx.target == Target.IG_CAROUSEL:
            files = m.social.instagram.carouselFiles if (m.social and m.social.instagram) else []
            if not files:
                out.append(GateFinding("CONTRACT_CAROUSEL_EMPTY", Severity.HARD_FAIL, "IG 캐러셀 이미지가 없습니다."))
            for f in files:
                if not Path(f).exists():
                    out.append(GateFinding("CONTRACT_MEDIA_NOT_FOUND", Severity.HARD_FAIL, f"캐러셀 이미지 없음: {f}"))
                elif not _check_foreign_social_path(ch, f, default_ch):
                    out.append(GateFinding("CONTRACT_FOREIGN_SOCIAL_PATH", Severity.HARD_FAIL, f"비기본 채널({ch}) 캐러셀 경로 격리 위반: {f}"))

        if ctx.target == Target.FB_REEL:
            fb = m.social.facebook if m.social else None
            if not fb or not fb.reelsDescription.strip():
                out.append(GateFinding("CONTRACT_FB_REEL_DESC_EMPTY", Severity.HARD_FAIL, "FB Reel 설명이 비어 있습니다."))

        if ctx.target == Target.FB_ALBUM:
            fb = m.social.facebook if m.social else None
            if not fb or not fb.post.strip():
                out.append(GateFinding("CONTRACT_FB_POST_EMPTY", Severity.HARD_FAIL, "Facebook 게시 본문이 비어 있습니다."))
            for f in (fb.albumFiles if fb else []):
                if not Path(f).exists():
                    out.append(GateFinding("CONTRACT_MEDIA_NOT_FOUND", Severity.HARD_FAIL, f"FB 앨범 이미지 없음: {f}"))
                elif not _check_foreign_social_path(ch, f, default_ch):
                    out.append(GateFinding("CONTRACT_FOREIGN_SOCIAL_PATH", Severity.HARD_FAIL, f"비기본 채널({ch}) FB 앨범 경로 격리 위반: {f}"))

        if ctx.target == Target.THREADS:
            th = m.social.threads if m.social else None
            if not th or not th.posts:
                out.append(GateFinding("CONTRACT_THREADS_EMPTY", Severity.HARD_FAIL, "Threads 게시 타래가 비어 있습니다."))
            elif th.firstPostImage:
                if not Path(th.firstPostImage).exists():
                    out.append(GateFinding("CONTRACT_MEDIA_NOT_FOUND", Severity.HARD_FAIL, f"Threads 첫 이미지 없음: {th.firstPostImage}"))
                elif not _check_foreign_social_path(ch, th.firstPostImage, default_ch):
                    out.append(GateFinding("CONTRACT_FOREIGN_SOCIAL_PATH", Severity.HARD_FAIL, f"비기본 채널({ch}) Threads 이미지 경로 격리 위반: {th.firstPostImage}"))

        return out


class LanguageScriptGate:
    """다국어 채널 언어·스크립트 오염을 원천 봉쇄하는 검증기."""

    def evaluate(self, ctx: GateContext) -> list[GateFinding]:
        out: list[GateFinding] = []
        ch = ctx.manifest.channelKey
        lang = ctx.profile.language
        default_ch = ctx.channels_cfg.defaultChannel

        if ctx.manifest.language and ctx.manifest.language != lang:
            out.append(
                GateFinding(
                    "PREFLIGHT_LANG_METADATA_MISMATCH",
                    Severity.HARD_FAIL,
                    f"매니페스트 언어({ctx.manifest.language}) != 채널 기대 언어({lang})",
                )
            )

        texts = _collect_target_texts(ctx.manifest, ctx.target)
        joined = "\n".join(texts)
        if not joined.strip():
            return out

        if lang != "ko":
            hangul_cnt = len(HANGUL_RE.findall(joined))
            if hangul_cnt >= 1:
                out.append(
                    GateFinding(
                        "PREFLIGHT_LANG_HANGUL_LEAK",
                        Severity.HARD_FAIL,
                        f"비한국어 채널({ch}/{lang}) 텍스트에서 한글 오염 감지 ({hangul_cnt}자)",
                    )
                )

        if ch != default_ch:
            for raw_pat in ctx.channels_cfg.governance.compliance.foreignDisallowedPatterns:
                if re.search(raw_pat, joined):
                    out.append(
                        GateFinding(
                            "PREFLIGHT_LANG_FOREIGN_RESIDUE",
                            Severity.HARD_FAIL,
                            f"비기본 채널({ch}) 텍스트에서 금지 패턴 감지: {raw_pat}",
                        )
                    )

        if lang == "ja" and not KANA_RE.search(joined):
            out.append(GateFinding("PREFLIGHT_LANG_SCRIPT_MISMATCH", Severity.HARD_FAIL, "일본어(ja) 채널 텍스트에 가나가 없습니다."))
        if lang == "zh-Hant" and not CJK_RE.search(joined):
            out.append(GateFinding("PREFLIGHT_LANG_SCRIPT_MISMATCH", Severity.HARD_FAIL, "번체(zh-Hant) 채널 텍스트에 한자가 없습니다."))
        if lang in ("en", "de", "es", "fr", "pt", "it") and (KANA_RE.search(joined) or CJK_RE.search(joined)):
            out.append(GateFinding("PREFLIGHT_LANG_FOREIGN_SCRIPT", Severity.HARD_FAIL, f"라틴 언어권({lang}) 텍스트에 CJK/가나 문자 혼입 감지"))

        return out


class ChannelIdentityGate:
    """대상 플랫폼 계정 ID가 channels.json에 설정되어 있는지 사전 검증."""

    def evaluate(self, ctx: GateContext) -> list[GateFinding]:
        out: list[GateFinding] = []
        p = ctx.profile
        ch = ctx.manifest.channelKey
        if ctx.platform == Platform.YOUTUBE:
            if not p.youtube.enabled:
                out.append(GateFinding("IDENTITY_YT_DISABLED", Severity.HARD_FAIL, f"[{ch}] YouTube 비활성 채널"))
            elif not p.youtube.channelId.strip():
                out.append(GateFinding("IDENTITY_YT_ID_MISSING", Severity.HARD_FAIL, f"[{ch}] youtube.channelId 미설정"))
        else:
            if not p.meta.enabled:
                out.append(GateFinding("IDENTITY_META_DISABLED", Severity.HARD_FAIL, f"[{ch}] Meta 비활성 채널"))
            elif ctx.platform == Platform.INSTAGRAM and not p.meta.instagramAccountId.strip():
                out.append(GateFinding("IDENTITY_IG_ID_MISSING", Severity.HARD_FAIL, f"[{ch}] meta.instagramAccountId 미설정"))
            elif ctx.platform == Platform.FACEBOOK and not p.meta.facebookPageId.strip():
                out.append(GateFinding("IDENTITY_FB_ID_MISSING", Severity.HARD_FAIL, f"[{ch}] meta.facebookPageId 미설정"))
            elif ctx.platform == Platform.THREADS and not p.meta.threadsUserId.strip():
                out.append(GateFinding("IDENTITY_THREADS_ID_MISSING", Severity.HARD_FAIL, f"[{ch}] meta.threadsUserId 미설정"))
        return out


class PlatformPolicyGate:
    """YouTube·Instagram·Facebook·Threads 공식 정책 및 최종 결합 길이 검증."""

    def evaluate(self, ctx: GateContext) -> list[GateFinding]:
        out: list[GateFinding] = []
        m = ctx.manifest
        p = ctx.profile

        if ctx.target == Target.SHORT and m.youtube:
            yt = m.youtube
            if not yt.title.strip():
                out.append(GateFinding("POLICY_YT_TITLE_EMPTY", Severity.HARD_FAIL, "YouTube 제목이 비어 있습니다."))
            if len(yt.title) > 100:
                out.append(GateFinding("POLICY_YT_TITLE_100", Severity.HARD_FAIL, f"YouTube 제목 100자 초과 ({len(yt.title)}자)"))
            if len(yt.title) > p.titleMaxChars:
                out.append(GateFinding("POLICY_YT_TITLE_LEN", Severity.WARN, f"권장 제목 길이({p.titleMaxChars}자) 초과: {len(yt.title)}자"))
            for ch in p.titleAvoidChars:
                if ch in yt.title:
                    out.append(GateFinding("POLICY_YT_TITLE_CHAR", Severity.WARN, f"제목에 비권장 문자 '{ch}' 포함"))

            # 제휴·출처 결합 후 최종 설명 길이 검증 (고지문 절단 방지)
            extra_len = 0
            if m.affiliate.active and m.affiliate.url:
                extra_len += len(m.affiliate.label) + len(m.affiliate.url) + len(m.affiliate.disclosure) + 6
            if yt.credits.strip():
                extra_len += len(yt.credits.strip()) + 2
            final_desc_len = len(yt.description.strip()) + extra_len
            if final_desc_len > 5000:
                out.append(GateFinding("POLICY_YT_DESC_5000", Severity.HARD_FAIL, f"결합 설명란 5000자 초과 ({final_desc_len}자 — 제휴 고지문 절단 위험)"))

            total_tag_chars = sum(len(t) for t in yt.tags) + max(0, len(yt.tags) - 1)
            if total_tag_chars > 500:
                out.append(GateFinding("POLICY_YT_TAGS_500", Severity.HARD_FAIL, f"YouTube 태그 총 길이 500자 초과 ({total_tag_chars}자)"))
            if len(yt.tags) > p.maxTags:
                out.append(GateFinding("POLICY_YT_TAGS_COUNT", Severity.WARN, f"권장 태그 수({p.maxTags}개) 초과: {len(yt.tags)}개"))
            if m.video and m.video.durationSec > 60.0 and not m.video.hasLicensedBgmOnly:
                out.append(GateFinding("POLICY_YT_60S_COPYRIGHT", Severity.HARD_FAIL, "60초 초과 Shorts는 자체/정식 라이선스 BGM만 허용됩니다."))

        if ctx.target in (Target.IG_REEL, Target.IG_CAROUSEL) and m.social and m.social.instagram:
            ig = m.social.instagram
            cap = (ig.reelsCaption or ig.caption) if ctx.target == Target.IG_REEL else ig.caption
            if len(cap) > p.meta.captionMaxChars:
                out.append(GateFinding("POLICY_IG_CAPTION_LEN", Severity.HARD_FAIL, f"IG 캡션 {p.meta.captionMaxChars}자 초과 ({len(cap)}자)"))
            if ctx.target == Target.IG_CAROUSEL and not (2 <= len(ig.carouselFiles) <= 10):
                out.append(GateFinding("POLICY_IG_CAROUSEL_COUNT", Severity.HARD_FAIL, f"IG 캐러셀은 2~10장이어야 합니다 (현재 {len(ig.carouselFiles)}장)"))

        if ctx.target == Target.FB_ALBUM and m.social and m.social.facebook:
            if len(m.social.facebook.albumFiles) > 4:
                out.append(
                    GateFinding(
                        "POLICY_FB_ALBUM_TRUNCATED",
                        Severity.WARN,
                        f"Facebook album supports up to 4 attached photos; {len(m.social.facebook.albumFiles)} provided (extra images will be omitted).",
                    )
                )

        if ctx.target == Target.THREADS and m.social and m.social.threads:
            for idx, post in enumerate(m.social.threads.posts):
                if len(post) > 500:
                    out.append(GateFinding("POLICY_THREADS_500", Severity.HARD_FAIL, f"Threads #{idx+1} 포스트 500자 초과 ({len(post)}자)"))

        return out


class AffiliateComplianceGate:
    """제휴 링크 고지문 필수 준수 + 내부 TODO 메모 유출 차단."""

    def evaluate(self, ctx: GateContext) -> list[GateFinding]:
        out: list[GateFinding] = []
        aff = ctx.manifest.affiliate
        texts = _collect_target_texts(ctx.manifest, ctx.target)
        joined = "\n".join(texts)

        for raw_pat in ctx.channels_cfg.governance.compliance.blockedPatterns:
            if re.search(raw_pat, joined):
                out.append(
                    GateFinding(
                        "AFFILIATE_INTERNAL_TODO_LEAK",
                        Severity.HARD_FAIL,
                        f"시청자 공개 텍스트에 금지/임시 패턴 감지: {raw_pat}",
                    )
                )

        if aff.active and not aff.disclosure.strip():
            out.append(GateFinding("AFFILIATE_DISCLOSURE_MISSING", Severity.HARD_FAIL, f"제휴 활성({aff.provider}) 상태이나 법적 대가성 고지문이 비어 있습니다."))

        return out


class GovernanceGate:
    """실행(Dispatch) 시점 실시간 거버넌스: 토큰·서킷·일일상한·쿨다운·YouTube 쿼터 검증."""

    def evaluate(self, ctx: GateContext) -> list[GateFinding]:
        out: list[GateFinding] = []
        if ctx.velocity_governor:
            ok, code, msg = ctx.velocity_governor.check_can_publish(
                ctx.manifest.channelKey,
                ctx.platform,
                channel_timezone=ctx.profile.timezone,
            )
            if not ok:
                out.append(GateFinding(code, Severity.HARD_FAIL, msg))
        if ctx.quota_governor and ctx.platform == Platform.YOUTUBE and ctx.estimated_quota > 0:
            rem = ctx.quota_governor.remaining()
            if rem < ctx.estimated_quota:
                out.append(
                    GateFinding(
                        "GOVERNANCE_YT_QUOTA_LOW",
                        Severity.HARD_FAIL,
                        f"YouTube 일일 잔여 쿼터 부족 (필요 {ctx.estimated_quota} > 잔여 {rem})",
                    )
                )
        return out


class PreflightGateChain:
    """정적 게이트(plan용)와 전체 게이트(dispatch용)를 분리 지원하는 Specification 체인."""

    def __init__(self, rules: list[PreflightRule] | None = None, *, include_governance: bool = True) -> None:
        if rules is not None:
            self.rules = rules
        else:
            self.rules = [
                ContractIntegrityGate(),
                LanguageScriptGate(),
                ChannelIdentityGate(),
                PlatformPolicyGate(),
                AffiliateComplianceGate(),
            ]
            if include_governance:
                self.rules.append(GovernanceGate())
            for loaded in discover_plugins(GATE_GROUP):
                if loaded.instance is not None:
                    self.rules.append(loaded.instance)

    @classmethod
    def static_only(cls) -> PreflightGateChain:
        return cls(include_governance=False)

    def run(self, ctx: GateContext) -> GateReport:
        findings: list[GateFinding] = []
        for rule in self.rules:
            findings.extend(rule.evaluate(ctx))
        return GateReport(findings=findings)
