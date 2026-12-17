"""YouTube Shorts 어댑터 — 스텝 체크포인트 · 쿼터 예약/이연 · 브랜딩 동기화.

보강 사항:
- post_comment를 caption:* 보다 앞선 스텝으로 배치 (자막 이연 시 댓글 블로킹 해소)
- defer_captions=True여도 upload_video가 이전 실행에서 이미 끝난(익일 이연 재개) 경우 자막 실행 허용 (무한 이연 방지)
- 과거 remote_publish_at 전송 시 400 invalidPublishAt 방지 가드
- resumable next_chunk(num_retries=3) 및 is_primary=True 명시
"""
from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload

from ..auth import load_youtube_credentials
from ..contracts import ChannelProfile, Platform, ReleaseManifest, Target, expand_path
from ..governance import YT_QUOTA_COSTS
from ..ledger import PublishingLedger
from ..state_machine import StepStatus
from .base import ExecutionContext, StepOutcome


def build_final_youtube_description(manifest: ReleaseManifest) -> str:
    """설명 본문 + 제휴 링크/법적 고지문(활성 시) + 화면 출처(존재 시)를 결합한다."""
    yt = manifest.youtube
    assert yt is not None
    parts = [yt.description.strip()]
    if manifest.affiliate.active and manifest.affiliate.url:
        aff_block = f"{manifest.affiliate.label}: {manifest.affiliate.url}"
        if manifest.affiliate.disclosure:
            aff_block += f"\n{manifest.affiliate.disclosure}"
        if manifest.affiliate.url not in yt.description:
            parts.append(aff_block)
    if yt.credits.strip() and yt.credits.strip() not in yt.description:
        parts.append(yt.credits.strip())
    return "\n\n".join(p for p in parts if p)[:5000]


def build_final_pinned_comment(manifest: ReleaseManifest) -> str:
    yt = manifest.youtube
    if not yt or not yt.pinnedComment.strip():
        return ""
    text = yt.pinnedComment.strip()
    if manifest.affiliate.active and manifest.affiliate.url and manifest.affiliate.url not in text:
        text += f"\n\n{manifest.affiliate.label}: {manifest.affiliate.url}"
        if manifest.affiliate.disclosure:
            text += f"\n{manifest.affiliate.disclosure}"
    return text


class YouTubeShortsAdapter:
    platform = Platform.YOUTUBE
    supported_targets = (Target.SHORT,)

    def __init__(self, youtube_client_factory: Callable[[ChannelProfile, bool], Any] | None = None) -> None:
        self._client_factory = youtube_client_factory

    def _get_client(self, ctx: ExecutionContext) -> Any:
        cached = ctx.extra.get("_yt_client")
        if cached is not None:
            return cached
        if self._client_factory:
            client = self._client_factory(ctx.profile, ctx.non_interactive)
        else:
            creds = load_youtube_credentials(
                expand_path(ctx.profile.youtube.clientSecretPath),
                expand_path(ctx.profile.youtube.tokenPath),
                non_interactive=ctx.non_interactive,
                channel_label=f"youtube:{ctx.manifest.channelKey}",
            )
            client = build("youtube", "v3", credentials=creds)
        ctx.extra["_yt_client"] = client
        return client

    def verify_identity(self, ctx: ExecutionContext) -> dict[str, str]:
        yt = self._get_client(ctx)
        resp = yt.channels().list(part="id,snippet", mine=True).execute()
        items = resp.get("items") or []
        if not items:
            raise RuntimeError("인증된 계정에 YouTube 채널이 없습니다.")
        actual_id = items[0]["id"]
        expected_id = ctx.profile.youtube.channelId
        if expected_id and actual_id != expected_id:
            raise RuntimeError(
                f"YouTube 채널 ID 불일치! 기대={expected_id}, 실제={actual_id} ({items[0]['snippet'].get('title')})"
            )
        return {
            "id": actual_id,
            "title": items[0]["snippet"].get("title", ""),
            "customUrl": items[0]["snippet"].get("customUrl", ""),
        }

    def estimate_quota(
        self,
        manifest: ReleaseManifest,
        profile: ChannelProfile,
        target: Target,
        completed_steps: dict[str, dict[str, Any]] | None = None,
    ) -> int:
        yt = manifest.youtube
        if not yt:
            return 0
        done = completed_steps or {}
        cost = 0
        if done.get("upload_video", {}).get("status") != StepStatus.DONE.value:
            cost += YT_QUOTA_COSTS["channels.list"] + YT_QUOTA_COSTS["videos.insert"]
        if yt.localizations and done.get("apply_localizations", {}).get("status") != StepStatus.DONE.value:
            cost += YT_QUOTA_COSTS["videos.update"]
        if yt.pinnedComment.strip() and done.get("post_comment", {}).get("status") != StepStatus.DONE.value:
            cost += YT_QUOTA_COSTS["commentThreads.insert"]
        # When upload_video is already DONE (next-day caption resume), account for remaining caption costs
        if done.get("upload_video", {}).get("status") == StepStatus.DONE.value and profile.youtube.uploadCaptions and yt.subtitleTracks:
            allowed = set(profile.youtube.captionLanguages)
            for lang in sorted(yt.subtitleTracks.keys()):
                if lang == profile.language or (allowed and lang not in allowed):
                    continue
                if done.get(f"caption:{lang}", {}).get("status") != StepStatus.DONE.value:
                    cost += YT_QUOTA_COSTS["captions.insert"]
        return cost

    def plan_steps(self, manifest: ReleaseManifest, profile: ChannelProfile, target: Target) -> list[str]:
        yt = manifest.youtube
        if not yt:
            return []
        steps = ["upload_video"]
        if yt.localizations:
            steps.append("apply_localizations")
        # post_comment를 caption:* 보다 먼저 배치하여 자막 이연 시 댓글이 블로킹되지 않게 함
        if yt.pinnedComment.strip():
            steps.append("post_comment")
        if profile.youtube.uploadCaptions and yt.subtitleTracks:
            allowed = set(profile.youtube.captionLanguages)
            for lang in sorted(yt.subtitleTracks.keys()):
                if lang == profile.language:
                    continue
                if allowed and lang not in allowed:
                    continue
                steps.append(f"caption:{lang}")
        return steps

    def prepare_for_retry(self, job_id: str, target: Target, ledger: PublishingLedger) -> None:
        return None

    def execute_step(
        self,
        step_key: str,
        completed_steps: dict[str, dict[str, Any]],
        ctx: ExecutionContext,
    ) -> StepOutcome:
        yt_payload = ctx.manifest.youtube
        assert yt_payload is not None

        if step_key == "upload_video":
            outcome = self._step_upload_video(ctx)
            if not outcome.deferred:
                ctx.extra["_uploaded_in_this_run"] = True
            return outcome

        video_id = (completed_steps.get("upload_video") or {}).get("external_id") or ctx.job.get("primary_external_id")
        if not video_id:
            raise RuntimeError(f"스텝 '{step_key}' 실행 전 upload_video의 video_id가 없습니다.")

        if step_key == "apply_localizations":
            return self._step_localizations(video_id, ctx)
        if step_key == "post_comment":
            return self._step_comment(video_id, ctx)
        if step_key.startswith("caption:"):
            lang = step_key.split(":", 1)[1]
            return self._step_caption(video_id, lang, ctx)
        raise ValueError(f"알 수 없는 YouTube 스텝: {step_key}")

    def _step_upload_video(self, ctx: ExecutionContext) -> StepOutcome:
        yt_payload = ctx.manifest.youtube
        assert yt_payload is not None and ctx.manifest.video is not None
        cost = YT_QUOTA_COSTS["videos.insert"]
        entry_id = ctx.quota_governor.reserve(
            "videos.insert", job_id=ctx.job["job_id"], step_key="upload_video", units=cost
        )
        if entry_id is None:
            return StepOutcome(deferred=True, deferred_until=ctx.quota_governor.next_pt_reset_utc_iso())

        api_sent = False
        try:
            self.verify_identity(ctx)
            yt = self._get_client(ctx)
            description = build_final_youtube_description(ctx.manifest)
            status_body: dict[str, Any] = {
                "privacyStatus": yt_payload.privacyStatus,
                "selfDeclaredMadeForKids": yt_payload.madeForKids,
                "embeddable": yt_payload.embeddable,
                "publicStatsViewable": yt_payload.publicStatsViewable,
                "license": yt_payload.license,
            }
            remote_pub = ctx.job.get("remote_publish_at")
            if remote_pub:
                pub_dt = datetime.fromisoformat(remote_pub)
                if pub_dt.tzinfo is None:
                    pub_dt = pub_dt.replace(tzinfo=UTC)
                # 과거 publishAt 전송 시 YouTube 400 invalidPublishAt 방지
                if pub_dt > datetime.now(UTC):
                    status_body["privacyStatus"] = "private"
                    status_body["publishAt"] = remote_pub

            body = {
                "snippet": {
                    "title": yt_payload.title,
                    "description": description,
                    "tags": yt_payload.tags,
                    "categoryId": yt_payload.categoryId,
                    "defaultLanguage": yt_payload.defaultLanguage,
                    "defaultAudioLanguage": yt_payload.defaultAudioLanguage,
                },
                "status": status_body,
            }
            media = MediaFileUpload(ctx.manifest.video.path, mimetype="video/mp4", chunksize=8 * 1024 * 1024, resumable=True)
            req = yt.videos().insert(part="snippet,status", body=body, media_body=media)
            api_sent = True
            resp = None
            while resp is None:
                _, resp = req.next_chunk(num_retries=3)
            video_id = resp["id"]
            ctx.quota_governor.commit(entry_id)
            return StepOutcome(
                external_id=video_id,
                url=f"https://www.youtube.com/shorts/{video_id}",
                quota_cost=cost,
                is_primary=True,
            )
        except Exception:
            # 서버 호출 전 로컬 오류일 때만 환불 (API 도달 후 오류는 GCP 쿼터가 차감되므로 보수적으로 COMMIT)
            if api_sent:
                ctx.quota_governor.commit(entry_id)
            else:
                ctx.quota_governor.refund(entry_id)
            raise

    def _step_localizations(self, video_id: str, ctx: ExecutionContext) -> StepOutcome:
        yt_payload = ctx.manifest.youtube
        assert yt_payload is not None
        cost = YT_QUOTA_COSTS["videos.update"]
        entry_id = ctx.quota_governor.reserve(
            "videos.update", job_id=ctx.job["job_id"], step_key="apply_localizations", units=cost
        )
        if entry_id is None:
            return StepOutcome(deferred=True, deferred_until=ctx.quota_governor.next_pt_reset_utc_iso())

        api_sent = False
        try:
            yt = self._get_client(ctx)
            req = yt.videos().update(
                part="localizations",
                body={"id": video_id, "localizations": yt_payload.localizations},
            )
            api_sent = True
            req.execute()
            ctx.quota_governor.commit(entry_id)
            return StepOutcome(external_id=video_id, payload={"langs": len(yt_payload.localizations)}, quota_cost=cost)
        except Exception:
            if api_sent:
                ctx.quota_governor.commit(entry_id)
            else:
                ctx.quota_governor.refund(entry_id)
            raise

    def _step_caption(self, video_id: str, lang: str, ctx: ExecutionContext) -> StepOutcome:
        yt_payload = ctx.manifest.youtube
        assert yt_payload is not None
        # 무한 이연 루프 방지: defer_captions=True는 upload_video가 '이번 실행'에서 방금 수행된 경우에만 익일 이연
        if ctx.defer_captions and ctx.extra.get("_uploaded_in_this_run"):
            return StepOutcome(deferred=True, deferred_until=ctx.quota_governor.next_pt_reset_utc_iso())

        srt_raw = yt_payload.subtitleTracks.get(lang, "")
        srt_path = Path(srt_raw)
        if not srt_raw or not srt_path.exists():
            return StepOutcome(payload={"skipped": f"srt_missing:{lang}"})

        cost = YT_QUOTA_COSTS["captions.insert"]
        entry_id = ctx.quota_governor.reserve(
            "captions.insert", job_id=ctx.job["job_id"], step_key=f"caption:{lang}", units=cost
        )
        if entry_id is None:
            return StepOutcome(deferred=True, deferred_until=ctx.quota_governor.next_pt_reset_utc_iso())

        api_sent = False
        try:
            yt = self._get_client(ctx)
            media = MediaFileUpload(str(srt_path), mimetype="application/octet-stream", resumable=False)
            req = yt.captions().insert(
                part="snippet",
                body={"snippet": {"videoId": video_id, "language": lang, "name": lang.upper(), "isDraft": False}},
                media_body=media,
            )
            api_sent = True
            resp = req.execute()
            ctx.quota_governor.commit(entry_id)
            return StepOutcome(external_id=resp.get("id"), payload={"lang": lang}, quota_cost=cost)
        except Exception:
            if api_sent:
                ctx.quota_governor.commit(entry_id)
            else:
                ctx.quota_governor.refund(entry_id)
            raise

    def _step_comment(self, video_id: str, ctx: ExecutionContext) -> StepOutcome:
        text = build_final_pinned_comment(ctx.manifest)
        if not text:
            return StepOutcome(payload={"skipped": "empty_comment"})
        cost = YT_QUOTA_COSTS["commentThreads.insert"]
        entry_id = ctx.quota_governor.reserve(
            "commentThreads.insert", job_id=ctx.job["job_id"], step_key="post_comment", units=cost
        )
        if entry_id is None:
            return StepOutcome(deferred=True, deferred_until=ctx.quota_governor.next_pt_reset_utc_iso())

        api_sent = False
        try:
            yt = self._get_client(ctx)
            req = yt.commentThreads().insert(
                part="snippet",
                body={"snippet": {"videoId": video_id, "topLevelComment": {"snippet": {"textOriginal": text}}}},
            )
            api_sent = True
            resp = req.execute()
            ctx.quota_governor.commit(entry_id)
            return StepOutcome(external_id=resp.get("id"), quota_cost=cost)
        except Exception:
            if api_sent:
                ctx.quota_governor.commit(entry_id)
            else:
                ctx.quota_governor.refund(entry_id)
            raise


def sync_youtube_channel_branding(
    channels_cfg: Any,
    *,
    channel_keys: list[str] | None = None,
    non_interactive: bool = True,
) -> list[dict[str, str]]:
    """channels.json의 youtube.branding 설정을 기반으로 YouTube 채널 설명·키워드·국가를 동기화한다."""
    keys = channel_keys or [
        k for k, p in channels_cfg.channels.items() if p.youtube.enabled and p.youtube.branding is not None
    ]
    results: list[dict[str, str]] = []
    for key in keys:
        prof = channels_cfg.get_channel(key)
        spec = prof.youtube.branding
        if spec is None:
            raise ValueError(f"[{key}] channels.json에 youtube.branding 설정이 없습니다.")
        creds = load_youtube_credentials(
            expand_path(prof.youtube.clientSecretPath),
            expand_path(prof.youtube.tokenPath),
            non_interactive=non_interactive,
            channel_label=f"youtube:{key}",
        )
        yt = build("youtube", "v3", credentials=creds)
        items = yt.channels().list(part="id,snippet,brandingSettings", mine=True).execute().get("items") or []
        if not items:
            raise RuntimeError(f"[{key}] 인증된 계정에 YouTube 채널이 없습니다.")
        mine = items[0]
        actual_id = mine["id"]
        if prof.youtube.channelId and actual_id != prof.youtube.channelId:
            raise RuntimeError(f"[{key}] 채널 ID 불일치: 기대={prof.youtube.channelId}, 실제={actual_id}")
        bs = mine.get("brandingSettings", {})
        bs_ch = bs.setdefault("channel", {})
        if spec.description:
            bs_ch["description"] = spec.description
        if spec.keywords:
            bs_ch["keywords"] = spec.keywords
        country = spec.country or prof.country
        if country:
            bs_ch["country"] = country
        yt.channels().update(part="brandingSettings", body={"id": actual_id, "brandingSettings": bs}).execute()
        results.append(
            {
                "channelKey": key,
                "id": actual_id,
                "title": mine["snippet"].get("title", ""),
                "handle": mine["snippet"].get("customUrl", ""),
                "country": country,
            }
        )
    return results
