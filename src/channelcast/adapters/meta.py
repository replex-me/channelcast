"""Meta (Instagram · Facebook · Threads) 스텝 체크포인트 어댑터.

보강 사항:
- _BaseMetaAdapter로 DRY 통합 + ExecutionContext closer 등록
- 최종 발행 스텝(publish_reel, publish_carousel, finish_reel, publish_feed, Threads post:0)에만 is_primary=True
- 필수 토큰 키 누락 시 KeyError 대신 AuthRequiredError 발생 (서킷 즉시 차단 + CRITICAL 경보 연계)
- IG_CAROUSEL 재실행 시 20시간 초과 만료 child/parent 컨테이너 스텝 자동 리셋
- fb_reel 응답 success 검증 및 내부 episodeId 공개 노출 차단
"""
from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

from ..auth import AuthRequiredError, load_meta_token_file
from ..contracts import ChannelProfile, Platform, ReleaseManifest, Target, expand_path
from ..http_client import META_GRAPH_BASE, THREADS_GRAPH_BASE, MetaApiError, ResilientMetaClient
from ..ledger import PublishingLedger
from .base import ExecutionContext, StepOutcome


def _require_token(tokens: dict[str, Any], *keys: str, label: str) -> str:
    for k in keys:
        val = (tokens.get(k) or "").strip()
        if val:
            return val
    raise AuthRequiredError(f"Meta 토큰 키 누락 ({label}): {' / '.join(keys)}")


def _get_meta_tokens(ctx: ExecutionContext) -> dict[str, Any]:
    cached = ctx.extra.get("_meta_tokens")
    if isinstance(cached, dict):
        return cached
    tokens = load_meta_token_file(expand_path(ctx.profile.meta.tokenPath))
    ctx.extra["_meta_tokens"] = tokens
    return tokens


def _stage_once(ctx: ExecutionContext, local_path: Path, tag: str) -> str:
    staged_map: dict[str, str] = ctx.extra.setdefault("_staged_urls", {})
    key = f"{tag}:{local_path}"
    if key in staged_map:
        return staged_map[key]
    if ctx.media_host is None:
        raise RuntimeError("MediaHost가 구성되지 않았습니다.")
    prefix = f"{ctx.manifest.episodeId}-{ctx.manifest.channelKey}-{int(time.time())}"
    url = ctx.media_host.stage(local_path, prefix)
    staged_map[key] = url
    return url


class _BaseMetaAdapter:
    def __init__(self, http_client: ResilientMetaClient | None = None) -> None:
        self._http = http_client

    def _client(self, ctx: ExecutionContext) -> ResilientMetaClient:
        if self._http is not None:
            return self._http
        c = ctx.extra.get("_meta_http")
        if c is None:
            c = ResilientMetaClient()
            ctx.extra["_meta_http"] = c
            ctx.register_closer(c.close)
        return c

    def estimate_quota(
        self,
        manifest: ReleaseManifest,
        profile: ChannelProfile,
        target: Target,
        completed_steps: dict[str, dict[str, Any]] | None = None,
    ) -> int:
        return 0

    def prepare_for_retry(self, job_id: str, target: Target, ledger: PublishingLedger) -> None:
        return None


class InstagramAdapter(_BaseMetaAdapter):
    platform = Platform.INSTAGRAM
    supported_targets = (Target.IG_REEL, Target.IG_CAROUSEL)

    def plan_steps(self, manifest: ReleaseManifest, profile: ChannelProfile, target: Target) -> list[str]:
        if target == Target.IG_REEL:
            return ["create_reel_container", "publish_reel"]
        ig = manifest.social.instagram if manifest.social else None
        if not ig or not ig.carouselFiles:
            return []
        steps = [f"child:{i}" for i in range(len(ig.carouselFiles[:10]))]
        steps.extend(["create_parent", "publish_carousel"])
        return steps

    def prepare_for_retry(self, job_id: str, target: Target, ledger: PublishingLedger) -> None:
        # IG 컨테이너는 24시간 만료 → 20시간 초과된 임시 컨테이너 스텝은 재실행 전 리셋
        if target == Target.IG_CAROUSEL:
            ledger.reset_expired_steps(job_id, "child:", max_age_hours=20)
            ledger.reset_expired_steps(job_id, "create_parent", max_age_hours=20)
        elif target == Target.IG_REEL:
            ledger.reset_expired_steps(job_id, "create_reel_container", max_age_hours=20)

    def execute_step(
        self,
        step_key: str,
        completed_steps: dict[str, dict[str, Any]],
        ctx: ExecutionContext,
    ) -> StepOutcome:
        tokens = _get_meta_tokens(ctx)
        ig_token = _require_token(tokens, "instagramAccessToken", "pageAccessToken", label=f"instagram:{ctx.manifest.channelKey}")
        ig_id = ctx.profile.meta.instagramAccountId
        http = self._client(ctx)
        ig = ctx.manifest.social.instagram if ctx.manifest.social else None

        if step_key == "create_reel_container":
            assert ctx.manifest.video is not None and ig is not None
            video_url = _stage_once(ctx, Path(ctx.manifest.video.path), "ig_reel_video")
            data: dict[str, Any] = {
                "media_type": "REELS",
                "video_url": video_url,
                "caption": (ig.reelsCaption or ig.caption).strip(),
                "share_to_feed": "true",
                "access_token": ig_token,
            }
            if ig.reelsCover and Path(ig.reelsCover).exists():
                data["cover_url"] = _stage_once(ctx, Path(ig.reelsCover), "ig_reel_cover")
            resp = http.post(f"{META_GRAPH_BASE}/{ig_id}/media", data=data)
            cid = resp["id"]
            http.wait_container_ready(META_GRAPH_BASE, cid, ig_token, timeout_sec=240)
            return StepOutcome(external_id=cid, is_primary=False)

        if step_key == "publish_reel":
            cid = completed_steps["create_reel_container"]["external_id"]
            resp = http.post(
                f"{META_GRAPH_BASE}/{ig_id}/media_publish",
                data={"creation_id": cid, "access_token": ig_token},
            )
            mid = resp["id"]
            return StepOutcome(external_id=mid, url=f"https://www.instagram.com/reel/{mid}/", is_primary=True)

        if step_key.startswith("child:"):
            assert ig is not None
            idx = int(step_key.split(":", 1)[1])
            img_url = _stage_once(ctx, Path(ig.carouselFiles[idx]), f"ig_slide_{idx}")
            resp = http.post(
                f"{META_GRAPH_BASE}/{ig_id}/media",
                data={"image_url": img_url, "is_carousel_item": "true", "access_token": ig_token},
            )
            cid = resp["id"]
            http.wait_container_ready(META_GRAPH_BASE, cid, ig_token, timeout_sec=120)
            return StepOutcome(external_id=cid, payload={"slideIndex": idx}, is_primary=False)

        if step_key == "create_parent":
            assert ig is not None
            child_ids = [completed_steps[f"child:{i}"]["external_id"] for i in range(len(ig.carouselFiles[:10]))]
            resp = http.post(
                f"{META_GRAPH_BASE}/{ig_id}/media",
                data={
                    "media_type": "CAROUSEL",
                    "children": ",".join(child_ids),
                    "caption": ig.caption,
                    "access_token": ig_token,
                },
            )
            pid = resp["id"]
            http.wait_container_ready(META_GRAPH_BASE, pid, ig_token, timeout_sec=120)
            return StepOutcome(external_id=pid, payload={"slides": len(child_ids)}, is_primary=False)

        if step_key == "publish_carousel":
            pid = completed_steps["create_parent"]["external_id"]
            resp = http.post(
                f"{META_GRAPH_BASE}/{ig_id}/media_publish",
                data={"creation_id": pid, "access_token": ig_token},
            )
            mid = resp["id"]
            return StepOutcome(external_id=mid, url=f"https://www.instagram.com/p/{mid}/", is_primary=True)

        raise ValueError(f"알 수 없는 Instagram 스텝: {step_key}")


class FacebookAdapter(_BaseMetaAdapter):
    platform = Platform.FACEBOOK
    supported_targets = (Target.FB_REEL, Target.FB_ALBUM)

    def plan_steps(self, manifest: ReleaseManifest, profile: ChannelProfile, target: Target) -> list[str]:
        if target == Target.FB_REEL:
            return ["start_reel", "upload_reel", "finish_reel"]
        fb = manifest.social.facebook if manifest.social else None
        if not fb or not fb.post.strip():
            return []
        steps = [f"photo:{i}" for i in range(len(fb.albumFiles[:4]))]
        steps.append("publish_feed")
        return steps

    def execute_step(
        self,
        step_key: str,
        completed_steps: dict[str, dict[str, Any]],
        ctx: ExecutionContext,
    ) -> StepOutcome:
        tokens = _get_meta_tokens(ctx)
        page_token = _require_token(tokens, "pageAccessToken", label=f"facebook:{ctx.manifest.channelKey}")
        page_id = ctx.profile.meta.facebookPageId
        http = self._client(ctx)
        fb = ctx.manifest.social.facebook if ctx.manifest.social else None

        if step_key == "start_reel":
            resp = http.post(
                f"{META_GRAPH_BASE}/{page_id}/video_reels",
                data={"upload_phase": "start", "access_token": page_token},
            )
            return StepOutcome(external_id=resp["video_id"], payload={"upload_url": resp["upload_url"]}, is_primary=False)

        if step_key == "upload_reel":
            assert ctx.manifest.video is not None
            prev_payload = json.loads(completed_steps["start_reel"]["payload_json"])
            video_url = _stage_once(ctx, Path(ctx.manifest.video.path), "fb_reel_video")
            resp = http.post(
                prev_payload["upload_url"],
                headers={"Authorization": f"OAuth {page_token}", "file_url": video_url},
                timeout=90.0,
            )
            if isinstance(resp, dict) and resp.get("success") is False:
                raise MetaApiError(f"FB Reel 업로드 실패 응답: {resp}", raw_body=resp)
            return StepOutcome(external_id=completed_steps["start_reel"]["external_id"], is_primary=False)

        if step_key == "finish_reel":
            assert fb is not None and fb.reelsDescription.strip()
            vid = completed_steps["start_reel"]["external_id"]
            resp = http.post(
                f"{META_GRAPH_BASE}/{page_id}/video_reels",
                data={
                    "upload_phase": "finish",
                    "video_id": vid,
                    "video_state": "PUBLISHED",
                    "description": fb.reelsDescription.strip(),
                    "access_token": page_token,
                },
            )
            if isinstance(resp, dict) and resp.get("success") is False:
                raise MetaApiError(f"FB Reel finish 실패 응답: {resp}", raw_body=resp)
            return StepOutcome(external_id=vid, url=f"https://www.facebook.com/reel/{vid}", is_primary=True)

        if step_key.startswith("photo:"):
            assert fb is not None
            idx = int(step_key.split(":", 1)[1])
            img_url = _stage_once(ctx, Path(fb.albumFiles[idx]), f"fb_photo_{idx}")
            resp = http.post(
                f"{META_GRAPH_BASE}/{page_id}/photos",
                data={"url": img_url, "published": "false", "access_token": page_token},
            )
            return StepOutcome(external_id=resp["id"], payload={"photoIndex": idx}, is_primary=False)

        if step_key == "publish_feed":
            assert fb is not None
            payload: dict[str, Any] = {"message": fb.post, "access_token": page_token}
            for i in range(len(fb.albumFiles[:4])):
                pid = completed_steps[f"photo:{i}"]["external_id"]
                payload[f"attached_media[{i}]"] = json.dumps({"media_fbid": pid})
            resp = http.post(f"{META_GRAPH_BASE}/{page_id}/feed", data=payload)
            post_id = resp.get("id", "")
            return StepOutcome(external_id=post_id, url=f"https://www.facebook.com/{post_id}", is_primary=True)

        raise ValueError(f"알 수 없는 Facebook 스텝: {step_key}")


class ThreadsAdapter(_BaseMetaAdapter):
    platform = Platform.THREADS
    supported_targets = (Target.THREADS,)

    def plan_steps(self, manifest: ReleaseManifest, profile: ChannelProfile, target: Target) -> list[str]:
        th = manifest.social.threads if manifest.social else None
        if not th or not th.posts:
            return []
        steps: list[str] = []
        for i in range(len(th.posts)):
            steps.append(f"create_post:{i}")
            steps.append(f"publish_post:{i}")
        return steps

    def prepare_for_retry(self, job_id: str, target: Target, ledger: PublishingLedger) -> None:
        ledger.reset_expired_steps(job_id, "create_post:", max_age_hours=20)

    def execute_step(
        self,
        step_key: str,
        completed_steps: dict[str, dict[str, Any]],
        ctx: ExecutionContext,
    ) -> StepOutcome:
        th = ctx.manifest.social.threads if ctx.manifest.social else None
        assert th is not None
        tokens = _get_meta_tokens(ctx)
        th_token = _require_token(tokens, "threadsAccessToken", label=f"threads:{ctx.manifest.channelKey}")
        user_id = ctx.profile.meta.threadsUserId
        http = self._client(ctx)

        if step_key.startswith("create_post:"):
            idx = int(step_key.split(":", 1)[1])
            payload: dict[str, Any] = {"text": th.posts[idx], "access_token": th_token}
            use_image = idx == 0 and bool(th.firstPostImage) and Path(th.firstPostImage).exists()
            if use_image:
                payload["media_type"] = "IMAGE"
                payload["image_url"] = _stage_once(ctx, Path(th.firstPostImage), "threads_hook")
            else:
                payload["media_type"] = "TEXT"

            if idx == 0 and th.topicTag:
                payload["topic_tag"] = th.topicTag
            if idx > 0:
                prev_post_id = completed_steps[f"publish_post:{idx - 1}"]["external_id"]
                payload["reply_to_id"] = prev_post_id

            create_resp = http.post(f"{THREADS_GRAPH_BASE}/{user_id}/threads", data=payload)
            creation_id = create_resp["id"]
            if use_image:
                http.wait_container_ready(THREADS_GRAPH_BASE, creation_id, th_token, timeout_sec=120)
            return StepOutcome(
                external_id=creation_id,
                payload={"postIndex": idx, "replyTo": payload.get("reply_to_id")},
            )

        if step_key.startswith("publish_post:"):
            idx = int(step_key.split(":", 1)[1])
            creation_id = completed_steps[f"create_post:{idx}"]["external_id"]
            pub_resp = http.post(
                f"{THREADS_GRAPH_BASE}/{user_id}/threads_publish",
                data={"creation_id": creation_id, "access_token": th_token},
            )
            post_id = pub_resp["id"]
            handle = ctx.profile.meta.handle.lstrip("@")
            url = f"https://www.threads.com/@{handle}/post/{post_id}" if idx == 0 and handle else None
            return StepOutcome(
                external_id=post_id,
                url=url,
                payload={"postIndex": idx, "creationId": creation_id},
                is_primary=(idx == 0),
            )

        raise ValueError(f"Unknown Threads step: {step_key}")
