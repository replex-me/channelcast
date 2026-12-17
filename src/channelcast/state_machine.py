"""5-상태 발행 상태 머신 및 멱등키 계산 모듈 (순수 도메인, 외부 IO 0)."""
from __future__ import annotations

import hashlib
import json
from enum import StrEnum
from pathlib import Path

from .contracts import Platform, ReleaseManifest, Target


class JobStatus(StrEnum):
    PLANNED = "PLANNED"
    STAGED = "STAGED"
    SCHEDULED = "SCHEDULED"
    PUBLISHED = "PUBLISHED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class StepStatus(StrEnum):
    PENDING = "PENDING"
    DONE = "DONE"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


ALLOWED_TRANSITIONS: dict[JobStatus, frozenset[JobStatus]] = {
    JobStatus.PLANNED: frozenset({JobStatus.STAGED, JobStatus.SCHEDULED, JobStatus.FAILED, JobStatus.CANCELLED}),
    JobStatus.STAGED: frozenset({JobStatus.SCHEDULED, JobStatus.PUBLISHED, JobStatus.FAILED, JobStatus.CANCELLED}),
    JobStatus.SCHEDULED: frozenset(
        {JobStatus.STAGED, JobStatus.SCHEDULED, JobStatus.PUBLISHED, JobStatus.FAILED, JobStatus.CANCELLED}
    ),
    JobStatus.PUBLISHED: frozenset(),  # 터미널 상태: 중복 발행 원천 금지
    JobStatus.FAILED: frozenset({JobStatus.SCHEDULED, JobStatus.CANCELLED}),  # 수동 복구(재예약) 또는 취소 허용
    JobStatus.CANCELLED: frozenset(),  # 터미널 취소 상태
}


class InvalidStateTransitionError(ValueError):
    """허용되지 않은 상태 전이 차단."""


def validate_transition(current: JobStatus, target: JobStatus) -> None:
    if target not in ALLOWED_TRANSITIONS[current]:
        raise InvalidStateTransitionError(f"허용되지 않은 상태 전이: {current.value} -> {target.value}")


def compute_content_sha256(manifest: ReleaseManifest, platform: Platform, target: Target) -> str:
    """타겟별 실제 발행 페이로드와 미디어 해시를 정규화하여 결정적 멱등 해시를 계산한다."""
    payload: dict = {
        "episodeId": manifest.episodeId,
        "channelKey": manifest.channelKey,
        "platform": platform.value,
        "target": target.value,
    }
    if target == Target.SHORT and manifest.youtube:
        payload["youtube"] = {
            "title": manifest.youtube.title,
            "description": manifest.youtube.description,
            "videoSha": manifest.video.sha256 if manifest.video else "",
        }
    elif target in (Target.IG_REEL, Target.FB_REEL):
        payload["videoSha"] = manifest.video.sha256 if manifest.video else ""
        if target == Target.IG_REEL and manifest.social and manifest.social.instagram:
            payload["caption"] = manifest.social.instagram.reelsCaption or manifest.social.instagram.caption
        if target == Target.FB_REEL and manifest.social and manifest.social.facebook:
            payload["desc"] = manifest.social.facebook.reelsDescription
    elif target == Target.IG_CAROUSEL and manifest.social and manifest.social.instagram:
        payload["carousel"] = {
            "caption": manifest.social.instagram.caption,
            "files": [Path(f).name for f in manifest.social.instagram.carouselFiles],
            "releaseId": manifest.social.releaseId,
        }
    elif target == Target.FB_ALBUM and manifest.social and manifest.social.facebook:
        payload["album"] = {
            "post": manifest.social.facebook.post,
            "files": [Path(f).name for f in manifest.social.facebook.albumFiles],
            "releaseId": manifest.social.releaseId,
        }
    elif target == Target.THREADS and manifest.social and manifest.social.threads:
        payload["threads"] = {
            "posts": manifest.social.threads.posts,
            "topicTag": manifest.social.threads.topicTag,
            "releaseId": manifest.social.releaseId,
        }

    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()
