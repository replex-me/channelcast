"""ChannelCast 유스케이스 오케스트레이터 (Plan · Dispatch · TokenWatchdog · Status).

보강 사항:
- plan_episode: 정적 게이트만 실행(미래 예약 차단 방지), Day 1 앵커 기준 Day 3/5 시차 보장, topic_dir 영속화
- dispatch_due_jobs: 1건씩 원자적 선점(claim_next_due_job) + 스텝별 Lease 연장 + 펜싱 검증
- execute_job: is_primary 기반 최종 발행 ID 기록, 실패 스텝 FAILED 기록, 실행 시점에만 attempt_count 증가, ctx.close() 캡슐화
"""
from __future__ import annotations

import json
import os
import socket
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from googleapiclient.errors import HttpError

from . import __version__
from .adapters import AdapterRegistry, ExecutionContext, create_default_registry
from .auth import AuthRequiredError, TokenHealthResult, TokenLifecycleManager
from .contracts import (
    TARGET_TO_PLATFORM,
    AffiliateConfig,
    ChannelsConfig,
    Platform,
    ReleaseManifest,
    Target,
    load_affiliate_config,
    load_channels_config,
    load_release_manifest,
    resolve_project_root,
)
from .gates import GateContext, GateReport, PreflightGateChain
from .governance import QuotaGovernor, VelocityAndCircuitGovernor
from .http_client import MetaApiError, sanitize_secret_text
from .ledger import LeaseLostError, PublishingLedger, to_utc_iso, utc_now_iso
from .media_host import MediaHost, S3CompatibleMediaHost
from .notify import Notifier, WebhookNotifier
from .scheduler import compute_channel_target_slot, compute_next_slot
from .state_machine import JobStatus, StepStatus, compute_content_sha256


@dataclass
class PlanItemResult:
    channel_key: str
    platform: Platform
    target: Target
    action: str  # CREATED | EXISTING | SKIPPED | PREFLIGHT_FAILED
    job_id: str = ""
    scheduled_at: str = ""
    report: GateReport | None = None
    reason: str = ""


@dataclass
class DispatchItemResult:
    job_id: str
    channel_key: str
    platform: Platform
    target: Target
    outcome: str  # PUBLISHED | DRY_RUN_OK | DEFERRED | RETRY_SCHEDULED | FAILED | SKIPPED
    external_id: str = ""
    url: str = ""
    completed_steps: int = 0
    total_steps: int = 0
    error: str = ""


class ChannelCastOrchestrator:
    """Hexagonal Application Layer — 모든 배포·점검 유스케이스 단일 진입점."""

    def __init__(
        self,
        *,
        channels_cfg: ChannelsConfig | None = None,
        affiliate_cfg: AffiliateConfig | None = None,
        ledger: PublishingLedger | None = None,
        registry: AdapterRegistry | None = None,
        static_gate_chain: PreflightGateChain | None = None,
        dispatch_gate_chain: PreflightGateChain | None = None,
        media_host: MediaHost | None = None,
        notifier: Notifier | None = None,
        project_root: Path | None = None,
        config_path: Path | None = None,
        affiliate_config_path: Path | None = None,
    ) -> None:
        if project_root is not None:
            self.project_root = resolve_project_root(project_root)
        elif config_path is not None and not os.getenv("CHANNELCAST_HOME"):
            resolved_cfg = config_path.expanduser().resolve()
            self.project_root = (
                resolved_cfg.parent.parent if resolved_cfg.parent.name == "config" else resolved_cfg.parent
            )
        else:
            self.project_root = resolve_project_root()
        self.config_path = config_path
        self.channels_cfg = channels_cfg or load_channels_config(config_path)
        if affiliate_cfg is not None:
            self.affiliate_cfg = affiliate_cfg
        elif affiliate_config_path is not None:
            self.affiliate_cfg = load_affiliate_config(affiliate_config_path)
        else:
            self.affiliate_cfg = load_affiliate_config(self.project_root / "config" / "affiliate.json")
        self.ledger = ledger or PublishingLedger()
        self.registry = registry or create_default_registry()
        self.static_gate_chain = static_gate_chain or PreflightGateChain.static_only()
        self.dispatch_gate_chain = dispatch_gate_chain or PreflightGateChain(include_governance=True)
        self.media_host = media_host or S3CompatibleMediaHost(self.channels_cfg.mediaHosting)
        self.notifier = notifier or WebhookNotifier()
        self.quota_governor = QuotaGovernor(self.ledger, self.channels_cfg.governance)
        self.velocity_governor = VelocityAndCircuitGovernor(self.ledger, self.channels_cfg.governance)

    # ------------------------------------------------------------------
    # 1) Plan Release (정적 계약 검증 + Day 1 앵커 시차 + 멱등 등록)
    # ------------------------------------------------------------------

    def plan_episode(
        self,
        episode_dir: Path,
        *,
        channel_keys: list[str] | None = None,
        targets: list[Target] | None = None,
        topic_dir: Path | None = None,
        now: datetime | None = None,
        schedule_remote_yt: bool = True,
    ) -> list[PlanItemResult]:
        ep_dir = episode_dir.resolve()
        keys = channel_keys or list(self.channels_cfg.channels.keys())
        req_targets = targets or [
            Target.SHORT,
            Target.IG_REEL,
            Target.IG_CAROUSEL,
            Target.FB_REEL,
            Target.FB_ALBUM,
            Target.THREADS,
        ]
        results: list[PlanItemResult] = []

        for ch in keys:
            profile = self.channels_cfg.get_channel(ch)
            try:
                manifest = load_release_manifest(
                    ep_dir,
                    ch,
                    channels_cfg=self.channels_cfg,
                    affiliate_cfg=self.affiliate_cfg,
                    project_root=self.project_root,
                    topic_dir=topic_dir,
                )
            except Exception as exc:
                results.append(
                    PlanItemResult(
                        channel_key=ch,
                        platform=Platform.YOUTUBE,
                        target=Target.SHORT,
                        action="PREFLIGHT_FAILED",
                        reason=f"매니페스트/봉인 검증 실패: {exc}",
                    )
                )
                continue

            if manifest is None:
                results.append(
                    PlanItemResult(
                        channel_key=ch,
                        platform=Platform.YOUTUBE,
                        target=Target.SHORT,
                        action="SKIPPED",
                        reason="출고 매니페스트 없음 (추측 생성 차단)",
                    )
                )
                continue

            # Day 1 앵커 슬롯을 채널별로 먼저 확정하여 Day 3/5 타겟이 Day 1보다 앞서지 않도록 보장
            anchor_local = compute_next_slot(
                profile,
                now=now,
                occupied_slots_utc=self.ledger.list_scheduled_slots_utc(ch, Platform.YOUTUBE),
                respect_preferred_days=True,
            )

            for target in req_targets:
                platform = TARGET_TO_PLATFORM[target]
                if platform == Platform.YOUTUBE and not profile.youtube.enabled:
                    continue
                if platform != Platform.YOUTUBE and not profile.meta.enabled:
                    continue
                if not self._has_target_payload(manifest, target):
                    results.append(
                        PlanItemResult(
                            channel_key=ch,
                            platform=platform,
                            target=target,
                            action="SKIPPED",
                            reason=f"매니페스트에 {target.value} 페이로드 없음",
                        )
                    )
                    continue

                # plan 단계는 정적/계약 게이트만 수행 (실시간 쿨다운·당일 쿼터로 미래 예약이 막히지 않게)
                report = self.static_gate_chain.run(
                    GateContext(
                        manifest=manifest,
                        profile=profile,
                        channels_cfg=self.channels_cfg,
                        platform=platform,
                        target=target,
                    )
                )
                if not report.passed:
                    reasons = "; ".join(f"{f.rule_code}: {f.message}" for f in report.hard_fails)
                    results.append(
                        PlanItemResult(
                            channel_key=ch,
                            platform=platform,
                            target=target,
                            action="PREFLIGHT_FAILED",
                            report=report,
                            reason=reasons,
                        )
                    )
                    continue

                content_sha = compute_content_sha256(manifest, platform, target)
                slot_local = compute_channel_target_slot(
                    ch,
                    profile,
                    platform,
                    target,
                    self.ledger,
                    now=now,
                    anchor_local_iso=anchor_local,
                )
                remote_pub = slot_local if (platform == Platform.YOUTUBE and schedule_remote_yt) else None
                exec_at_utc = to_utc_iso(now or utc_now_iso()) if remote_pub else to_utc_iso(slot_local)

                job, created = self.ledger.upsert_planned_job(
                    episode_id=manifest.episodeId,
                    channel_key=ch,
                    platform=platform,
                    target=target,
                    content_sha256=content_sha,
                    manifest_path=str(ep_dir),
                    topic_dir=manifest.topicDir,
                    scheduled_at=exec_at_utc,
                    remote_publish_at=remote_pub,
                )
                results.append(
                    PlanItemResult(
                        channel_key=ch,
                        platform=platform,
                        target=target,
                        action="CREATED" if created else "EXISTING",
                        job_id=job["job_id"],
                        scheduled_at=remote_pub or slot_local,
                        report=report,
                    )
                )

        return results

    @staticmethod
    def _has_target_payload(manifest: ReleaseManifest, target: Target) -> bool:
        if target == Target.SHORT:
            return manifest.youtube is not None and manifest.video is not None
        if target in (Target.IG_REEL, Target.FB_REEL):
            return manifest.video is not None
        if target == Target.IG_CAROUSEL:
            return bool(manifest.social and manifest.social.instagram and manifest.social.instagram.carouselFiles)
        if target == Target.FB_ALBUM:
            return bool(manifest.social and manifest.social.facebook and manifest.social.facebook.post.strip())
        if target == Target.THREADS:
            return bool(manifest.social and manifest.social.threads and manifest.social.threads.posts)
        return False

    # ------------------------------------------------------------------
    # 2) Dispatch Due Jobs (1건씩 선점 · Lease 펜싱 · 스텝 체크포인트)
    # ------------------------------------------------------------------

    def dispatch_due_jobs(
        self,
        *,
        worker_id: str | None = None,
        dry_run: bool = False,
        non_interactive: bool = True,
        defer_captions: bool = False,
        limit: int = 10,
        now_iso: str | None = None,
        topic_dir: Path | None = None,
        include_future: bool = False,
        job_id: str | None = None,
    ) -> list[DispatchItemResult]:
        wid = worker_id or f"{socket.gethostname()}"
        results: list[DispatchItemResult] = []

        if dry_run:
            if job_id:
                due_jobs = [self.ledger.find_job(job_id)]
            else:
                due_jobs = self.ledger.list_due_jobs(now_iso=now_iso, limit=limit, include_future=include_future)
            for job in due_jobs:
                results.append(
                    self.execute_job(
                        job,
                        worker_id=wid,
                        dry_run=True,
                        non_interactive=non_interactive,
                        defer_captions=defer_captions,
                        topic_dir=topic_dir,
                    )
                )
            return results

        if job_id:
            target_job = self.ledger.find_job(job_id)
            results.append(
                self.execute_job(
                    target_job,
                    worker_id=wid,
                    dry_run=False,
                    non_interactive=non_interactive,
                    defer_captions=defer_captions,
                    topic_dir=topic_dir,
                )
            )
            return results

        seen_ids: set[str] = set()
        for _ in range(limit):
            claimed = self.ledger.claim_next_due_job(wid, now_iso=now_iso)
            if claimed is None or claimed["job_id"] in seen_ids:
                break
            seen_ids.add(claimed["job_id"])
            results.append(
                self.execute_job(
                    claimed,
                    worker_id=wid,
                    dry_run=False,
                    non_interactive=non_interactive,
                    defer_captions=defer_captions,
                    topic_dir=topic_dir,
                )
            )
        return results

    def execute_job(
        self,
        job: dict[str, Any],
        *,
        worker_id: str | None = None,
        dry_run: bool = False,
        non_interactive: bool = True,
        defer_captions: bool = False,
        topic_dir: Path | None = None,
    ) -> DispatchItemResult:
        job_id = job["job_id"]
        ch = job["channel_key"]
        platform = Platform(job["platform"])
        target = Target(job["target"])
        fence_owner = worker_id or job.get("lease_owner")

        if job["status"] == JobStatus.PUBLISHED.value:
            return DispatchItemResult(job_id, ch, platform, target, "SKIPPED", job.get("primary_external_id") or "")
        if job["status"] == JobStatus.FAILED.value:
            return DispatchItemResult(job_id, ch, platform, target, "SKIPPED", error="Job is FAILED (run 'channelcast retry' first)")
        if job["status"] == JobStatus.CANCELLED.value:
            return DispatchItemResult(job_id, ch, platform, target, "SKIPPED", error="Job is CANCELLED")

        try:
            profile = self.channels_cfg.get_channel(ch)
            manifest_source = Path(job["manifest_path"])
            effective_topic_dir = topic_dir or (Path(job["topic_dir"]) if job.get("topic_dir") else None)
            manifest = load_release_manifest(
                manifest_source,
                ch,
                channels_cfg=self.channels_cfg,
                affiliate_cfg=self.affiliate_cfg,
                project_root=self.project_root,
                topic_dir=effective_topic_dir,
            )
        except Exception as exc:
            err_msg = sanitize_secret_text(str(exc))
            if not dry_run:
                self.ledger.transition_job(
                    job_id,
                    JobStatus.FAILED,
                    error_code="MANIFEST_LOAD_ERROR",
                    error_message=err_msg,
                    expected_lease_owner=fence_owner,
                )
                self.notifier.notify("ERROR", f"Manifest load failed ({ch}/{target.value})", err_msg, {"job_id": job_id})
            return DispatchItemResult(job_id, ch, platform, target, "FAILED", error=err_msg)

        if manifest is None:
            err_msg = f"Manifest missing: {manifest_source} ({ch})"
            if not dry_run:
                self.ledger.transition_job(
                    job_id,
                    JobStatus.FAILED,
                    error_code="MANIFEST_MISSING",
                    error_message=err_msg,
                    expected_lease_owner=fence_owner,
                )
            return DispatchItemResult(job_id, ch, platform, target, "FAILED", error="MANIFEST_MISSING")

        adapter = self.registry.resolve(platform, target)
        if not dry_run:
            adapter.prepare_for_retry(job_id, target, self.ledger)

        existing_steps = {s["step_key"]: s for s in self.ledger.get_steps(job_id)}
        est_quota = adapter.estimate_quota(manifest, profile, target, completed_steps=existing_steps)

        report = self.dispatch_gate_chain.run(
            GateContext(
                manifest=manifest,
                profile=profile,
                channels_cfg=self.channels_cfg,
                platform=platform,
                target=target,
                estimated_quota=est_quota,
                quota_governor=self.quota_governor,
                velocity_governor=self.velocity_governor,
            )
        )
        if not report.passed:
            first_code = report.hard_fails[0].rule_code
            msg = "; ".join(f"{f.rule_code}: {f.message}" for f in report.hard_fails)
            if first_code.startswith("GOVERNANCE_"):
                if not dry_run:
                    next_at = (
                        self.quota_governor.next_pt_reset_utc_iso()
                        if first_code == "GOVERNANCE_YT_QUOTA_LOW"
                        else (datetime.now(UTC) + timedelta(minutes=30)).isoformat(timespec="seconds")
                    )
                    self.ledger.transition_job(
                        job_id,
                        JobStatus.SCHEDULED,
                        error_code=first_code,
                        error_message=msg,
                        next_scheduled_at=next_at,
                        expected_lease_owner=fence_owner,
                    )
                return DispatchItemResult(job_id, ch, platform, target, "DEFERRED", error=msg)

            if not dry_run:
                self.ledger.transition_job(
                    job_id,
                    JobStatus.FAILED,
                    error_code=first_code,
                    error_message=msg,
                    expected_lease_owner=fence_owner,
                )
                self.notifier.notify("ERROR", f"Pre-flight blocked ({ch}/{platform.value}/{target.value})", msg, {"job_id": job_id})
            return DispatchItemResult(job_id, ch, platform, target, "FAILED", error=msg)

        step_keys = adapter.plan_steps(manifest, profile, target)
        if dry_run:
            done_count = sum(1 for k in step_keys if existing_steps.get(k, {}).get("status") == StepStatus.DONE.value)
            return DispatchItemResult(
                job_id,
                ch,
                platform,
                target,
                "DRY_RUN_OK",
                completed_steps=done_count,
                total_steps=len(step_keys),
            )

        steps = self.ledger.ensure_steps(job_id, step_keys)
        current_attempts = int(job.get("attempt_count") or 0)

        ctx = ExecutionContext(
            job=job,
            manifest=manifest,
            profile=profile,
            channels_cfg=self.channels_cfg,
            ledger=self.ledger,
            quota_governor=self.quota_governor,
            media_host=self.media_host,
            dry_run=False,
            non_interactive=non_interactive,
            defer_captions=defer_captions,
        )

        completed_map: dict[str, dict[str, Any]] = {
            s["step_key"]: s for s in steps if s["status"] == StepStatus.DONE.value
        }
        primary_ext = job.get("primary_external_id")
        primary_url = job.get("primary_url")
        current_step_key: str | None = None

        try:
            for step in steps:
                skey = step["step_key"]
                if skey in completed_map:
                    continue
                current_step_key = skey
                if fence_owner:
                    self.ledger.extend_lease(job_id, fence_owner)

                outcome = adapter.execute_step(skey, completed_map, ctx)
                if outcome.deferred:
                    self.ledger.transition_job(
                        job_id,
                        JobStatus.SCHEDULED,
                        primary_external_id=primary_ext,
                        primary_url=primary_url,
                        error_code="STEP_DEFERRED",
                        error_message=f"스텝 '{skey}' 이연 -> {outcome.deferred_until}",
                        next_scheduled_at=outcome.deferred_until,
                        expected_lease_owner=fence_owner,
                    )
                    return DispatchItemResult(
                        job_id,
                        ch,
                        platform,
                        target,
                        "DEFERRED",
                        external_id=primary_ext or "",
                        url=primary_url or "",
                        completed_steps=len(completed_map),
                        total_steps=len(steps),
                    )

                self.ledger.record_step(
                    job_id,
                    skey,
                    StepStatus.DONE,
                    external_id=outcome.external_id,
                    payload=outcome.payload,
                    quota_cost=outcome.quota_cost,
                    expected_lease_owner=fence_owner,
                )
                completed_map[skey] = {
                    "step_key": skey,
                    "status": StepStatus.DONE.value,
                    "external_id": outcome.external_id,
                    "payload_json": None if outcome.payload is None else json.dumps(outcome.payload, ensure_ascii=False),
                }
                if outcome.is_primary:
                    if outcome.external_id:
                        primary_ext = outcome.external_id
                    if outcome.url:
                        primary_url = outcome.url

            self.ledger.transition_job(
                job_id,
                JobStatus.PUBLISHED,
                primary_external_id=primary_ext,
                primary_url=primary_url,
                expected_lease_owner=fence_owner,
            )
            self.velocity_governor.record_success(ch, platform)
            return DispatchItemResult(
                job_id,
                ch,
                platform,
                target,
                "PUBLISHED",
                external_id=primary_ext or "",
                url=primary_url or "",
                completed_steps=len(completed_map),
                total_steps=len(steps),
            )

        except LeaseLostError as exc:
            return DispatchItemResult(job_id, ch, platform, target, "SKIPPED", error=str(exc))

        except AuthRequiredError as exc:
            self.ledger.increment_attempt(job_id)
            err_msg = sanitize_secret_text(str(exc))
            if current_step_key:
                self.ledger.record_step(job_id, current_step_key, StepStatus.FAILED, error_message=err_msg, expected_lease_owner=fence_owner)
            self.velocity_governor.record_failure(ch, platform, hard_trip=True)
            self.ledger.transition_job(
                job_id,
                JobStatus.FAILED,
                primary_external_id=primary_ext,
                error_code="AUTH_REQUIRED",
                error_message=err_msg,
                expected_lease_owner=fence_owner,
            )
            self.notifier.notify("CRITICAL", f"Authentication required ({ch}/{platform.value})", err_msg, {"job_id": job_id})
            return DispatchItemResult(job_id, ch, platform, target, "FAILED", external_id=primary_ext or "", error=err_msg)

        except HttpError as exc:
            attempt_num = self.ledger.increment_attempt(job_id)
            err_msg = sanitize_secret_text(str(exc))
            status_code = getattr(exc.resp, "status", 0)
            if current_step_key:
                self.ledger.record_step(job_id, current_step_key, StepStatus.FAILED, error_message=err_msg, expected_lease_owner=fence_owner)
            if status_code == 401:
                self.velocity_governor.record_failure(ch, platform, hard_trip=True)
                self.ledger.transition_job(
                    job_id,
                    JobStatus.FAILED,
                    primary_external_id=primary_ext,
                    error_code="YT_AUTH_401",
                    error_message=err_msg,
                    expected_lease_owner=fence_owner,
                )
                self.notifier.notify("CRITICAL", f"YouTube 401 auth error ({ch})", err_msg, {"job_id": job_id})
                return DispatchItemResult(job_id, ch, platform, target, "FAILED", external_id=primary_ext or "", error=err_msg)
            if status_code == 403 and "quotaExceeded" in err_msg:
                next_at = self.quota_governor.next_pt_reset_utc_iso()
                self.ledger.transition_job(
                    job_id,
                    JobStatus.SCHEDULED,
                    primary_external_id=primary_ext,
                    error_code="YT_QUOTA_EXCEEDED",
                    error_message=err_msg,
                    next_scheduled_at=next_at,
                    expected_lease_owner=fence_owner,
                )
                return DispatchItemResult(job_id, ch, platform, target, "DEFERRED", external_id=primary_ext or "", error=err_msg)
            if status_code in (429, 500, 502, 503, 504) and attempt_num < 5:
                backoff_sec = min(1800, 60 * (2**attempt_num))
                next_at = (datetime.now(UTC) + timedelta(seconds=backoff_sec)).isoformat(timespec="seconds")
                self.velocity_governor.record_failure(ch, platform, hard_trip=False)
                self.ledger.transition_job(
                    job_id,
                    JobStatus.SCHEDULED,
                    primary_external_id=primary_ext,
                    error_code=f"YT_HTTP_{status_code}",
                    error_message=err_msg,
                    next_scheduled_at=next_at,
                    expected_lease_owner=fence_owner,
                )
                return DispatchItemResult(job_id, ch, platform, target, "RETRY_SCHEDULED", external_id=primary_ext or "", error=err_msg)
            self.velocity_governor.record_failure(ch, platform, hard_trip=False)
            self.ledger.transition_job(
                job_id,
                JobStatus.FAILED,
                primary_external_id=primary_ext,
                primary_url=primary_url,
                error_code=f"YT_HTTP_{status_code}",
                error_message=err_msg,
                expected_lease_owner=fence_owner,
            )
            self.notifier.notify("ERROR", f"YouTube API error ({ch})", err_msg, {"job_id": job_id})
            return DispatchItemResult(job_id, ch, platform, target, "FAILED", external_id=primary_ext or "", error=err_msg)

        except MetaApiError as exc:
            attempt_num = self.ledger.increment_attempt(job_id)
            err_msg = sanitize_secret_text(str(exc))
            if current_step_key:
                self.ledger.record_step(job_id, current_step_key, StepStatus.FAILED, error_message=err_msg, expected_lease_owner=fence_owner)
            c_state = self.velocity_governor.record_failure(ch, platform, hard_trip=exc.is_hard_circuit)
            if exc.is_hard_circuit:
                self.ledger.transition_job(
                    job_id,
                    JobStatus.FAILED,
                    primary_external_id=primary_ext,
                    error_code=f"META_HARD_{exc.error_code}",
                    error_message=err_msg,
                    expected_lease_owner=fence_owner,
                )
                self.notifier.notify(
                    "CRITICAL",
                    f"Meta circuit opened ({ch}/{platform.value}, code={exc.error_code})",
                    f"circuit={c_state} | {err_msg}",
                    {"job_id": job_id},
                )
                return DispatchItemResult(job_id, ch, platform, target, "FAILED", external_id=primary_ext or "", error=err_msg)

            if exc.is_transient and attempt_num < 5:
                backoff_sec = min(1800, 60 * (2**attempt_num))
                next_at = (datetime.now(UTC) + timedelta(seconds=backoff_sec)).isoformat(timespec="seconds")
                self.ledger.transition_job(
                    job_id,
                    JobStatus.SCHEDULED,
                    primary_external_id=primary_ext,
                    error_code=f"META_TRANSIENT_{exc.error_code}",
                    error_message=err_msg,
                    next_scheduled_at=next_at,
                    expected_lease_owner=fence_owner,
                )
                return DispatchItemResult(job_id, ch, platform, target, "RETRY_SCHEDULED", external_id=primary_ext or "", error=err_msg)

            self.ledger.transition_job(
                job_id,
                JobStatus.FAILED,
                primary_external_id=primary_ext,
                error_code=f"META_ERR_{exc.error_code}",
                error_message=err_msg,
                expected_lease_owner=fence_owner,
            )
            self.notifier.notify("ERROR", f"Meta publish failed ({ch}/{platform.value})", err_msg, {"job_id": job_id})
            return DispatchItemResult(job_id, ch, platform, target, "FAILED", external_id=primary_ext or "", error=err_msg)

        except Exception as exc:
            _ = current_attempts
            self.ledger.increment_attempt(job_id)
            err_msg = sanitize_secret_text(str(exc))
            if current_step_key:
                self.ledger.record_step(job_id, current_step_key, StepStatus.FAILED, error_message=err_msg, expected_lease_owner=fence_owner)
            self.velocity_governor.record_failure(ch, platform, hard_trip=False)
            self.ledger.transition_job(
                job_id,
                JobStatus.FAILED,
                primary_external_id=primary_ext,
                primary_url=primary_url,
                error_code=type(exc).__name__,
                error_message=err_msg,
                expected_lease_owner=fence_owner,
            )
            self.notifier.notify("ERROR", f"Publish failed ({ch}/{platform.value}/{target.value})", err_msg, {"job_id": job_id})
            return DispatchItemResult(
                job_id,
                ch,
                platform,
                target,
                "FAILED",
                external_id=primary_ext or "",
                completed_steps=len(completed_map),
                total_steps=len(steps),
                error=err_msg,
            )
        finally:
            ctx.close()
            if self.media_host is not None:
                self.media_host.cleanup()

    # ------------------------------------------------------------------
    # 3) Token Watchdog & Discovery
    # ------------------------------------------------------------------

    def get_doctor_summary(self) -> dict[str, Any]:
        """Single source of truth for doctor diagnostics (shared by CLI and MCP)."""
        adapters = [f"{p}/{t}" for p, t in self.registry.supported_pairs()]
        markets: list[dict[str, Any]] = [
            {
                "channel": key,
                "language": prof.language,
                "youtube_enabled": prof.youtube.enabled,
                "youtube_handle": prof.handle,
                "youtube_ready": bool(prof.youtube.channelId),
                "meta_enabled": prof.meta.enabled,
                "meta_handle": prof.meta.handle,
                "facebook_page_id": prof.meta.facebookPageId,
                "facebook_ready": bool(prof.meta.facebookPageId),
                "instagram_ready": bool(prof.meta.instagramAccountId),
                "threads_ready": bool(prof.meta.threadsUserId),
            }
            for key, prof in self.channels_cfg.channels.items()
        ]
        return {
            "version": __version__,
            "project_root": str(self.project_root),
            "config_path": str(self.config_path) if self.config_path else "",
            "db_path": str(self.ledger.db_path),
            "schema_version": self.ledger.schema_version(),
            "adapters": adapters,
            "failed_jobs": len(self.ledger.list_jobs(status=JobStatus.FAILED)),
            "markets": markets,
        }

    def get_status_summary(
        self,
        *,
        channel_key: str | None = None,
        status: JobStatus | None = None,
    ) -> dict[str, Any]:
        """Single source of truth for ledger status & quota overview (shared by CLI and MCP)."""
        jobs = self.ledger.list_jobs(channel_key=channel_key, status=status)
        used = self.quota_governor.used_today()
        cap = self.channels_cfg.governance.youtubeDailyQuotaCap
        return {
            "youtube_quota": {"used": used, "cap": cap, "remaining": max(0, cap - used)},
            "job_count": len(jobs),
            "jobs": jobs,
        }

    def run_token_watchdog(self, *, refresh_meta: bool = True) -> list[TokenHealthResult]:
        mgr = TokenLifecycleManager(self.channels_cfg, self.ledger, self.notifier)
        return mgr.run_watchdog(refresh_meta=refresh_meta)

    def inspect_job(self, job_id_or_prefix: str) -> dict[str, Any]:
        """단일 잡의 메타데이터 및 단계별 체크포인트 내역을 조회한다."""
        job = self.ledger.find_job(job_id_or_prefix)
        steps = self.ledger.get_steps(job["job_id"])
        return {"job": job, "steps": steps}

    def retry_job(self, job_id_or_prefix: str, *, scheduled_at: str | None = None) -> dict[str, Any]:
        """FAILED 잡을 재예약한다(이미 DONE 처리된 스텝은 보존하여 중복 업로드를 방지)."""
        return self.ledger.retry_job(job_id_or_prefix, scheduled_at=scheduled_at)

    def cancel_job(self, job_id_or_prefix: str, *, reason: str = "Cancelled by operator") -> dict[str, Any]:
        """미발행 잡을 CANCELLED 상태로 안전 취소한다."""
        return self.ledger.cancel_job(job_id_or_prefix, reason=reason)

    def set_circuit(self, channel_key: str, platform: Platform, *, open_manual: bool) -> dict[str, Any]:
        """특정 엔드포인트의 서킷 브레이커를 수동 차단(OPEN_MANUAL) 또는 복구(CLOSED)한다."""
        self.channels_cfg.get_channel(channel_key)
        tok_key = f"{platform.value}:{channel_key}"
        if self.ledger.get_token_state(tok_key) is None:
            prof = self.channels_cfg.get_channel(channel_key)
            tpath = prof.youtube.tokenPath if platform == Platform.YOUTUBE else prof.meta.tokenPath
            self.ledger.upsert_token_state(
                token_key=tok_key,
                platform=platform.value,
                channel_key=channel_key,
                token_type="manual_circuit",  # noqa: S106
                token_file_path=tpath,
                status="ACTIVE",
                expires_at=None,
            )
        if open_manual:
            self.ledger.set_circuit_state(
                tok_key,
                circuit_state="OPEN",
                consecutive_failures=0,
                opened_until=None,
            )
        else:
            self.ledger.set_circuit_state(
                tok_key,
                circuit_state="CLOSED",
                consecutive_failures=0,
                opened_until=None,
            )
        state = self.ledger.get_token_state(tok_key)
        assert state is not None
        return state

    def discover_episodes(self, episodes_root: Path | None = None) -> list[Path]:
        root = episodes_root or (self.project_root / "episodes")
        if not root.exists():
            return []
        return sorted(
            p for p in root.iterdir()
            if p.is_dir() and (
                (p / "manifest.json").exists()
                or list(p.glob("manifest.*.json"))
                or (p / "release_manifest.json").exists()
                or list(p.glob("release_manifest.*.json"))
                or (p / "upload_meta.json").exists()
                or list(p.glob("upload_meta.*.json"))
            )
        )
