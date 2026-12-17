"""PublisherPort 프로토콜 및 플랫폼 어댑터 레지스트리 (Port/Adapter + Registry 패턴)."""
from __future__ import annotations

from collections.abc import Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Any, Protocol

from ..contracts import ChannelProfile, ChannelsConfig, Platform, ReleaseManifest, Target
from ..governance import QuotaGovernor
from ..ledger import PublishingLedger
from ..media_host import MediaHost


@dataclass
class ExecutionContext:
    job: dict[str, Any]
    manifest: ReleaseManifest
    profile: ChannelProfile
    channels_cfg: ChannelsConfig
    ledger: PublishingLedger
    quota_governor: QuotaGovernor
    media_host: MediaHost | None = None
    dry_run: bool = False
    non_interactive: bool = True
    defer_captions: bool = False
    extra: dict[str, Any] = field(default_factory=dict)
    _closers: list[Callable[[], None]] = field(default_factory=list)

    def register_closer(self, fn: Callable[[], None]) -> None:
        self._closers.append(fn)

    def close(self) -> None:
        for fn in reversed(self._closers):
            with suppress(Exception):
                fn()
        self._closers.clear()


@dataclass
class StepOutcome:
    external_id: str | None = None
    url: str | None = None
    payload: dict[str, Any] | None = None
    quota_cost: int = 0
    is_primary: bool = False
    deferred: bool = False
    deferred_until: str | None = None


class PublisherPort(Protocol):
    platform: Platform

    @property
    def supported_targets(self) -> Sequence[Target]: ...

    def estimate_quota(
        self,
        manifest: ReleaseManifest,
        profile: ChannelProfile,
        target: Target,
        completed_steps: dict[str, dict[str, Any]] | None = None,
    ) -> int: ...
    def plan_steps(self, manifest: ReleaseManifest, profile: ChannelProfile, target: Target) -> list[str]: ...
    def prepare_for_retry(self, job_id: str, target: Target, ledger: PublishingLedger) -> None: ...
    def execute_step(self, step_key: str, completed_steps: dict[str, dict[str, Any]], ctx: ExecutionContext) -> StepOutcome: ...


class AdapterRegistry:
    """(platform, target) -> PublisherPort 매핑 레지스트리 (OCP 준수)."""

    def __init__(self) -> None:
        self._by_target: dict[tuple[Platform, Target], PublisherPort] = {}

    def register(self, adapter: PublisherPort) -> None:
        for t in adapter.supported_targets:
            self._by_target[(adapter.platform, t)] = adapter

    def resolve(self, platform: Platform, target: Target) -> PublisherPort:
        key = (platform, target)
        if key not in self._by_target:
            raise KeyError(f"등록되지 않은 어댑터: {platform.value}/{target.value}")
        return self._by_target[key]

    def supported_pairs(self) -> list[tuple[str, str]]:
        return sorted((p.value, t.value) for p, t in self._by_target)
