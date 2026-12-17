"""Python entry_points 기반 서드파티 플러그인 자동 탐색 로더 (OCP).

서드파티 패키지는 pyproject.toml에 다음 그룹을 선언해 코어 수정 없이 확장할 수 있다:
- [project.entry-points."channelcast.adapters"] -> PublisherPort 인스턴스를 반환하는 팩토리
- [project.entry-points."channelcast.gates"]    -> PreflightRule 인스턴스를 반환하는 팩토리
"""
from __future__ import annotations

from dataclasses import dataclass
from importlib.metadata import entry_points
from typing import Any

import structlog

log = structlog.get_logger("channelcast.plugins")

ADAPTER_GROUP = "channelcast.adapters"
GATE_GROUP = "channelcast.gates"


@dataclass(frozen=True)
class LoadedPlugin:
    group: str
    name: str
    value: str
    instance: Any | None = None
    error: str = ""


def discover_plugins(group: str) -> list[LoadedPlugin]:
    """지정 entry_points 그룹의 플러그인을 격리 로드한다(단일 플러그인 오류가 코어를 중단시키지 않음)."""
    results: list[LoadedPlugin] = []
    eps = entry_points(group=group)
    for ep in eps:
        try:
            factory = ep.load()
            inst = factory() if callable(factory) else factory
            results.append(LoadedPlugin(group=group, name=ep.name, value=ep.value, instance=inst))
        except Exception as exc:
            log.warning("plugin_load_failed", group=group, name=ep.name, error=str(exc))
            results.append(LoadedPlugin(group=group, name=ep.name, value=ep.value, error=str(exc)))
    return results
