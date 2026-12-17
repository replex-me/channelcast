"""플랫폼 어댑터 패키지 + entry_points 서드파티 플러그인 자동 등록."""
from __future__ import annotations

from ..plugins import ADAPTER_GROUP, discover_plugins
from .base import AdapterRegistry, ExecutionContext, PublisherPort, StepOutcome
from .meta import FacebookAdapter, InstagramAdapter, ThreadsAdapter
from .youtube import YouTubeShortsAdapter


def create_default_registry(*, load_plugins: bool = True) -> AdapterRegistry:
    registry = AdapterRegistry()
    registry.register(YouTubeShortsAdapter())
    registry.register(InstagramAdapter())
    registry.register(FacebookAdapter())
    registry.register(ThreadsAdapter())
    if load_plugins:
        for loaded in discover_plugins(ADAPTER_GROUP):
            if loaded.instance is not None:
                registry.register(loaded.instance)
    return registry


__all__ = [
    "AdapterRegistry",
    "ExecutionContext",
    "FacebookAdapter",
    "InstagramAdapter",
    "PublisherPort",
    "StepOutcome",
    "ThreadsAdapter",
    "YouTubeShortsAdapter",
    "create_default_registry",
]
