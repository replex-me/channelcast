"""Structured logging (structlog to stderr) and optional HTTPS webhook alerting."""
from __future__ import annotations

import os
import sys
from typing import Any, Protocol
from urllib.parse import urlparse

import httpx
import structlog

from .http_client import sanitize_secret_text


def configure_logging(*, json_logs: bool | None = None) -> Any:
    """Route structured logs strictly to stderr (keeps stdout clean for --json and MCP stdio)."""
    use_json = json_logs if json_logs is not None else (not sys.stderr.isatty())
    renderer: Any = (
        structlog.processors.JSONRenderer(ensure_ascii=False) if use_json else structlog.dev.ConsoleRenderer()
    )
    structlog.configure(
        processors=[
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.add_log_level,
            renderer,
        ],
        logger_factory=structlog.PrintLoggerFactory(file=sys.stderr),
        cache_logger_on_first_use=False,
    )
    return structlog.get_logger("channelcast")


class Notifier(Protocol):
    def notify(self, level: str, title: str, message: str, context: dict[str, Any] | None = None) -> None: ...


class WebhookNotifier:
    """Structured stderr logger + optional HTTPS webhook alerter (Slack/Discord/ntfy)."""

    def __init__(self, webhook_url: str | None = None) -> None:
        raw_url = (webhook_url if webhook_url is not None else os.environ.get("CHANNELCAST_ALERT_WEBHOOK_URL") or "").strip()
        self.log = configure_logging()
        self.webhook_url = ""
        if raw_url:
            parsed = urlparse(raw_url)
            if parsed.scheme != "https" or not parsed.netloc:
                self.log.warning("webhook_url_rejected", reason="Only https:// webhook URLs are allowed.")
            else:
                self.webhook_url = raw_url

    def notify(self, level: str, title: str, message: str, context: dict[str, Any] | None = None) -> None:
        ctx = context or {}
        lvl = level.upper()
        safe_msg = sanitize_secret_text(message)
        if lvl in ("CRITICAL", "ERROR"):
            self.log.error(title, detail=safe_msg, level=lvl, **ctx)
        elif lvl in ("HIGH", "WARN", "WARNING"):
            self.log.warning(title, detail=safe_msg, level=lvl, **ctx)
        else:
            self.log.info(title, detail=safe_msg, level=lvl, **ctx)

        if not self.webhook_url:
            return
        text = f"[{lvl}] {title}\n{safe_msg}"
        try:
            resp = httpx.post(self.webhook_url, json={"text": text, "content": text}, timeout=5.0)
            resp.raise_for_status()
        except Exception as exc:
            self.log.warning("webhook_send_failed", error=sanitize_secret_text(str(exc)))
