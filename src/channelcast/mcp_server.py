"""Zero-dependency stdio JSON-RPC 2.0 MCP Server for ChannelCast.

Safety invariants:
- stdout carries ONLY JSON-RPC 2.0 response frames (all logs route strictly to stderr).
- channelcast_dispatch defaults to dry_run=True (live API execution requires explicit dry_run=False).
- When --config / --db are passed at server launch, tool arguments cannot override filesystem paths
  unless allow_path_override=True is explicitly enabled.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any, TextIO

from . import __version__
from .contracts import Target, resolve_channels_config_path, resolve_db_path
from .ledger import PublishingLedger
from .notify import configure_logging
from .orchestrator import ChannelCastOrchestrator
from .state_machine import JobStatus

MCP_PROTOCOL_VERSION = "2024-11-05"

TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "channelcast_doctor",
        "description": "Diagnose channels.json schema, SQLite WAL ledger schema version, endpoints, and failed job count.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "config_path": {"type": "string", "description": "Optional path to channels.json (when path override enabled)"},
                "db_path": {"type": "string", "description": "Optional path to SQLite ledger DB (when path override enabled)"},
            },
        },
    },
    {
        "name": "channelcast_status",
        "description": "List publishing ledger jobs and remaining YouTube daily quota.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "channel": {"type": "string", "description": "Optional channel key filter"},
                "status": {"type": "string", "description": "Optional status filter (SCHEDULED, PUBLISHED, FAILED, CANCELLED)"},
                "config_path": {"type": "string"},
                "db_path": {"type": "string"},
            },
        },
    },
    {
        "name": "channelcast_inspect",
        "description": "Inspect a single job and its step-by-step execution checkpoints by full ID or prefix.",
        "inputSchema": {
            "type": "object",
            "required": ["job_id"],
            "properties": {
                "job_id": {"type": "string", "description": "Job ID or unique prefix"},
                "config_path": {"type": "string"},
                "db_path": {"type": "string"},
            },
        },
    },
    {
        "name": "channelcast_plan",
        "description": "Validate episode/release manifests through static pre-flight gates and register idempotent jobs.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "episode": {"type": "string", "description": "Episode directory or manifest JSON path"},
                "channel": {"type": "string", "description": "Optional single channel key"},
                "targets": {"type": "array", "items": {"type": "string"}},
                "topic_dir": {"type": "string"},
                "config_path": {"type": "string"},
                "db_path": {"type": "string"},
            },
        },
    },
    {
        "name": "channelcast_dispatch",
        "description": "Execute due scheduled publishing jobs. Defaults to dry_run=true for safety.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "dry_run": {"type": "boolean", "default": True},
                "include_future": {"type": "boolean", "default": False},
                "job_id": {"type": "string"},
                "limit": {"type": "integer", "default": 10},
                "defer_captions": {"type": "boolean", "default": False},
                "topic_dir": {"type": "string"},
                "config_path": {"type": "string"},
                "db_path": {"type": "string"},
            },
        },
    },
    {
        "name": "channelcast_retry",
        "description": "Re-queue a FAILED job back to SCHEDULED while preserving already completed steps.",
        "inputSchema": {
            "type": "object",
            "required": ["job_id"],
            "properties": {
                "job_id": {"type": "string"},
                "config_path": {"type": "string"},
                "db_path": {"type": "string"},
            },
        },
    },
    {
        "name": "channelcast_cancel",
        "description": "Cancel an unpublished job (refuses PUBLISHED jobs).",
        "inputSchema": {
            "type": "object",
            "required": ["job_id"],
            "properties": {
                "job_id": {"type": "string"},
                "reason": {"type": "string", "default": "Cancelled via MCP"},
                "config_path": {"type": "string"},
                "db_path": {"type": "string"},
            },
        },
    },
    {
        "name": "channelcast_tokens",
        "description": "Check token health across all configured endpoints (read-only by default).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "refresh": {"type": "boolean", "default": False},
                "config_path": {"type": "string"},
                "db_path": {"type": "string"},
            },
        },
    },
]


class MCPServer:
    """ChannelCast stdio JSON-RPC 2.0 MCP server."""

    def __init__(
        self,
        *,
        default_config: Path | None = None,
        default_db: Path | None = None,
        allow_path_override: bool = False,
    ) -> None:
        self.default_config = default_config
        self.default_db = default_db
        self.allow_path_override = allow_path_override

    def _build_orchestrator(self, args: dict[str, Any]) -> ChannelCastOrchestrator:
        if not self.allow_path_override:
            if self.default_config is not None and args.get("config_path"):
                raise PermissionError("Overriding locked config_path is disabled (start server with --allow-path-override).")
            if self.default_db is not None and args.get("db_path"):
                raise PermissionError("Overriding locked db_path is disabled (start server with --allow-path-override).")

        cfg_path = Path(args["config_path"]) if (self.allow_path_override and args.get("config_path")) else (
            self.default_config or (Path(args["config_path"]) if args.get("config_path") else None)
        )
        db_path = Path(args["db_path"]) if (self.allow_path_override and args.get("db_path")) else (
            self.default_db or (Path(args["db_path"]) if args.get("db_path") else None)
        )
        return ChannelCastOrchestrator(
            config_path=resolve_channels_config_path(cfg_path),
            ledger=PublishingLedger(db_path=resolve_db_path(db_path)),
        )

    def call_tool(self, name: str, arguments: dict[str, Any] | None = None) -> dict[str, Any]:
        args = arguments or {}
        orch = self._build_orchestrator(args)

        if name == "channelcast_doctor":
            return orch.get_doctor_summary()

        if name == "channelcast_status":
            st = JobStatus(args["status"]) if args.get("status") else None
            return orch.get_status_summary(channel_key=args.get("channel"), status=st)

        if name == "channelcast_inspect":
            return orch.inspect_job(str(args["job_id"]))

        if name == "channelcast_plan":
            ep_arg = args.get("episode")
            episodes = [Path(ep_arg)] if ep_arg else orch.discover_episodes()
            ch_keys = [str(args["channel"])] if args.get("channel") else None
            targets = [Target(t) for t in args["targets"]] if args.get("targets") else None
            topic_dir = Path(args["topic_dir"]) if args.get("topic_dir") else None
            out_items: list[dict[str, Any]] = []
            for ep in episodes:
                for it in orch.plan_episode(ep, channel_keys=ch_keys, targets=targets, topic_dir=topic_dir):
                    out_items.append(
                        {
                            "episode": ep.name,
                            "channel": it.channel_key,
                            "platform": it.platform.value,
                            "target": it.target.value,
                            "action": it.action,
                            "job_id": it.job_id,
                            "scheduled_at": it.scheduled_at,
                            "reason": it.reason,
                        }
                    )
            return {"planned": out_items}

        if name == "channelcast_dispatch":
            dry_run = bool(args.get("dry_run", True))
            include_future = bool(args.get("include_future", False))
            job_id = str(args["job_id"]) if args.get("job_id") else None
            limit = int(args.get("limit", 10))
            defer_captions = bool(args.get("defer_captions", False))
            topic_dir = Path(args["topic_dir"]) if args.get("topic_dir") else None
            results = orch.dispatch_due_jobs(
                dry_run=dry_run,
                non_interactive=True,
                defer_captions=defer_captions,
                limit=limit,
                topic_dir=topic_dir,
                include_future=include_future,
                job_id=job_id,
            )
            return {
                "dry_run": dry_run,
                "results": [
                    {
                        "job_id": r.job_id,
                        "channel": r.channel_key,
                        "platform": r.platform.value,
                        "target": r.target.value,
                        "outcome": r.outcome,
                        "completed_steps": r.completed_steps,
                        "total_steps": r.total_steps,
                        "external_id": r.external_id,
                        "url": r.url,
                        "error": r.error,
                    }
                    for r in results
                ],
            }

        if name == "channelcast_retry":
            return {"job": orch.retry_job(str(args["job_id"]))}

        if name == "channelcast_cancel":
            return {"job": orch.cancel_job(str(args["job_id"]), reason=str(args.get("reason", "Cancelled via MCP")))}

        if name == "channelcast_tokens":
            rows = orch.run_token_watchdog(refresh_meta=bool(args.get("refresh", False)))
            return {
                "tokens": [
                    {
                        "token_key": r.token_key,
                        "status": r.status,
                        "days_remaining": r.days_remaining,
                        "message": r.message,
                    }
                    for r in rows
                ]
            }

        raise KeyError(f"Unknown MCP tool: {name}")

    def handle_request(self, req: Any) -> dict[str, Any] | None:
        if not isinstance(req, dict):
            return {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32600, "message": "Invalid Request: expected JSON object"},
            }

        has_id = "id" in req
        req_id = req.get("id")
        method = str(req.get("method") or "")
        params = req.get("params") or {}

        # Per JSON-RPC 2.0, notifications (no 'id' or notifications/*) must never emit a response
        if not has_id or method.startswith("notifications/"):
            return None

        if method == "initialize":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "channelcast", "version": __version__},
                },
            }

        if method == "ping":
            return {"jsonrpc": "2.0", "id": req_id, "result": {}}

        if method == "tools/list":
            return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOL_DEFINITIONS}}

        if method == "tools/call":
            tool_name = str(params.get("name") or "")
            tool_args = params.get("arguments") or {}
            try:
                payload = self.call_tool(tool_name, tool_args)
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": json.dumps(payload, ensure_ascii=False, indent=2)}],
                        "isError": False,
                    },
                }
            except Exception as exc:
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": json.dumps({"error": str(exc)}, ensure_ascii=False)}],
                        "isError": True,
                    },
                }

        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        }

    def serve_stdio(self, stdin: TextIO | None = None, stdout: TextIO | None = None) -> None:
        configure_logging(json_logs=True)
        in_stream = stdin or sys.stdin
        out_stream = stdout or sys.stdout
        for raw_line in in_stream:
            line = raw_line.strip()
            if not line:
                continue
            try:
                req = json.loads(line)
            except json.JSONDecodeError as exc:
                err_resp = {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32700, "message": f"Parse error: {exc}"},
                }
                out_stream.write(json.dumps(err_resp, ensure_ascii=False) + "\n")
                out_stream.flush()
                continue
            resp = self.handle_request(req)
            if resp is not None:
                out_stream.write(json.dumps(resp, ensure_ascii=False) + "\n")
                out_stream.flush()


__all__ = ["MCPServer", "TOOL_DEFINITIONS"]
