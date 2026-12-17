"""ChannelCast CLI (clig.dev + AI-agent --json + Day-2 ops + stdio MCP server)."""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any, NoReturn

import typer
from rich.console import Console
from rich.table import Table

from . import __version__
from .adapters.youtube import sync_youtube_channel_branding
from .auth import load_youtube_credentials, save_meta_token
from .contracts import (
    ChannelsConfig,
    Platform,
    ReleaseManifest,
    Target,
    expand_path,
    load_channels_config,
    resolve_channels_config_path,
    resolve_db_path,
)
from .ledger import PublishingLedger
from .mcp_server import MCPServer
from .orchestrator import ChannelCastOrchestrator
from .state_machine import JobStatus

app = typer.Typer(
    name="channelcast",
    help="Zero-infra, local-first, idempotent multi-language social publishing CLI & MCP server.",
    no_args_is_help=True,
)
auth_app = typer.Typer(help="Authenticate and verify YouTube / Meta credentials.", no_args_is_help=True)
circuit_app = typer.Typer(help="Inspect or manually open/close endpoint circuit breakers.", no_args_is_help=True)
app.add_typer(auth_app, name="auth")
app.add_typer(circuit_app, name="circuit")

console = Console(no_color=bool(os.getenv("NO_COLOR")))
err_console = Console(stderr=True, no_color=bool(os.getenv("NO_COLOR")))


def _emit_json(payload: Any) -> None:
    sys.stdout.write(json.dumps(payload, ensure_ascii=False, indent=2, default=str) + "\n")
    sys.stdout.flush()


def _fail_cli(exc: Exception, *, as_json: bool = False, code: int = 1) -> NoReturn:
    if as_json:
        _emit_json({"error": str(exc), "error_type": type(exc).__name__})
    else:
        err_console.print(f"[red]Error ({type(exc).__name__}):[/red] {exc}")
    raise typer.Exit(code=code) from exc


def _build_orchestrator(
    config_path: Path | None,
    db_path: Path | None,
    affiliate_config_path: Path | None = None,
    *,
    as_json: bool = False,
) -> ChannelCastOrchestrator:
    try:
        resolved_cfg = resolve_channels_config_path(config_path)
        resolved_db = resolve_db_path(db_path)
        return ChannelCastOrchestrator(
            config_path=resolved_cfg,
            affiliate_config_path=affiliate_config_path,
            ledger=PublishingLedger(db_path=resolved_db),
        )
    except Exception as exc:
        _fail_cli(exc, as_json=as_json, code=2)


def _version_callback(value: bool) -> None:
    if value:
        typer.echo(f"channelcast {__version__}")
        raise typer.Exit()


@app.callback()
def _root_options(
    version: bool = typer.Option(
        False,
        "--version",
        "-V",
        help="Show version and exit.",
        callback=_version_callback,
        is_eager=True,
    ),
) -> None:
    """ChannelCast root command."""


# ---------------------------------------------------------------------------
# Onboarding: init & schema & auth
# ---------------------------------------------------------------------------

def _starter_channels_config(*, demo: bool = False) -> dict[str, Any]:
    return {
        "defaultChannel": "en",
        "channels": {
            "en": {
                "name": "YourBrand",
                "handle": "@YourBrand",
                "language": "en",
                "country": "US",
                "timezone": "America/New_York",
                "preferredSlotsLocal": ["17:00", "12:00"],
                "preferredDays": ["FRI", "SAT", "SUN"],
                "titleMaxChars": 50,
                "titleAvoidChars": ["#", "[", "]"],
                "maxTags": 5,
                "youtube": {
                    "enabled": not demo,
                    "channelId": "",
                    "categoryId": "27",
                    "clientSecretPath": "~/.config/channelcast/client_secret.json",
                    "tokenPath": "~/.config/channelcast/youtube_token_en.json",
                    "autoDubbing": False,
                    "uploadCaptions": False,
                    "branding": {
                        "country": "US",
                        "description": "Your channel description here.",
                        "keywords": '"YourBrand" "shorts"',
                    },
                },
                "meta": {
                    "enabled": True,
                    "handle": "@yourbrand",
                    "instagramAccountId": "",
                    "facebookPageId": "",
                    "threadsUserId": "DEMO_THREADS_USER_ID" if demo else "",
                    "tokenPath": "~/.config/channelcast/meta_token_en.json",
                    "captionMaxChars": 2200,
                    "carouselDelayDays": 2,
                    "threadsDelayDays": 0 if demo else 4,
                },
            }
        },
        "mediaHosting": {
            "provider": "r2",
            "metaAppId": "",
            "bucket": "",
            "region": "auto",
            "endpointUrl": "",
            "prefix": "meta-publish/",
            "presignExpirySec": 3600,
            "autoCleanupAfterPublish": False,
        },
        "governance": {
            "youtubeDailyQuotaCap": 8500,
            "youtubeQuotaScope": "gcp:youtube-default",
            "dailyPublishLimit": {"youtube": 2, "instagram": 2, "facebook": 2, "threads": 3},
            "minCooldownSec": 1800,
            "circuitOpenMinutes": 30,
            "tokenWarnDays": 14,
            "tokenHighDays": 7,
            "tokenCriticalDays": 1,
            "compliance": {
                "blockedPatterns": [r"(?:\bTODO\s*[:\]]|\[TODO\])", r"\bTBD\b"],
                "foreignDisallowedPatterns": [],
                "affiliateUrlPatterns": [r"amzn\.to", r"amazon\."],
            },
        },
    }


def _starter_manifest(*, demo: bool = False) -> dict[str, Any]:
    if demo:
        return {
            "schemaVersion": "channelcast-manifest-v1",
            "episodeId": "sample-ep01",
            "channelKey": "en",
            "language": "en",
            "gatesPassed": True,
            "social": {
                "threads": {
                    "posts": [
                        "Local-first publishing with SQLite WAL: zero Redis, zero Postgres, zero duplicate posts.",
                        "Every step is checkpointed so retries resume cleanly without re-uploading.",
                    ],
                    "topicTag": "SoftwareEngineering",
                }
            },
        }
    return {
        "schemaVersion": "channelcast-manifest-v1",
        "episodeId": "sample-ep01",
        "channelKey": "en",
        "language": "en",
        "gatesPassed": True,
        "video": {"path": "sample-ep01.mp4", "sha256": "", "durationSec": 45.0, "hasLicensedBgmOnly": True},
        "youtube": {
            "title": "Sample Short Title",
            "description": "Concise, value-dense description.",
            "tags": ["education", "shorts"],
            "categoryId": "27",
            "privacyStatus": "private",
            "defaultLanguage": "en",
            "defaultAudioLanguage": "en",
            "pinnedComment": "What stood out to you most?",
        },
        "social": {
            "instagram": {"caption": "Sample Instagram caption.", "reelsCaption": "Sample Reels caption."},
            "facebook": {"post": "Sample Facebook post.", "reelsDescription": "Sample FB Reel description."},
            "threads": {"posts": ["First thread post.", "Second follow-up insight."], "topicTag": ""},
        },
    }


@app.command()
def init(
    directory: Path = typer.Option(Path("."), "--dir", help="Target project directory to initialize."),
    demo: bool = typer.Option(
        False,
        "--demo",
        help="Generate an immediately runnable text-only Threads demo for instant plan + dry-run testing.",
    ),
    force: bool = typer.Option(False, "--force", help="Overwrite existing config/manifest templates."),
    as_json: bool = typer.Option(False, "--json", help="Output machine-readable JSON."),
) -> None:
    """Scaffold starter config/channels.json and sample manifest.json in a project directory."""
    root = directory.expanduser().resolve()
    cfg_file = root / "config" / "channels.json"
    manifest_file = root / "episodes" / "sample-ep01" / "manifest.json"
    written: list[str] = []
    skipped: list[str] = []

    for path, data in (
        (cfg_file, _starter_channels_config(demo=demo)),
        (manifest_file, _starter_manifest(demo=demo)),
    ):
        if path.exists() and not force:
            skipped.append(str(path))
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        written.append(str(path))

    if as_json:
        _emit_json({"root": str(root), "demo": demo, "written": written, "skipped": skipped})
        return
    for w in written:
        console.print(f"[green]CREATED[/green] {w}")
    for s in skipped:
        console.print(f"[yellow]SKIPPED[/yellow] {s} (use --force to overwrite)")
    if demo and written:
        console.print(
            "[dim]Next: cd into the directory and run 'channelcast plan --episode episodes/sample-ep01' "
            "then 'channelcast dispatch --dry-run --include-future'[/dim]"
        )


@app.command()
def schema(
    kind: str = typer.Argument(..., help="Schema to export: 'channels' or 'manifest'."),
) -> None:
    """Export official Pydantic JSON Schema for channels.json or manifest.json."""
    normalized = kind.strip().lower()
    if normalized == "channels":
        _emit_json(ChannelsConfig.model_json_schema())
    elif normalized == "manifest":
        _emit_json(ReleaseManifest.model_json_schema())
    else:
        err_console.print(f"[red]Unsupported schema kind '{kind}'. Use 'channels' or 'manifest'.[/red]")
        raise typer.Exit(code=2)


@auth_app.command("login")
def auth_login(
    channel: str = typer.Option(..., "--channel", "-c", help="Channel key defined in channels.json."),
    platform: Platform = typer.Option(Platform.YOUTUBE, "--platform", "-p", help="youtube | instagram | facebook | threads"),
    access_token: str | None = typer.Option(None, "--access-token", help="Meta/Threads access token to store (0600)."),
    token_type: str = typer.Option("system_user", "--token-type", help="Meta token type: system_user | long_lived"),
    expires_at: str | None = typer.Option(None, "--expires-at", help="Optional ISO-8601 expiry for expiring tokens."),
    config_path: Path | None = typer.Option(None, "--config", help="Path to channels.json."),
    as_json: bool = typer.Option(False, "--json", help="Output machine-readable JSON."),
) -> None:
    """Run interactive YouTube OAuth flow or securely store a Meta/Threads token (0600)."""
    try:
        cfg = load_channels_config(config_path)
        prof = cfg.get_channel(channel)
    except Exception as exc:
        _fail_cli(exc, as_json=as_json, code=2)

    if platform == Platform.YOUTUBE:
        if not prof.youtube.tokenPath.strip():
            _fail_cli(
                ValueError(f"[{channel}] youtube.tokenPath is not configured in channels.json."),
                as_json=as_json,
                code=2,
            )
        try:
            secret_path = expand_path(prof.youtube.clientSecretPath)
            token_path = expand_path(prof.youtube.tokenPath)
            load_youtube_credentials(secret_path, token_path, non_interactive=False, channel_label=f"youtube:{channel}")
        except Exception as exc:
            _fail_cli(exc, as_json=as_json, code=1)
        payload = {"status": "OK", "platform": "youtube", "channel": channel, "token_path": str(token_path)}
    else:
        if not prof.meta.tokenPath.strip():
            _fail_cli(
                ValueError(f"[{channel}] meta.tokenPath is not configured in channels.json."),
                as_json=as_json,
                code=2,
            )
        tok = access_token or typer.prompt(f"Enter {platform.value} access token for [{channel}]", hide_input=True)
        try:
            token_path = expand_path(prof.meta.tokenPath)
            saved = save_meta_token(
                token_path,
                platform=platform,
                access_token=tok,
                token_type=token_type,
                expires_at=expires_at,
            )
        except Exception as exc:
            _fail_cli(exc, as_json=as_json, code=1)
        payload = {
            "status": "OK",
            "platform": platform.value,
            "channel": channel,
            "token_path": str(token_path),
            "token_type": saved.get("tokenType", "expiring_60d"),
        }

    if as_json:
        _emit_json(payload)
    else:
        console.print(f"[green]OK[/green] Stored credentials for {payload['platform']}:{channel} -> {payload['token_path']} (0600)")


# ---------------------------------------------------------------------------
# Core Workflow: plan, dispatch, tokens, status, branding, doctor
# ---------------------------------------------------------------------------

@app.command()
def plan(
    episode: Path | None = typer.Option(None, "--episode", help="Episode dir or manifest JSON (default: scan episodes/)."),
    channel: str | None = typer.Option(None, "--channel", help="Single channel key filter."),
    target: list[Target] | None = typer.Option(None, "--target", help="Target filter (repeatable)."),
    topic_dir: Path | None = typer.Option(None, "--topic-dir", help="Optional social-release-v2 topic directory."),
    config_path: Path | None = typer.Option(None, "--config", help="Path to channels.json."),
    affiliate_config: Path | None = typer.Option(None, "--affiliate-config", help="Optional path to affiliate.json."),
    db_path: Path | None = typer.Option(None, "--db", help="Path to SQLite ledger DB."),
    as_json: bool = typer.Option(False, "--json", help="Output machine-readable JSON."),
) -> None:
    """Validate release manifests via static pre-flight gates and register idempotent jobs."""
    orch = _build_orchestrator(config_path, db_path, affiliate_config, as_json=as_json)
    episodes = [episode] if episode else orch.discover_episodes()
    ch_keys = [channel] if channel else None

    rows: list[dict[str, Any]] = []
    try:
        for ep in episodes:
            items = orch.plan_episode(ep, channel_keys=ch_keys, targets=target, topic_dir=topic_dir)
            for it in items:
                rows.append(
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
    except Exception as exc:
        _fail_cli(exc, as_json=as_json, code=1)

    if as_json:
        _emit_json({"count": len(rows), "items": rows})
        return

    table = Table(title="ChannelCast Plan Result")
    table.add_column("Episode")
    table.add_column("Channel")
    table.add_column("Target")
    table.add_column("Action")
    table.add_column("Scheduled / Reason")
    for r in rows:
        table.add_row(r["episode"], r["channel"], r["target"], r["action"], r["scheduled_at"] or r["reason"])
    console.print(table)


@app.command()
def dispatch(
    dry_run: bool = typer.Option(False, "--dry-run", help="Simulate pre-flight checks and step plans without calling APIs or mutating DB."),
    include_future: bool = typer.Option(False, "--include-future", help="With --dry-run, also simulate future-scheduled jobs."),
    job_id: str | None = typer.Option(None, "--job", help="Target a single job by ID or unique prefix."),
    limit: int = typer.Option(10, "--limit", help="Maximum due jobs to process in one invocation."),
    non_interactive: bool = typer.Option(True, "--non-interactive/--interactive", help="Block interactive OAuth prompts by default."),
    defer_captions: bool = typer.Option(False, "--defer-captions", help="Defer YouTube captions to next PT midnight when uploading video."),
    topic_dir: Path | None = typer.Option(None, "--topic-dir", help="Optional social-release-v2 topic directory override."),
    config_path: Path | None = typer.Option(None, "--config", help="Path to channels.json."),
    affiliate_config: Path | None = typer.Option(None, "--affiliate-config", help="Optional path to affiliate.json."),
    db_path: Path | None = typer.Option(None, "--db", help="Path to SQLite ledger DB."),
    as_json: bool = typer.Option(False, "--json", help="Output machine-readable JSON."),
) -> None:
    """Execute due scheduled jobs with step-level checkpoints and atomic leases."""
    orch = _build_orchestrator(config_path, db_path, affiliate_config, as_json=as_json)
    try:
        results = orch.dispatch_due_jobs(
            dry_run=dry_run,
            non_interactive=non_interactive,
            defer_captions=defer_captions,
            limit=limit,
            topic_dir=topic_dir,
            include_future=include_future,
            job_id=job_id,
        )
    except Exception as exc:
        _fail_cli(exc, as_json=as_json, code=1)

    payload_rows: list[dict[str, Any]] = [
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
    ]
    failed = sum(1 for r in results if r.outcome == "FAILED")

    if as_json:
        _emit_json({"dry_run": dry_run, "failed": failed, "results": payload_rows})
        if failed > 0:
            raise typer.Exit(code=1)
        return

    if not results:
        console.print("[dim]No due scheduled jobs found (use --dry-run --include-future to simulate upcoming jobs).[/dim]")
        return

    table = Table(title="Dispatch Results")
    table.add_column("Job")
    table.add_column("Channel")
    table.add_column("Target")
    table.add_column("Outcome")
    table.add_column("Steps")
    table.add_column("External / Error")
    for row in payload_rows:
        table.add_row(
            str(row["job_id"])[:8],
            str(row["channel"]),
            str(row["target"]),
            str(row["outcome"]),
            f"{row['completed_steps']}/{row['total_steps']}",
            str(row["url"] or row["external_id"] or row["error"]),
        )
    console.print(table)
    if failed > 0:
        raise typer.Exit(code=1)


@app.command()
def tokens(
    refresh: bool = typer.Option(True, "--refresh/--no-refresh", help="Auto-refresh Threads 60-day tokens when nearing expiry."),
    strict: bool = typer.Option(True, "--strict/--no-strict", help="Exit 1 if any configured endpoint token is expired/revoked."),
    config_path: Path | None = typer.Option(None, "--config", help="Path to channels.json."),
    db_path: Path | None = typer.Option(None, "--db", help="Path to SQLite ledger DB."),
    as_json: bool = typer.Option(False, "--json", help="Output machine-readable JSON."),
) -> None:
    """Verify token health across all configured endpoints and refresh expiring Threads tokens."""
    orch = _build_orchestrator(config_path, db_path, as_json=as_json)
    results = orch.run_token_watchdog(refresh_meta=refresh)

    configured_expired = 0
    rows: list[dict[str, Any]] = []
    for r in results:
        plat_str, ch_key = r.token_key.split(":", 1)
        prof = orch.channels_cfg.get_channel(ch_key)
        is_configured = (
            (plat_str == Platform.YOUTUBE.value and bool(prof.youtube.channelId))
            or (plat_str == Platform.INSTAGRAM.value and bool(prof.meta.instagramAccountId))
            or (plat_str == Platform.FACEBOOK.value and bool(prof.meta.facebookPageId))
            or (plat_str == Platform.THREADS.value and bool(prof.meta.threadsUserId))
        )
        if r.status in ("EXPIRED", "REVOKED") and is_configured:
            configured_expired += 1
        rows.append(
            {
                "token_key": r.token_key,
                "status": r.status,
                "days_remaining": r.days_remaining,
                "configured": is_configured,
                "message": r.message,
            }
        )

    if as_json:
        _emit_json({"configured_expired": configured_expired, "tokens": rows})
        if strict and configured_expired > 0:
            raise typer.Exit(code=1)
        return

    table = Table(title="Token Watchdog")
    table.add_column("Token Key")
    table.add_column("Status")
    table.add_column("Days Left")
    table.add_column("Detail")
    for row in rows:
        days = "-" if row["days_remaining"] is None else str(row["days_remaining"])
        table.add_row(str(row["token_key"]), str(row["status"]), days, str(row["message"]))
    console.print(table)
    if strict and configured_expired > 0:
        raise typer.Exit(code=1)


@app.command()
def status(
    channel: str | None = typer.Option(None, "--channel", help="Channel key filter."),
    job_status: JobStatus | None = typer.Option(None, "--status", help="Job status filter."),
    config_path: Path | None = typer.Option(None, "--config", help="Path to channels.json."),
    db_path: Path | None = typer.Option(None, "--db", help="Path to SQLite ledger DB."),
    as_json: bool = typer.Option(False, "--json", help="Output machine-readable JSON."),
) -> None:
    """Show publishing ledger jobs and remaining daily YouTube API quota."""
    orch = _build_orchestrator(config_path, db_path, as_json=as_json)
    summary = orch.get_status_summary(channel_key=channel, status=job_status)

    if as_json:
        _emit_json(summary)
        return

    q = summary["youtube_quota"]
    jobs: list[dict[str, Any]] = summary["jobs"]
    console.print(
        f"[bold]YouTube PT Daily Quota:[/bold] {q['used']} / {q['cap']} units (remaining {q['remaining']}) | "
        f"[bold]Jobs:[/bold] {len(jobs)}"
    )
    if not jobs:
        return
    table = Table(title="Publishing Ledger")
    table.add_column("Job")
    table.add_column("Episode")
    table.add_column("Channel")
    table.add_column("Target")
    table.add_column("Status")
    table.add_column("Scheduled (UTC / Remote)")
    table.add_column("URL / Error")
    for j in jobs:
        table.add_row(
            j["job_id"][:8],
            j["episode_id"],
            j["channel_key"],
            j["target"],
            j["status"],
            j["remote_publish_at"] or j["scheduled_at"],
            j.get("primary_url") or j.get("last_error_code") or "-",
        )
    console.print(table)


@app.command()
def branding(
    channel: str | None = typer.Option(None, "--channel", help="Sync a single channel key."),
    non_interactive: bool = typer.Option(True, "--non-interactive/--interactive"),
    config_path: Path | None = typer.Option(None, "--config", help="Path to channels.json."),
    as_json: bool = typer.Option(False, "--json", help="Output machine-readable JSON."),
) -> None:
    """Sync YouTube channel descriptions, keywords, and countries from channels.json."""
    try:
        cfg = load_channels_config(config_path)
        keys = [channel] if channel else None
        synced = sync_youtube_channel_branding(cfg, channel_keys=keys, non_interactive=non_interactive)
    except Exception as exc:
        _fail_cli(exc, as_json=as_json, code=1)

    if as_json:
        _emit_json({"synced": synced})
        return
    for row in synced:
        console.print(f"[green]OK[/green] [{row['channelKey']}] {row['title']} ({row['handle']}) -> {row['country']}")


@app.command()
def doctor(
    config_path: Path | None = typer.Option(None, "--config", help="Path to channels.json."),
    db_path: Path | None = typer.Option(None, "--db", help="Path to SQLite ledger DB."),
    as_json: bool = typer.Option(False, "--json", help="Output machine-readable JSON."),
) -> None:
    """Diagnose config schema, SQLite WAL ledger, plugins, and endpoint readiness."""
    orch = _build_orchestrator(config_path, db_path, as_json=as_json)
    summary = orch.get_doctor_summary()
    if as_json:
        _emit_json(summary)
        return

    markets: list[dict[str, Any]] = summary["markets"]
    adapters_list: list[str] = summary["adapters"]
    table = Table(title=f"ChannelCast Doctor (v{__version__} · {len(markets)} Markets)")
    table.add_column("Market")
    table.add_column("YT Enabled / Handle")
    table.add_column("Meta Enabled / Handle")
    table.add_column("FB Page ID")
    table.add_column("IG / Threads Ready")
    for m in markets:
        yt_str = f"ON ({m['youtube_handle']})" if m["youtube_enabled"] else "OFF"
        meta_str = f"ON ({m['meta_handle']})" if m["meta_enabled"] else "OFF"
        fb_str = str(m["facebook_page_id"] or "-")
        ig_th = f"IG={'Y' if m['instagram_ready'] else 'N'} / TH={'Y' if m['threads_ready'] else 'N'}"
        table.add_row(str(m["channel"]).upper(), yt_str, meta_str, fb_str, ig_th)
    console.print(table)
    console.print(
        f"DB: {summary['db_path']} (schema v{summary['schema_version']}) | "
        f"Adapters: {len(adapters_list)} | Failed Jobs: {summary['failed_jobs']}"
    )


# ---------------------------------------------------------------------------
# Day-2 Operational Recovery: inspect, retry, cancel, circuit, mcp
# ---------------------------------------------------------------------------

@app.command()
def inspect(
    job_id: str = typer.Argument(..., help="Full job_id or unique prefix."),
    config_path: Path | None = typer.Option(None, "--config", help="Path to channels.json."),
    db_path: Path | None = typer.Option(None, "--db", help="Path to SQLite ledger DB."),
    as_json: bool = typer.Option(False, "--json", help="Output machine-readable JSON."),
) -> None:
    """Inspect a single publishing job and its step-level checkpoints."""
    orch = _build_orchestrator(config_path, db_path, as_json=as_json)
    try:
        detail = orch.inspect_job(job_id)
    except Exception as exc:
        _fail_cli(exc, as_json=as_json, code=1)

    if as_json:
        _emit_json(detail)
        return

    j = detail["job"]
    console.print(
        f"[bold]Job:[/bold] {j['job_id']} | [bold]Status:[/bold] {j['status']} | "
        f"{j['episode_id']} ({j['channel_key']}/{j['platform']}/{j['target']})"
    )
    if j.get("last_error_message"):
        console.print(f"[red]Last Error ({j.get('last_error_code')}):[/red] {j['last_error_message']}")
    table = Table(title="Execution Steps")
    table.add_column("#")
    table.add_column("Step")
    table.add_column("Status")
    table.add_column("External ID")
    table.add_column("Quota")
    table.add_column("Error")
    for s in detail["steps"]:
        table.add_row(
            str(s["step_order"]),
            s["step_key"],
            s["status"],
            s.get("external_id") or "-",
            str(s.get("quota_cost") or 0),
            s.get("error_message") or "-",
        )
    console.print(table)


@app.command()
def retry(
    job_id: str = typer.Argument(..., help="Full job_id or unique prefix of a FAILED job."),
    scheduled_at: str | None = typer.Option(None, "--at", help="Optional ISO-8601 reschedule time (default: now)."),
    config_path: Path | None = typer.Option(None, "--config", help="Path to channels.json."),
    db_path: Path | None = typer.Option(None, "--db", help="Path to SQLite ledger DB."),
    as_json: bool = typer.Option(False, "--json", help="Output machine-readable JSON."),
) -> None:
    """Re-queue a FAILED job back to SCHEDULED while preserving completed steps."""
    orch = _build_orchestrator(config_path, db_path, as_json=as_json)
    try:
        job = orch.retry_job(job_id, scheduled_at=scheduled_at)
    except Exception as exc:
        _fail_cli(exc, as_json=as_json, code=1)

    if as_json:
        _emit_json({"job": job})
        return
    console.print(f"[green]RE-QUEUED[/green] {job['job_id']} -> SCHEDULED (at {job['scheduled_at']})")


@app.command()
def cancel(
    job_id: str = typer.Argument(..., help="Full job_id or unique prefix to cancel."),
    reason: str = typer.Option("Cancelled by operator", "--reason", help="Audit reason for cancellation."),
    config_path: Path | None = typer.Option(None, "--config", help="Path to channels.json."),
    db_path: Path | None = typer.Option(None, "--db", help="Path to SQLite ledger DB."),
    as_json: bool = typer.Option(False, "--json", help="Output machine-readable JSON."),
) -> None:
    """Cancel an unpublished job (refuses PUBLISHED jobs)."""
    orch = _build_orchestrator(config_path, db_path, as_json=as_json)
    try:
        job = orch.cancel_job(job_id, reason=reason)
    except Exception as exc:
        _fail_cli(exc, as_json=as_json, code=1)

    if as_json:
        _emit_json({"job": job})
        return
    console.print(f"[yellow]CANCELLED[/yellow] {job['job_id']} ({reason})")


@circuit_app.command("status")
def circuit_status(
    config_path: Path | None = typer.Option(None, "--config", help="Path to channels.json."),
    db_path: Path | None = typer.Option(None, "--db", help="Path to SQLite ledger DB."),
    as_json: bool = typer.Option(False, "--json", help="Output machine-readable JSON."),
) -> None:
    """Show circuit breaker states for all tracked endpoints."""
    orch = _build_orchestrator(config_path, db_path, as_json=as_json)
    rows = orch.ledger.list_token_states()
    if as_json:
        _emit_json({"circuits": rows})
        return
    table = Table(title="Endpoint Circuit Breakers")
    table.add_column("Endpoint")
    table.add_column("Token Status")
    table.add_column("Circuit")
    table.add_column("Failures")
    table.add_column("Opened Until (UTC)")
    for r in rows:
        table.add_row(
            r["token_key"],
            r["status"],
            r["circuit_state"],
            str(r["consecutive_failures"]),
            r.get("circuit_opened_until") or "-",
        )
    console.print(table)


@circuit_app.command("open")
def circuit_open(
    channel: str = typer.Argument(..., help="Channel key."),
    platform: Platform = typer.Argument(..., help="Platform: youtube | instagram | facebook | threads."),
    config_path: Path | None = typer.Option(None, "--config", help="Path to channels.json."),
    db_path: Path | None = typer.Option(None, "--db", help="Path to SQLite ledger DB."),
    as_json: bool = typer.Option(False, "--json", help="Output machine-readable JSON."),
) -> None:
    """Manually trip an endpoint circuit breaker (emergency kill-switch)."""
    orch = _build_orchestrator(config_path, db_path, as_json=as_json)
    try:
        state = orch.set_circuit(channel, platform, open_manual=True)
    except Exception as exc:
        _fail_cli(exc, as_json=as_json, code=1)
    if as_json:
        _emit_json({"circuit": state})
        return
    console.print(f"[red]OPEN_MANUAL[/red] {state['token_key']} (manual lock — run 'circuit close' to re-enable)")


@circuit_app.command("close")
def circuit_close(
    channel: str = typer.Argument(..., help="Channel key."),
    platform: Platform = typer.Argument(..., help="Platform: youtube | instagram | facebook | threads."),
    config_path: Path | None = typer.Option(None, "--config", help="Path to channels.json."),
    db_path: Path | None = typer.Option(None, "--db", help="Path to SQLite ledger DB."),
    as_json: bool = typer.Option(False, "--json", help="Output machine-readable JSON."),
) -> None:
    """Reset an endpoint circuit breaker back to CLOSED."""
    orch = _build_orchestrator(config_path, db_path, as_json=as_json)
    try:
        state = orch.set_circuit(channel, platform, open_manual=False)
    except Exception as exc:
        _fail_cli(exc, as_json=as_json, code=1)
    if as_json:
        _emit_json({"circuit": state})
        return
    console.print(f"[green]CLOSED[/green] {state['token_key']}")


@app.command()
def mcp(
    config_path: Path | None = typer.Option(None, "--config", help="Locked channels.json path for the MCP server."),
    db_path: Path | None = typer.Option(None, "--db", help="Locked SQLite ledger DB path for the MCP server."),
    allow_path_override: bool = typer.Option(
        False,
        "--allow-path-override",
        help="Allow MCP tool arguments to override config_path/db_path (disabled by default for safety).",
    ),
) -> None:
    """Run the stdio JSON-RPC 2.0 MCP server for AI agents."""
    server = MCPServer(
        default_config=config_path,
        default_db=db_path,
        allow_path_override=allow_path_override,
    )
    server.serve_stdio()


def main() -> None:
    try:
        app()
    except KeyboardInterrupt:
        err_console.print("\n[yellow]Interrupted by user (SIGINT).[/yellow]")
        raise SystemExit(130) from None


if __name__ == "__main__":
    main()
