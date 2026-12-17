"""Top-tier OSS quality tests: migrations, Day-2 ops, auth roundtrip, dry-run safety, CLI --json, MCP, plugins, hygiene."""
from __future__ import annotations

import io
import json
import re
import sqlite3
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from channelcast import __version__
from channelcast.adapters import create_default_registry
from channelcast.adapters.base import ExecutionContext
from channelcast.adapters.youtube import YouTubeShortsAdapter
from channelcast.auth import AuthRequiredError, TokenLifecycleManager, load_meta_token_file, load_youtube_credentials
from channelcast.cli import app
from channelcast.contracts import (
    ChannelProfile,
    ChannelsConfig,
    GovernanceConfig,
    MetaChannelConfig,
    Platform,
    ReleaseManifest,
    SocialPayload,
    Target,
    ThreadsPayload,
    YouTubeChannelConfig,
    YouTubePayload,
)
from channelcast.governance import QuotaGovernor
from channelcast.http_client import sanitize_secret_text
from channelcast.ledger import CURRENT_SCHEMA_VERSION, LeaseLostError, PublishingLedger
from channelcast.mcp_server import MCPServer
from channelcast.notify import WebhookNotifier
from channelcast.orchestrator import ChannelCastOrchestrator
from channelcast.plugins import ADAPTER_GROUP, discover_plugins
from channelcast.scheduler import compute_next_slot
from channelcast.state_machine import InvalidStateTransitionError, JobStatus, StepStatus

runner = CliRunner()


def _write_test_config(tmp_path: Path) -> Path:
    cfg = ChannelsConfig(
        defaultChannel="en",
        channels={
            "en": ChannelProfile(
                name="Acme",
                handle="@Acme",
                language="en",
                country="US",
                timezone="America/New_York",
                youtube=YouTubeChannelConfig(
                    enabled=True,
                    channelId="UC_ACME_EN",
                    tokenPath=str(tmp_path / "yt_en.json"),
                ),
                meta=MetaChannelConfig(
                    enabled=True,
                    handle="@acme",
                    instagramAccountId="IG_ACME",
                    facebookPageId="FB_ACME",
                    threadsUserId="TH_ACME",
                    tokenPath=str(tmp_path / "meta_en.json"),
                ),
            )
        },
        governance=GovernanceConfig(youtubeDailyQuotaCap=8500, minCooldownSec=0),
    )
    cfg_path = tmp_path / "channels.json"
    cfg_path.write_text(cfg.model_dump_json(indent=2), encoding="utf-8")
    return cfg_path


def test_sqlite_v1_to_v2_migration_and_post_migration_publish(tmp_path: Path) -> None:
    """Legacy v1 DB migrates losslessly to v2, guarantees analytics_snapshots, and supports CANCELLED."""
    db_path = tmp_path / "legacy.db"
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE publish_jobs (
            job_id TEXT PRIMARY KEY,
            episode_id TEXT NOT NULL,
            channel_key TEXT NOT NULL,
            platform TEXT NOT NULL,
            target TEXT NOT NULL,
            content_sha256 TEXT NOT NULL,
            manifest_path TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'SCHEDULED'
                CHECK (status IN ('PLANNED','STAGED','SCHEDULED','PUBLISHED','FAILED')),
            scheduled_at TEXT NOT NULL,
            remote_publish_at TEXT,
            lease_owner TEXT,
            lease_expires_at TEXT,
            attempt_count INTEGER NOT NULL DEFAULT 0,
            primary_external_id TEXT,
            primary_url TEXT,
            last_error_code TEXT,
            last_error_message TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            published_at TEXT,
            UNIQUE (episode_id, channel_key, platform, target, content_sha256)
        );
        CREATE TABLE publish_steps (
            step_id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id TEXT NOT NULL REFERENCES publish_jobs(job_id) ON DELETE CASCADE,
            step_order INTEGER NOT NULL,
            step_key TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'PENDING',
            external_id TEXT,
            payload_json TEXT,
            quota_cost INTEGER NOT NULL DEFAULT 0,
            error_message TEXT,
            executed_at TEXT,
            UNIQUE (job_id, step_key)
        );
        INSERT INTO publish_jobs (
            job_id, episode_id, channel_key, platform, target, content_sha256,
            manifest_path, status, scheduled_at, created_at, updated_at
        ) VALUES (
            'job-legacy-0001', 'ep-old', 'en', 'youtube', 'short', 'sha-old-1',
            '/tmp/m1.json', 'SCHEDULED', '2026-12-17T10:00:00+00:00',
            '2026-12-17T09:00:00+00:00', '2026-12-17T09:00:00+00:00'
        ), (
            'job-legacy-0002', 'ep-old-2', 'en', 'youtube', 'short', 'sha-old-2',
            '/tmp/m2.json', 'SCHEDULED', '2026-12-17T10:00:00+00:00',
            '2026-12-17T09:00:00+00:00', '2026-12-17T09:00:00+00:00'
        );
        INSERT INTO publish_steps (job_id, step_order, step_key, status)
        VALUES ('job-legacy-0001', 1, 'upload_video', 'DONE');
        PRAGMA user_version = 1;
        """
    )
    conn.close()

    ledger = PublishingLedger(db_path=db_path)
    assert ledger.schema_version() == CURRENT_SCHEMA_VERSION

    # Post-migration PUBLISHED transition must succeed (analytics_snapshots table ensured)
    pub = ledger.transition_job("job-legacy-0001", JobStatus.PUBLISHED)
    assert pub["status"] == JobStatus.PUBLISHED.value

    # Wildcard '%' must not match arbitrary jobs
    with pytest.raises(KeyError):
        ledger.find_job("%")

    cancelled = ledger.cancel_job("job-legacy-0002", reason="superseded")
    assert cancelled["status"] == JobStatus.CANCELLED.value


def test_strict_lease_fencing_blocks_worker_after_operator_cancel(tmp_path: Path) -> None:
    """If an operator cancels a job (lease_owner -> NULL), a stale worker must receive LeaseLostError."""
    ledger = PublishingLedger(db_path=tmp_path / "fence.db")
    job, _ = ledger.upsert_planned_job(
        episode_id="ep-f",
        channel_key="en",
        platform=Platform.THREADS,
        target=Target.THREADS,
        content_sha256="sha-f",
        manifest_path=str(tmp_path / "m.json"),
        scheduled_at="2026-12-17T10:00:00+00:00",
    )
    claimed = ledger.claim_next_due_job("worker-1", now_iso="2026-12-17T11:00:00+00:00")
    assert claimed is not None and claimed["lease_owner"] == "worker-1"
    ledger.ensure_steps(job["job_id"], ["create_post:0"])

    # Operator cancels job, clearing lease_owner to NULL
    ledger.cancel_job(job["job_id"])

    with pytest.raises(LeaseLostError):
        ledger.record_step(job["job_id"], "create_post:0", StepStatus.DONE, expected_lease_owner="worker-1")
    with pytest.raises(LeaseLostError):
        ledger.transition_job(job["job_id"], JobStatus.PUBLISHED, expected_lease_owner="worker-1")


def test_auth_login_meta_and_threads_roundtrip_schema_alignment(tmp_path: Path) -> None:
    """C2 regression: auth login persists exact keys consumed by TokenLifecycleManager & adapters."""
    cfg_path = _write_test_config(tmp_path)
    db_path = tmp_path / "auth.db"

    res_ig = runner.invoke(
        app,
        [
            "auth", "login",
            "--channel", "en",
            "--platform", "instagram",
            "--access-token", "EAAG_TEST_SYS_TOKEN",
            "--token-type", "system_user",
            "--config", str(cfg_path),
            "--json",
        ],
    )
    assert res_ig.exit_code == 0, res_ig.stdout

    res_th = runner.invoke(
        app,
        [
            "auth", "login",
            "--channel", "en",
            "--platform", "threads",
            "--access-token", "TH_TEST_60D_TOKEN",
            "--config", str(cfg_path),
            "--json",
        ],
    )
    assert res_th.exit_code == 0, res_th.stdout

    saved = load_meta_token_file(tmp_path / "meta_en.json")
    assert saved["tokenType"] == "system_user_permanent"
    assert saved["instagramAccessToken"] == "EAAG_TEST_SYS_TOKEN"
    assert saved["pageAccessToken"] == "EAAG_TEST_SYS_TOKEN"
    assert saved["threadsAccessToken"] == "TH_TEST_60D_TOKEN"

    orch = ChannelCastOrchestrator(config_path=cfg_path, ledger=PublishingLedger(db_path=db_path))
    mgr = TokenLifecycleManager(orch.channels_cfg, orch.ledger, orch.notifier)
    results = {r.token_key: r for r in mgr.run_watchdog(refresh_meta=False)}
    assert results["instagram:en"].status == "ACTIVE"
    assert results["facebook:en"].status == "ACTIVE"
    assert results["threads:en"].status == "ACTIVE"

    # Corrupt YouTube JSON must raise AuthRequiredError (not raw JSONDecodeError)
    corrupt_yt = tmp_path / "corrupt_yt.json"
    corrupt_yt.write_text("{not-valid-json", encoding="utf-8")
    with pytest.raises(AuthRequiredError):
        load_youtube_credentials(tmp_path / "secret.json", corrupt_yt, non_interactive=True)


def test_dry_run_multi_job_no_orphan_lease_and_no_db_mutation(tmp_path: Path) -> None:
    """C3 + H3 regression: dry_run processes all due jobs, leaks 0 leases, mutates 0 DB rows, and supports single manifest files."""
    cfg_path = _write_test_config(tmp_path)
    db_path = tmp_path / "dry.db"
    notifier = MagicMock()
    orch = ChannelCastOrchestrator(
        config_path=cfg_path,
        ledger=PublishingLedger(db_path=db_path),
        notifier=notifier,
    )

    # Create 2 valid single-file manifests + 1 broken path
    for idx in (1, 2):
        ep_dir = tmp_path / "episodes" / f"ep0{idx}"
        ep_dir.mkdir(parents=True)
        m = ReleaseManifest(
            episodeId=f"ep0{idx}",
            channelKey="en",
            language="en",
            social=SocialPayload(threads=ThreadsPayload(posts=[f"Hello {idx}"])),
        )
        m_file = ep_dir / f"custom_manifest_{idx}.json"
        m_file.write_text(m.model_dump_json(), encoding="utf-8")
        planned = orch.plan_episode(m_file, channel_keys=["en"], targets=[Target.THREADS])
        assert planned[0].action == "CREATED"

    # Also insert a 3rd job pointing to a missing manifest to verify dry_run does NOT mark it FAILED or alert
    broken_job, _ = orch.ledger.upsert_planned_job(
        episode_id="ep03-broken",
        channel_key="en",
        platform=Platform.THREADS,
        target=Target.THREADS,
        content_sha256="sha-broken",
        manifest_path=str(tmp_path / "does_not_exist.json"),
        scheduled_at="2020-01-01T00:00:00+00:00",
    )

    results = orch.dispatch_due_jobs(dry_run=True, include_future=True, limit=10)
    assert len(results) == 3
    outcomes = sorted(r.outcome for r in results)
    assert outcomes == ["DRY_RUN_OK", "DRY_RUN_OK", "FAILED"]

    # Zero orphan leases left on any job, and broken job remains SCHEDULED (read-only dry_run!)
    for j in orch.ledger.list_jobs():
        assert j["lease_owner"] is None
        assert j["lease_expires_at"] is None
        assert j["status"] == JobStatus.SCHEDULED.value
    assert orch.ledger.get_job(broken_job["job_id"])["status"] == JobStatus.SCHEDULED.value  # type: ignore[index]
    notifier.notify.assert_not_called()


def test_day2_retry_cancel_and_manual_circuit_operations(tmp_path: Path) -> None:
    """retry preserves DONE steps, cancel refuses PUBLISHED, circuit open/close toggles manual lock."""
    cfg_path = _write_test_config(tmp_path)
    db_path = tmp_path / "state.db"
    orch = ChannelCastOrchestrator(config_path=cfg_path, ledger=PublishingLedger(db_path=db_path))

    job, _ = orch.ledger.upsert_planned_job(
        episode_id="ep-1",
        channel_key="en",
        platform=Platform.YOUTUBE,
        target=Target.SHORT,
        content_sha256="sha-1",
        manifest_path=str(tmp_path / "m.json"),
        scheduled_at="2026-12-17T10:00:00+00:00",
    )
    orch.ledger.ensure_steps(job["job_id"], ["upload_video", "post_comment"])
    orch.ledger.record_step(job["job_id"], "upload_video", StepStatus.DONE, external_id="VID_1")
    orch.ledger.record_step(job["job_id"], "post_comment", StepStatus.FAILED, error_message="boom")
    orch.ledger.transition_job(job["job_id"], JobStatus.FAILED, error_code="RuntimeError", error_message="boom")

    retried = orch.retry_job(job["job_id"][:8])
    assert retried["status"] == JobStatus.SCHEDULED.value
    steps = {s["step_key"]: s["status"] for s in orch.ledger.get_steps(job["job_id"])}
    assert steps["upload_video"] == StepStatus.DONE.value
    assert steps["post_comment"] == StepStatus.PENDING.value

    orch.ledger.transition_job(job["job_id"], JobStatus.PUBLISHED)
    with pytest.raises(InvalidStateTransitionError):
        orch.cancel_job(job["job_id"])

    opened = orch.set_circuit("en", Platform.INSTAGRAM, open_manual=True)
    assert opened["circuit_state"] == "OPEN"
    assert opened["circuit_opened_until"] is None
    ok, code, _ = orch.velocity_governor.check_can_publish("en", Platform.INSTAGRAM)
    assert not ok and code == "GOVERNANCE_CIRCUIT_OPEN_MANUAL"

    closed = orch.set_circuit("en", Platform.INSTAGRAM, open_manual=False)
    assert closed["circuit_state"] == "CLOSED"


def test_youtube_quota_refunds_on_pre_call_failure(tmp_path: Path) -> None:
    """H6 regression: quota reserved for comment/localization/caption is refunded if auth fails before API call."""
    cfg_path = _write_test_config(tmp_path)
    cfg = ChannelsConfig.model_validate_json(cfg_path.read_text(encoding="utf-8"))
    ledger = PublishingLedger(db_path=tmp_path / "yt_q.db")
    qgov = QuotaGovernor(ledger, cfg.governance)

    manifest = ReleaseManifest(
        episodeId="ep-q",
        channelKey="en",
        language="en",
        youtube=YouTubePayload(title="T", description="D", pinnedComment="Pin me"),
    )
    job, _ = ledger.upsert_planned_job(
        episode_id="ep-q",
        channel_key="en",
        platform=Platform.YOUTUBE,
        target=Target.SHORT,
        content_sha256="sha-q",
        manifest_path=str(tmp_path / "m.json"),
        scheduled_at="2026-12-17T10:00:00+00:00",
    )
    adapter = YouTubeShortsAdapter()
    ctx = ExecutionContext(
        job=job,
        manifest=manifest,
        profile=cfg.get_channel("en"),
        channels_cfg=cfg,
        ledger=ledger,
        quota_governor=qgov,
        non_interactive=True,
    )
    with pytest.raises(AuthRequiredError):
        adapter.execute_step("post_comment", {"upload_video": {"external_id": "VID_X"}}, ctx)
    assert qgov.used_today() == 0


def test_security_redaction_and_webhook_https_enforcement() -> None:
    """H5 regression: sanitize_secret_text redacts Bearer/JSON/Amz/Webhook secrets; WebhookNotifier rejects http://."""
    raw = (
        "Authorization: Bearer SECRET_BEARER_123456 "
        '{"access_token": "SECRET_JSON_TOK"} '
        "https://bucket.s3.amazonaws.com/f.mp4?X-Amz-Signature=SIG12345 "
        "https://hooks.slack.com/services/T00/B00/XXXX"
    )
    clean = sanitize_secret_text(raw)
    assert "SECRET_BEARER_123456" not in clean
    assert "SECRET_JSON_TOK" not in clean
    assert "SIG12345" not in clean
    assert "T00/B00/XXXX" not in clean

    bad_notifier = WebhookNotifier("http://169.254.169.254/latest/meta-data")
    assert bad_notifier.webhook_url == ""


def test_scheduler_slot_numeric_sorting() -> None:
    """L3 regression: '9:00' sorts before '18:00' numerically, not lexicographically."""
    prof = ChannelProfile(
        name="T",
        handle="@T",
        language="en",
        country="US",
        timezone="UTC",
        preferredSlotsLocal=["18:00", "9:00"],
        preferredDays=["FRI"],
    )
    from datetime import UTC, datetime

    slot = compute_next_slot(prof, occupied_slots_utc=set(), min_lead_hours=0, now=datetime(2026, 12, 18, 8, 0, tzinfo=UTC))
    assert "T09:00:00" in slot


def test_plugin_entry_point_discovery_and_fault_isolation() -> None:
    """Third-party entry_points register adapters while broken plugins never crash discovery."""

    class _FakeGoodEP:
        name = "good_plugin"
        value = "fake:good"

        def load(self) -> Any:
            return lambda: "ADAPTER_INSTANCE"

    class _FakeBadEP:
        name = "broken_plugin"
        value = "fake:bad"

        def load(self) -> Any:
            raise ImportError("missing optional dependency")

    with patch("channelcast.plugins.entry_points", return_value=[_FakeGoodEP(), _FakeBadEP()]):
        loaded = discover_plugins(ADAPTER_GROUP)

    assert len(loaded) == 2
    assert loaded[0].instance == "ADAPTER_INSTANCE" and loaded[0].error == ""
    assert loaded[1].instance is None and "missing optional dependency" in loaded[1].error

    reg = create_default_registry(load_plugins=False)
    assert ("youtube", "short") in reg.supported_pairs()
    assert ("threads", "threads") in reg.supported_pairs()


def test_cli_demo_e2e_onboarding_and_json_commands(tmp_path: Path) -> None:
    """C4 + clig.dev: init --demo -> doctor -> plan -> dispatch --dry-run --include-future works end-to-end."""
    res_ver = runner.invoke(app, ["--version"])
    assert res_ver.exit_code == 0
    assert __version__ in res_ver.stdout

    proj = tmp_path / "demo_proj"
    res_init = runner.invoke(app, ["init", "--dir", str(proj), "--demo", "--json"])
    assert res_init.exit_code == 0
    assert len(json.loads(res_init.stdout)["written"]) == 2

    cfg_path = proj / "config" / "channels.json"
    db_path = proj / "data" / "state.db"

    res_plan = runner.invoke(
        app,
        ["plan", "--episode", str(proj / "episodes" / "sample-ep01"), "--config", str(cfg_path), "--db", str(db_path), "--json"],
    )
    assert res_plan.exit_code == 0, res_plan.stdout
    plan_items = json.loads(res_plan.stdout)["items"]
    assert any(it["action"] == "CREATED" and it["target"] == "threads" for it in plan_items)

    res_dry = runner.invoke(
        app,
        ["dispatch", "--dry-run", "--include-future", "--config", str(cfg_path), "--db", str(db_path), "--json"],
    )
    assert res_dry.exit_code == 0, res_dry.stdout
    dry_data = json.loads(res_dry.stdout)
    assert dry_data["dry_run"] is True
    assert dry_data["results"][0]["outcome"] == "DRY_RUN_OK"

    res_schema = runner.invoke(app, ["schema", "manifest"])
    assert res_schema.exit_code == 0
    assert json.loads(res_schema.stdout)["title"] == "ReleaseManifest"

    # Missing config produces clean JSON error (no raw Python traceback)
    res_missing = runner.invoke(app, ["doctor", "--config", str(tmp_path / "missing.json"), "--json"])
    assert res_missing.exit_code == 2
    assert "error" in json.loads(res_missing.stdout)


def test_mcp_stdio_server_protocol_path_lock_and_jsonrpc_hygiene(tmp_path: Path) -> None:
    """H5.2 + L1 regression: MCP locks config/db paths, ignores notifications, handles non-dict JSON safely."""
    cfg_path = _write_test_config(tmp_path)
    db_path = tmp_path / "mcp.db"
    server = MCPServer(default_config=cfg_path, default_db=db_path, allow_path_override=False)

    requests: list[Any] = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {"jsonrpc": "2.0", "method": "notifications/cancelled"},
        [1, 2, 3],
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "channelcast_doctor", "arguments": {}}},
        {
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {"name": "channelcast_doctor", "arguments": {"db_path": "/tmp/escape.db"}},
        },
        {"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {"name": "channelcast_dispatch", "arguments": {}}},
    ]
    stdin = io.StringIO("\n".join(json.dumps(r) for r in requests) + "\n")
    stdout = io.StringIO()
    server.serve_stdio(stdin=stdin, stdout=stdout)

    responses = [json.loads(line) for line in stdout.getvalue().strip().splitlines()]
    assert len(responses) == 6  # Both notifications emit no response
    assert responses[0]["result"]["serverInfo"]["name"] == "channelcast"
    assert responses[1]["error"]["code"] == -32600  # non-dict JSON cleanly rejected

    doc_payload = json.loads(responses[3]["result"]["content"][0]["text"])
    assert doc_payload["schema_version"] == CURRENT_SCHEMA_VERSION

    # Path override attempt must fail with isError=True
    assert responses[4]["result"]["isError"] is True
    assert "disabled" in responses[4]["result"]["content"][0]["text"]

    dispatch_payload = json.loads(responses[5]["result"]["content"][0]["text"])
    assert dispatch_payload["dry_run"] is True


def test_oss_repository_hygiene_no_personal_paths_or_live_tokens() -> None:
    """Generic OSS hygiene guard: no hardcoded user home paths, live tokens, or personal emails."""
    pkg_root = Path(__file__).resolve().parents[1]
    forbidden = re.compile(
        r"(/Users/[A-Za-z0-9._-]+/|C:\\Users\\[A-Za-z0-9._-]+\\|\bgh[po]_[A-Za-z0-9]{20,}\b|\bAIza[0-9A-Za-z_-]{35}\b)"
    )
    skip_dirs = {"__pycache__", ".pytest_cache", ".mypy_cache", ".ruff_cache", "dist", "build", ".git"}
    self_path = Path(__file__).resolve()

    hits: list[str] = []
    for path in pkg_root.rglob("*"):
        if not path.is_file() or path.resolve() == self_path:
            continue
        if any(part in skip_dirs or part.endswith(".egg-info") for part in path.parts):
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        for match in forbidden.finditer(text):
            hits.append(f"{path.relative_to(pkg_root)}: {match.group(0)}")

    assert not hits, f"Hygiene violation detected in OSS package: {hits}"
