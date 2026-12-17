# ChannelCast

**Zero-infra, local-first, idempotent multi-language social publishing CLI & MCP server for creators and AI agents.**

Publish Shorts, Reels, Carousels, Facebook Albums, and Threads chains across global multi-language channels with a single SQLite WAL file—no Redis, no Postgres, no Temporal, no heavy web dashboard.

[한국어 안내 (Korean)](README.ko.md)

---

## Why ChannelCast?

Most open-source social schedulers (such as Postiz or Mixpost) are designed as multi-tenant SaaS web apps requiring Docker stacks (Postgres + Redis + Temporal + Next/NestJS), and rarely solve the hardest failure modes of automated multi-language publishing.

| Capability | ChannelCast | Heavy SaaS Schedulers |
| --- | --- | --- |
| **Runtime Footprint** | Single Python CLI + SQLite WAL (~30 MB RAM) | Docker stack: Postgres + Redis + Queue (2–4 GB+ RAM) |
| **License** | **MIT** | Often AGPL-3.0 / Paid Pro tiers |
| **Step-Level Idempotency** | Atomic SQLite leases + per-step checkpoints (zero duplicate video uploads) | Often job-level only |
| **YouTube Multi-Language** | 16+ language localizations, PT-quota-aware deferred captions, pinned comments | Limited or unsupported |
| **Language Contamination Guard** | Pre-flight script & channel path isolation gates | None |
| **AI Agent Native** | `--json` on every command + built-in stdio **MCP server** + JSON Schema export | Web UI first |
| **Extensibility** | Python `entry_points` plugins (`adapters`, `gates`) | Fork/monolith edits |

---

## Architecture

```mermaid
flowchart LR
    P["Content Producer / AI Agent\n(manifest.json / social-release-v2)"] --> G["Pre-flight Specification Gates\n(Integrity · Script · Identity · Policy · Compliance)"]
    G --> L[("SQLite WAL Ledger\n(5 tables · versioned migrations · atomic leases)")]
    L --> O["ChannelCast Orchestrator\n(Quota · Velocity · Circuit Breakers)"]
    O --> YT["YouTube Shorts Adapter\n(Upload · Localizations · Comment · Captions)"]
    O --> IG["Instagram Adapter\n(Reels · Carousel · 20h Container Recovery)"]
    O --> FB["Facebook Adapter\n(Reels · Multi-Photo Album)"]
    O --> TH["Threads Adapter\n(Single & Multi-Post Chain Resume)"]
    O --> PL["3rd-Party Plugins\n(entry_points: TikTok, X, Bluesky, ...)"]
    CLI["CLI (--json) / Stdio MCP Server / Cron / Dagu"] --> O
```

---

## Quickstart (2 Minutes)

### 1. Install

```bash
pip install "git+https://github.com/replex-me/channelcast.git"
# or with uv
uv tool install "git+https://github.com/replex-me/channelcast.git"
```

### 2. Try an Instant End-to-End Dry-Run (30 Seconds)

```bash
channelcast init --dir ./my-channels --demo
cd ./my-channels
channelcast doctor
channelcast plan --episode episodes/sample-ep01
channelcast dispatch --dry-run --include-future
```

For a full production template (YouTube + Instagram + Facebook + Threads), omit `--demo`:

```bash
channelcast init --dir ./my-channels
```

This creates:
- `config/channels.json` — channel profiles, timezones, daily limits, quota & compliance rules
- `episodes/sample-ep01/manifest.json` — portable `channelcast-manifest-v1` example

### 3. Authenticate & Live Dispatch

```bash
# Interactive YouTube OAuth or Meta/Threads 0600 token storage
channelcast auth login --channel en --platform youtube
channelcast auth login --channel en --platform instagram --token-type system_user
channelcast auth login --channel en --platform threads

# Live publish due jobs (with optional next-day YouTube caption deferral)
channelcast dispatch --non-interactive --defer-captions --limit 10
```

---

## Day-2 Operations & Safety Controls

```bash
channelcast status --json                         # Ledger overview + YouTube PT daily quota
channelcast inspect <job_id_prefix>               # Step-by-step execution & error trace
channelcast retry <job_id_prefix>                 # Re-queue FAILED job (keeps DONE steps intact)
channelcast cancel <job_id_prefix> --reason "..." # Cancel unpublished job (refuses PUBLISHED)
channelcast circuit open en instagram             # Emergency manual kill-switch (OPEN_MANUAL)
channelcast circuit close en instagram            # Re-enable endpoint
channelcast tokens --strict                       # Watchdog + Threads 60-day auto-refresh
channelcast schema manifest > manifest.schema.json
```

---

## Built-in MCP Server for AI Agents

Add ChannelCast directly to Claude Desktop, Cursor, or any MCP-compatible agent:

```json
{
  "mcpServers": {
    "channelcast": {
      "command": "channelcast",
      "args": ["mcp", "--config", "/path/to/config/channels.json", "--db", "/path/to/state.db"]
    }
  }
}
```

- Exposed tools: `channelcast_doctor`, `channelcast_status`, `channelcast_inspect`, `channelcast_plan`, `channelcast_dispatch` (**defaults to `dry_run: true`**), `channelcast_retry`, `channelcast_cancel`, `channelcast_tokens`.
- All logs go strictly to `stderr`; `stdout` carries only clean JSON-RPC 2.0 frames.

---

## Writing a Plugin (v0.1.0)

Override built-in platform adapters or inject custom pre-flight compliance gates without modifying core code by declaring an entry point in your package's `pyproject.toml`:

```toml
[project.entry-points."channelcast.adapters"]
custom_youtube = "my_plugin:create_custom_youtube_adapter"

[project.entry-points."channelcast.gates"]
brand_policy = "my_plugin:create_brand_gate"
```

*(Note: v0.1.0 supports replacing/customizing built-in adapters (`youtube`, `instagram`, `facebook`, `threads`) and adding arbitrary pre-flight gates; dynamic third-party platform enums are planned for v0.2.0.)*

See [CONTRIBUTING.md](CONTRIBUTING.md) for the `PublisherPort` / `PreflightRule` protocol guide.

---

## Security & Privacy

- **Zero telemetry**: Runs 100% locally. No external SaaS relay.
- **Credential hygiene**: Token files are written atomically with `0600` permissions; access tokens & client secrets are redacted from all error messages and logs.
- **Safe retries**: Non-idempotent publishing `POST` calls are never blindly retried on network ambiguity.

See [SECURITY.md](SECURITY.md) for vulnerability reporting and security architecture details.

## License

[MIT](LICENSE)
