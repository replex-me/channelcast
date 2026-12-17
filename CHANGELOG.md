# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-17

### Added
- Zero-infra SQLite WAL 5-table publishing ledger with `PRAGMA user_version` schema migrations (`v2`), atomic job leases, and lease fencing.
- Multi-platform idempotent adapters: YouTube Shorts (16-language localizations, PT-quota-aware deferred captions, pinned comments, branding sync), Instagram (Reels & Carousel with 20h container expiry recovery), Facebook (Reels & multi-photo albums), and Threads (single & multi-post chain resume).
- Declarative pre-flight gate chain (`ContractIntegrity`, `LanguageScript`, `ChannelIdentity`, `PlatformPolicy`, `AffiliateCompliance`, `Governance`).
- Quota, velocity, and circuit-breaker governors (`OPEN_MANUAL` kill-switch support).
- `clig.dev`-compliant CLI with `--json` output, `--version`, `init`, `auth login`, `plan`, `dispatch`, `tokens`, `status`, `branding`, `doctor`, `inspect`, `retry`, `cancel`, `circuit`, `schema`, and `mcp`.
- Zero-dependency stdio JSON-RPC 2.0 MCP server (`channelcast mcp`) with safe `dry_run: true` defaults.
- Python `entry_points` plugin discovery for third-party adapters and pre-flight gates.
