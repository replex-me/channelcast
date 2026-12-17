# Security Policy

## Supported Versions

| Version | Supported |
| --- | --- |
| `0.1.x` | Yes |

## Reporting a Vulnerability

Please **do not** report security vulnerabilities through public GitHub issues.

Instead, report them privately via GitHub Security Advisories ("Report a vulnerability" in the repository's **Security** tab) with:
- A clear description of the issue and affected component (`auth`, `http_client`, `contracts`, `mcp_server`, etc.)
- Steps to reproduce or a minimal proof of concept
- Any suggested mitigation

We aim to acknowledge reports within 72 hours and provide a fix timeline promptly.

## Security Model & Guarantees

1. **Local-First, Zero Telemetry**: ChannelCast makes outbound network requests *only* to explicitly configured publishing APIs (YouTube Data API, Meta Graph API, Threads Graph API), your configured S3/R2 bucket, and your optional `CHANNELCAST_ALERT_WEBHOOK_URL`.
2. **Credential Storage Hygiene**:
   - Token files are written atomically via temporary files + `os.replace()` with restrictive `0600` POSIX permissions.
   - `access_token`, `client_secret`, and `fb_exchange_token` values are stripped from error messages and structured logs via `sanitize_secret_text()`.
   - Headless execution (`--non-interactive`, default) refuses interactive OAuth prompts to avoid hanging unattended schedulers.
3. **Path Traversal & Tamper Resistance**:
   - Sealed release bundles (`social-release-v2`) reject symlinks, directory traversal (`..`), size mismatches, and SHA-256 hash mismatches before any upload begins.
4. **Safe AI Agent Defaults**:
   - The stdio MCP server tool `channelcast_dispatch` defaults to `dry_run: true` and requires explicit `dry_run: false` for live external API calls.
