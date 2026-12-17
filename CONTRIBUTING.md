# Contributing to ChannelCast

Thank you for your interest in contributing! ChannelCast is built around **SOLID, KISS, YAGNI, and DRY** principles.

## Development Setup

```bash
git clone https://github.com/replex-me/channelcast.git
cd channelcast
uv venv --python 3.12
uv pip install -e ".[dev]"
```

## Quality Checks (Required Before PR)

```bash
ruff check src tests
mypy src
pytest --cov=channelcast
```

## Adding a Custom Adapter or Gate Plugin (v0.1.0)

You do not need to modify core code to override a built-in platform adapter (`youtube`, `instagram`, `facebook`, `threads`) or add custom pre-flight compliance gates:

1. Implement `PublisherPort` from `channelcast.adapters.base` (or `PreflightRule` from `channelcast.gates`):
   - `platform`, `supported_targets`
   - `estimate_quota(...)`
   - `plan_steps(...)`
   - `prepare_for_retry(...)`
   - `execute_step(...)` (return `StepOutcome(is_primary=True, ...)` only on the final publish step!)
2. Register a factory in your package's `pyproject.toml`:
   ```toml
   [project.entry-points."channelcast.adapters"]
   custom_youtube = "my_package.adapter:create_adapter"

   [project.entry-points."channelcast.gates"]
   brand_policy = "my_package.gate:create_gate"
   ```
3. Verify discovery via `channelcast doctor --json`.

## Pull Request Checklist

- [ ] No hardcoded brand names, channel IDs, personal paths, or secrets
- [ ] All SQLite schema changes include an idempotent `PRAGMA user_version` migration
- [ ] Non-idempotent publishing `POST` calls are never blindly retried
- [ ] Regression tests added in `tests/`
- [ ] `ruff check`, `mypy`, and `pytest` pass with 0 warnings
