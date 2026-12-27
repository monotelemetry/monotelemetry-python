# MonoTelemetry Python SDK

Read [AGENTS.md](https://github.com/monotelemetry/.github/blob/main/AGENTS.md) and [DESIGN.md](https://github.com/monotelemetry/.github/blob/main/DESIGN.md) from `monotelemetry/.github`. Prefer a local checkout of that repository when available. The shared SDK contracts cover field precedence, propagation and delivery failures.

## Delivery diagnostics

Keep `event`, `flush` and `close` returning `None` on delivery failure. Use `_Isolate` around sink calls and `_warn` from `monotelemetry._core` for diagnostics.

## Verification

Use `uv sync --all-extras` to install the SDK and its optional integrations. Run `uv run --no-sync ruff check .`, `uv run --no-sync ruff format --check .` and `uv run --no-sync pytest -q`. Check packaging with `uv build --no-sources`.

See [CI](.github/workflows/ci.yml) for the services and environment variables used in integration tests.
