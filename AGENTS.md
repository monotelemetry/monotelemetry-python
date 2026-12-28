# MonoTelemetry Python SDK

Read [AGENTS.md](https://github.com/monotelemetry/.github/blob/main/AGENTS.md) and [DESIGN.md](https://github.com/monotelemetry/.github/blob/main/DESIGN.md) from `monotelemetry/.github`. Prefer a local checkout of that repository when available.

## Documentation

- Keep the [README](README.md) runnable from a fresh project. Show installation, two related events, how to verify terminal output, a task boundary, sink selection and shutdown. Link to the SDK guide for integrations.
- Use the same upload and indexing example as the other SDKs and the website. Show an explicit sink, identify fields shared across events and explain when the language captures context.
- Document caller-visible behavior at the public API. Include required imports, setup and cleanup in examples. Use only public entry points. Keep examples offline and make any required external client explicit.
- Give each public module, class, function and method a docstring. Include re-exports, callable sinks, context managers and SDK methods inherited from shared bases.
- Include a self-contained `>>>` example in each function and method docstring, including constructors. Show framework callbacks through their public registration APIs. Use deterministic results in doctests.
- With all extras installed, run `uv run --no-sync python scripts/check_docs.py` to check coverage and execute doctests. Run remote integrations through the public integration tests.

## Delivery diagnostics

Use `_Isolate` around sink calls and `_warn` for diagnostics. Both live in `monotelemetry._core`.

## Verification

Use `uv sync --all-extras` to install the SDK and its optional integrations. Run `uv run --no-sync ruff check .`, `uv run --no-sync ruff format --check .` and `uv run --no-sync pytest -q`. Check packaging with `uv build --no-sources`.

See [CI](.github/workflows/ci.yml) for the services and environment variables used in integration tests.
