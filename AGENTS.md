# MonoTelemetry Python SDK

Read [AGENTS.md](https://github.com/monotelemetry/.github/blob/main/AGENTS.md) and [DESIGN.md](https://github.com/monotelemetry/.github/blob/main/DESIGN.md) from `monotelemetry/.github`. Prefer a local checkout of that repository when available.

## Documentation

- Give each public module, class, function and method a docstring. Include re-exports, callable sinks, context managers and SDK methods inherited from shared bases.
- Include a self-contained `>>>` example in each function and method docstring, including constructors. Show framework callbacks through their public registration APIs. Use deterministic results in doctests.
- With all extras installed, run `uv run --no-sync python scripts/check_docs.py` to check coverage and execute doctests. Run remote integrations through the public integration tests.

## Context and delivery

- Use `ContextVar` for dynamic bindings. Reset each token in `finally` and verify restoration after exceptions and task cancellation.
- Distinguish creating a coroutine or generator from running its body. Keep a decorated coroutine’s scope active while it runs. For generators and async generators, use an explicit scope around iteration.
- Use `_Isolate` around sink calls and `_warn` for diagnostics. Both live in `monotelemetry._core`. Let cancellation, process exit, keyboard interrupts and `RecursionError` propagate. Keep application code outside the delivery exception handler.

## Verification

Use `uv sync --all-extras` to install the SDK and its optional integrations. Run `uv run --no-sync ruff check .`, `uv run --no-sync ruff format --check .` and `uv run --no-sync pytest -q`. Check packaging with `uv build --no-sources`.

See [CI](.github/workflows/ci.yml) for the services and environment variables used in integration tests.
