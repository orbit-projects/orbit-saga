# Development and validation

The capability package has no runtime dependency beyond Python 3.11–3.14. Its tests exercise
bounded immutable state, durable transition sequencing, idempotency, cancellation recovery,
compensation order, compare-and-swap recovery scans, unknown definition revisions, and cooperative
operation timeouts with `InMemorySagaStore`.

The SQL adapter tests use the local SQLite provider. PostgreSQL and MySQL behavior needs a live
provider matrix before publication. Tests do not claim exactly-once effects or prove application
handlers are idempotent.

```bash
python -m pip install -e '.[dev]'
pytest
ruff check src tests
ruff format --check src tests
mypy
python -m pip install --upgrade 'setuptools>=84.1.0'
python -m pip_audit --skip-editable --progress-spinner off
python -m build
```

Keep Core, capability, and provider boundaries intact. Add regression tests for state transitions,
resource ownership, cancellation, and sanitized failures, and update these guides when the public
contract changes.

## Release readiness

Before publication, align the alpha version and release state in `pyproject.toml`, `CHANGELOG.md`,
and release notes. Inspect the wheel and source distribution for the public coordinator/store
contracts, license, typing marker, and dependency metadata. Verify clean installation and the
declared Python 3.11–3.14 support matrix. Keep SQL drivers and provider behavior in separately
installable store adapters.

Review state and recovery changes against the architecture and operations guides. Confirm bounded
input/output JSON, durable transition sequencing, optimistic compare-and-swap recovery selection,
unknown definition revision handling, per-instance operation timeouts, bounded recovery pages, and
reverse-order compensation. Preserve the exact registered definition revision for recovery and
compensation. Check cancellation at every boundary where a side effect can succeed before its
result is checkpointed.

Keep at-least-once effects explicit. Stable step idempotency keys support retry coordination, but
the library cannot make application side effects idempotent or promise exactly-once effects or
distributed ACID transactions. Verify that compensation failures remain recoverable and documented
as `compensation_required`. Review persisted-state fields for secrets and unnecessary personal
data; the release guide must retain database-owned encryption, access control, backup, and retention
responsibilities.

Separate in-memory-store tests, SQLite adapter evidence, hosted CI, and live database validation.
Provider-backed release checks must name database/version and driver, transaction/isolation and
compare-and-swap behavior, concurrent recovery workers, restart windows, and schema migration
procedure. SQLite coverage does not establish PostgreSQL or MySQL behavior. Document migration
compatibility and any unverified provider boundary before publication.
