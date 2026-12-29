# Changelog

Notable changes to `orbit-saga` are recorded here.

## Unreleased

- Replace workspace-root install commands with package-source setup guidance.
- Report compensation retries that remain incomplete as failed recovery work.
- Initial release notes for durable saga coordination, reverse-order compensation, bounded recovery
  scans, stable idempotency keys, and optimistic compare-and-swap state transitions.
- Documented delivery as at least once. Side effects must be idempotent; exactly-once execution and
  distributed ACID transactions are not provided.
- Documented the supported Python 3.11–3.14 range.
