# Ticket 009: Add pluggable StoreBackend with LMDB and sharded-audit PostgreSQL stores

- **ID**: ticket-009
- **Owner**: agent:antigravity
- **Status**: IN_PROGRESS
- **Workflow state**: EDIT
- **Created**: 2026-11-30

## Goal and scope

Introduce a pluggable `StoreBackend` factory (`open_store`) in `data_gateway`, add an optional high-throughput embedded `LmdbStore` (`lmdb://`, nested child transactions for `handler_savepoint()` + group commit with strict `env.sync(True)`), and add a shared `PostgresStore` (`postgresql://`, `SET LOCAL synchronous_commit` policy + sharded `audit_lanes` removing single-chain `FOR UPDATE` contention).

## Acceptance criteria

- [x] AC-01: `Kernel` and `open_store` accept SQLite paths, `lmdb://<dir>`, and `postgresql://<dsn>` without breaking existing SQLite `Store` behavior.
- [x] AC-02: `LmdbStore` passes full command/query, replay, savepoint rollback, audit hash-chain, and 13-thread concurrent group-commit tests.
- [x] AC-03: `PostgresStore` supports per-transaction `synchronous_commit`, `SAVEPOINT handler` rollback, and sharded `audit_lanes`.

## Tracking boundary

This directory contains the minimal reviewed intent. Optional participant prose
and raw command logs are not required delivery output.

<!-- ticket-radar:start -->
## Ticket Radar

Initial planned-scope estimate; advisory only, not execution or merge approval.

| Measure | Initial assessment |
| --- | --- |
| Impact score | 60/100 |
| Complexity | L |
| Estimated effort | 63 min |
| Planning budget | 30 min |
| Split recommended | yes |

Diagnostics: RADAR-ACCEPTANCE-MISSING, RADAR-BUDGET-EXCEEDED.
<!-- ticket-radar:end -->
