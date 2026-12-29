# Ticket 012: Add read-only DockURI v1 catalog and live conformance tests for Data Gateway

- **ID**: ticket-012
- **Owner**: agent:antigravity
- **Status**: IN_PROGRESS
- **Workflow state**: EDIT
- **Created**: 2026-12-29

## Goal and scope

Expose a closed, non-authoritative DockURI v1 read-only catalog at
`data_gateway/dockuri.json` for four self-contained pure/read helpers in
`data_gateway/upstream.py`, `data_gateway/kernel.py`, and `data_gateway/mcp.py`,
verified by a zero-skip stdlib conformance suite at `tests/test_dockuri_manifest.py`.

Out of scope:
- Granting execution, review, merge, or approval authority.
- Modifying existing Data Gateway runtime behavior or adding dependencies.
- Modifying files managed by `wellmanifest/new-project`.

## Acceptance criteria

- [x] AC-01: `PYTHONDONTWRITEBYTECODE=1 python3 -m pytest tests/test_dockuri_manifest.py tests/test_error_catalog_registry_dsl.py -v` passes with 0 skipped tests.
- [x] AC-02: `./project/governance-check.sh` reports `GOV-PASS`.
- [x] AC-03: `wellman check --json` passes and native CoTutorial `fleet-check` produces a verified receipt.

## Tracking boundary

This directory contains the minimal reviewed intent. Optional participant prose
and raw command logs are not required delivery output.
