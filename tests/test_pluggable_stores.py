"""Conformance, rollback, group-commit, and sharded-audit tests for pluggable StoreBackend implementations."""
from __future__ import annotations

import base64
import json
import re
import tempfile
import threading
import unittest
import uuid
from pathlib import Path

from data_gateway.kernel import Kernel
from data_gateway.pg_store import PostgresStore
from data_gateway.store import Store, open_store

try:
    import lmdb  # noqa: F401
    HAS_LMDB = True
except ImportError:
    HAS_LMDB = False

NS = uuid.UUID("1b3f3c4e-7d1a-4c55-9e1f-3a2b1c0d9e8f")


def publish_line(i, *, key=None, content=b"hello"):
    body = {
        "contentBase64": base64.b64encode(content).decode(),
        "idempotencyKey": key or f"key-{i}",
        "mediaType": "text/plain; charset=utf-8",
        "requestId": str(uuid.uuid5(NS, f"req-{i}")),
    }
    return "resource.publish: process://data-gateway/resource.publish/v2 " + json.dumps(
        body, sort_keys=True, separators=(",", ":")
    )


def read_line(i, urn):
    return f"resource.read: {urn} " + json.dumps(
        {"consistency": "strong", "requestId": str(uuid.uuid5(NS, f"read-{i}"))},
        sort_keys=True,
        separators=(",", ":"),
    )


def audit_chain_ok(jsonl_bytes):
    previous = "0" * 64
    lines = jsonl_bytes.splitlines()
    for index, raw in enumerate(lines, start=1):
        rec = json.loads(raw)
        if rec["sequence"] != index or rec["previousHash"] != previous:
            return False
        previous = rec["eventHash"]
    return bool(lines)


class _FakePgCursor:
    def __init__(self, conn):
        self.conn = conn
        self._rows = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, sql, params=None):
        norm = " ".join(sql.split())
        self.conn.statements.append((norm, params))
        self._rows = []
        if norm == "BEGIN":
            self.conn.snapshot = self.conn.clone_state()
        elif norm == "COMMIT":
            self.conn.snapshot = None
            self.conn.savepoint = None
        elif norm == "ROLLBACK":
            if self.conn.snapshot is not None:
                self.conn.restore_state(self.conn.snapshot)
                self.conn.snapshot = None
        elif norm == "SAVEPOINT handler":
            self.conn.savepoint = self.conn.clone_state()
        elif norm == "ROLLBACK TO SAVEPOINT handler":
            if self.conn.savepoint is not None:
                self.conn.restore_state(self.conn.savepoint)
        elif norm == "RELEASE SAVEPOINT handler":
            self.conn.savepoint = None
        elif norm.startswith("INSERT INTO events"):
            ev_urn, s_urn, ver, ev_hash, raw = params
            if ev_urn in self.conn.events_by_urn or (s_urn, ver) in self.conn.events_by_stream:
                raise RuntimeError("unique_violation")
            self.conn.events.append((ev_urn, s_urn, ver, ev_hash, bytes(raw)))
            self.conn.events_by_urn.add(ev_urn)
            self.conn.events_by_stream[(s_urn, ver)] = (ver, ev_hash)
        elif norm.startswith("SELECT version, hash FROM events"):
            (s_urn,) = params
            matches = [(v, h) for (su, v), (_, h) in self.conn.events_by_stream.items() if su == s_urn]
            if matches:
                self._rows = [max(matches, key=lambda item: item[0])]
        elif norm.startswith("SELECT input_hash, result FROM receipts"):
            op, key = params
            row = self.conn.receipts.get((op, key))
            if row is not None:
                self._rows = [row]
        elif norm.startswith("INSERT INTO receipts"):
            op, key, i_hash, res = params
            self.conn.receipts[(op, key)] = (i_hash, bytes(res))
        elif norm.startswith("INSERT INTO blobs"):
            sha, content = params
            self.conn.blobs.setdefault(sha, bytes(content))
        elif norm.startswith("INSERT INTO resources"):
            urn, sha, media, length, ver = params
            self.conn.resources[urn] = (sha, media, length, ver)
        elif norm.startswith("SELECT r.sha256, r.media_type"):
            (urn,) = params
            res = self.conn.resources.get(urn)
            if res is not None:
                sha, media, length, _ = res
                self._rows = [(sha, media, length, self.conn.blobs[sha])]
        elif norm.startswith("SELECT sequence, hash FROM audit"):
            (stream,) = params
            lane_rows = [r for r in self.conn.audit if r[0] == stream]
            if lane_rows:
                last = max(lane_rows, key=lambda r: r[1])
                self._rows = [(last[1], last[2])]
        elif norm.startswith("INSERT INTO audit"):
            stream, seq, h, raw = params
            self.conn.audit.append((stream, seq, h, bytes(raw)))
        elif norm.startswith("SELECT canonical FROM audit"):
            self._rows = [(r[3],) for r in sorted(self.conn.audit, key=lambda r: (r[0], r[1]))]
        elif norm.startswith("SELECT canonical FROM events"):
            self._rows = [(r[4],) for r in self.conn.events]

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)


class _FakePgConnection:
    def __init__(self):
        self.statements = []
        self.events = []
        self.events_by_urn = set()
        self.events_by_stream = {}
        self.blobs = {}
        self.resources = {}
        self.receipts = {}
        self.audit = []
        self.snapshot = None
        self.savepoint = None
        self.closed = False

    def clone_state(self):
        return (
            list(self.events),
            set(self.events_by_urn),
            dict(self.events_by_stream),
            dict(self.blobs),
            dict(self.resources),
            dict(self.receipts),
            list(self.audit),
        )

    def restore_state(self, state):
        events, ev_urns, ev_stream, blobs, resources, receipts, audit = state
        self.events = list(events)
        self.events_by_urn = set(ev_urns)
        self.events_by_stream = dict(ev_stream)
        self.blobs = dict(blobs)
        self.resources = dict(resources)
        self.receipts = dict(receipts)
        self.audit = list(audit)

    def cursor(self):
        return _FakePgCursor(self)

    def close(self):
        self.closed = True


class StoreFactoryTests(unittest.TestCase):
    def test_open_store_routes_uris_and_instances(self):
        d = Path(tempfile.mkdtemp())
        sqlite_store = open_store(f"sqlite://{d / 'a.sqlite'}")
        try:
            self.assertIsInstance(sqlite_store, Store)
            self.assertIs(open_store(sqlite_store), sqlite_store)
        finally:
            sqlite_store.close()
        if HAS_LMDB:
            from data_gateway.lmdb_store import LmdbStore

            lmdb_store = open_store(f"lmdb://{d / 'lmdb'}")
            try:
                self.assertIsInstance(lmdb_store, LmdbStore)
            finally:
                lmdb_store.close()


@unittest.skipUnless(HAS_LMDB, "lmdb package not installed")
class LmdbBackendTests(unittest.TestCase):
    def _kernel(self, **kwargs):
        d = Path(tempfile.mkdtemp()) / "store"
        from data_gateway.lmdb_store import LmdbStore

        store = LmdbStore(d, **kwargs)
        k = Kernel(store, clock=lambda: "2026-11-30T12:00:00Z")
        self.addCleanup(k.close)
        return k

    def test_publish_read_replay_and_rollback(self):
        k = self._kernel(commit_window=None)
        ok = k.execute(publish_line(1, key="same", content=b"payload-1"))
        self.assertEqual(ok.kind, "result")
        urn = json.loads(ok.line.split(" ", 2)[2])["result"]["urn"]

        replayed = k.execute(publish_line(2, key="same", content=b"payload-1"))
        self.assertTrue(json.loads(replayed.line.split(" ", 2)[2])["replayed"])

        conflict = k.execute(publish_line(3, key="same", content=b"different"))
        self.assertEqual(conflict.kind, "error")
        self.assertEqual(conflict.code, "DP-CONCURRENCY-001")

        read_ok = k.execute(read_line(4, urn))
        self.assertEqual(read_ok.kind, "result")
        decoded = base64.b64decode(json.loads(read_ok.line.split(" ", 2)[2])["result"]["contentBase64"])
        self.assertEqual(decoded, b"payload-1")

        missing = k.execute(read_line(5, f"urn:uuid:{uuid.uuid5(NS, 'missing')}"))
        self.assertEqual((missing.kind, missing.code), ("error", "GW-NOTFOUND-001"))

        self.assertEqual(len(k.store.domain_events()), 1)
        self.assertTrue(audit_chain_ok(k.store.audit_jsonl()))
        self.assertEqual(len(k.store.audit_jsonl().splitlines()), 5)

    def test_concurrent_group_commit_and_single_rejection(self):
        k = self._kernel(commit_window=0.05)
        bad = publish_line(99).replace('"contentBase64":"aGVsbG8="', '"contentBase64":"!!"')
        lines = [publish_line(i) for i in range(12)] + [bad]
        results = [None] * len(lines)
        barrier = threading.Barrier(len(lines))

        def run(idx):
            barrier.wait()
            results[idx] = k.execute(lines[idx])

        threads = [threading.Thread(target=run, args=(i,)) for i in range(len(lines))]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(sorted(r.kind for r in results), ["error"] + ["result"] * 12)
        self.assertEqual(len(k.store.domain_events()), 12)
        self.assertEqual(len(k.store.audit_jsonl().splitlines()), 13)
        self.assertTrue(audit_chain_ok(k.store.audit_jsonl()))
        self.assertGreater(max(k.store.batches), 1)
        self.assertEqual(sum(k.store.batches), 13)

    def test_multi_round_concurrent_batches_never_stall(self):
        k = self._kernel(commit_window=0.002)
        barrier = threading.Barrier(8)

        def worker(c):
            barrier.wait()
            for j in range(15):
                idx = 100 + c * 15 + j
                res = k.execute(publish_line(idx))
                self.assertEqual(res.kind, "result")

        threads = [threading.Thread(target=worker, args=(c,)) for c in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=15)
            self.assertFalse(t.is_alive())
        self.assertEqual(len(k.store.domain_events()), 120)
        self.assertEqual(sum(k.store.batches), 120)
        self.assertTrue(audit_chain_ok(k.store.audit_jsonl()))


class PostgresBackendTests(unittest.TestCase):
    def test_sync_mode_savepoint_and_sharded_audit_lanes(self):
        fake = _FakePgConnection()
        store = PostgresStore("postgresql://unused", audit_lanes=4, connect_fn=lambda _: fake)
        k = Kernel(store, clock=lambda: "2026-11-30T12:00:00Z")
        self.addCleanup(k.close)

        res1 = k.execute(publish_line(1, key="pg-1", content=b"alpha"))
        self.assertEqual(res1.kind, "result")
        urn = json.loads(res1.line.split(" ", 2)[2])["result"]["urn"]

        conflict = k.execute(publish_line(2, key="pg-1", content=b"beta"))
        self.assertEqual((conflict.kind, conflict.code), ("error", "DP-CONCURRENCY-001"))

        read_ok = k.execute(read_line(3, urn))
        self.assertEqual(read_ok.kind, "result")

        sync_cmds = [s for s, _ in fake.statements if s.startswith("SET LOCAL synchronous_commit")]
        self.assertEqual(
            sync_cmds,
            [
                "SET LOCAL synchronous_commit = on",
                "SET LOCAL synchronous_commit = on",
                "SET LOCAL synchronous_commit = off",
            ],
        )
        self.assertIn(("ROLLBACK TO SAVEPOINT handler", None), fake.statements)
        self.assertEqual(len(k.store.domain_events()), 1)

        audit_records = [json.loads(line) for line in k.store.audit_jsonl().splitlines()]
        self.assertEqual(len(audit_records), 3)
        for rec in audit_records:
            self.assertRegex(rec["stream"], r"^data-gateway-audit:lane-0[0-3]$")


if __name__ == "__main__":
    unittest.main()
