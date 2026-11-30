"""PostgreSQL event store for data-gateway with sharded audit lanes, per-thread connections, and single-RTT writes."""
from __future__ import annotations

import threading
import zlib
from contextlib import contextmanager

from data_gateway.upstream import data_plane

ZERO = "0" * 64
AUDIT_STREAM = "data-gateway-audit"

PG_DDL = (
    """CREATE TABLE IF NOT EXISTS events (
        seq BIGSERIAL PRIMARY KEY,
        event_urn TEXT NOT NULL UNIQUE,
        stream_urn TEXT NOT NULL,
        version BIGINT NOT NULL,
        hash TEXT NOT NULL,
        canonical BYTEA NOT NULL,
        UNIQUE(stream_urn, version)
    )""",
    "CREATE TABLE IF NOT EXISTS blobs (sha256 TEXT PRIMARY KEY, content BYTEA NOT NULL)",
    """CREATE TABLE IF NOT EXISTS resources (
        urn TEXT PRIMARY KEY,
        sha256 TEXT NOT NULL REFERENCES blobs(sha256),
        media_type TEXT NOT NULL,
        byte_length INTEGER NOT NULL,
        version BIGINT NOT NULL,
        FOREIGN KEY(urn, version) REFERENCES events(stream_urn, version)
    )""",
    """CREATE TABLE IF NOT EXISTS receipts (
        operation TEXT NOT NULL,
        key TEXT NOT NULL,
        input_hash TEXT NOT NULL,
        result BYTEA NOT NULL,
        PRIMARY KEY(operation, key)
    )""",
    """CREATE TABLE IF NOT EXISTS audit (
        stream_name TEXT NOT NULL,
        sequence BIGINT NOT NULL,
        hash TEXT NOT NULL,
        canonical BYTEA NOT NULL,
        PRIMARY KEY(stream_name, sequence)
    )""",
    """CREATE OR REPLACE FUNCTION reject_history_change() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN RAISE EXCEPTION 'immutable history; append a successor event' USING ERRCODE='23000'; END; $$""",
    "DROP TRIGGER IF EXISTS immutable_event_mutation ON events",
    """CREATE TRIGGER immutable_event_mutation BEFORE UPDATE OR DELETE ON events
       FOR EACH ROW EXECUTE FUNCTION reject_history_change()""",
    "DROP TRIGGER IF EXISTS immutable_audit_mutation ON audit",
    """CREATE TRIGGER immutable_audit_mutation BEFORE UPDATE OR DELETE ON audit
       FOR EACH ROW EXECUTE FUNCTION reject_history_change()""",
)


class PostgresStore:
    """Shared PostgreSQL StoreBackend with per-thread connections, sharded audit lanes, and sync policy."""

    def __init__(self, dsn, *, audit_lanes=1, connect_fn=None):
        if not isinstance(audit_lanes, int) or isinstance(audit_lanes, bool) or audit_lanes < 1:
            raise ValueError("audit_lanes must be a positive integer")
        _, _, events = data_plane()
        self.canonical = events.canonical
        self.event_hash = events.event_hash
        self.audit_lanes = audit_lanes
        self._dsn = dsn
        self._connect_fn = connect_fn
        self._local = threading.local()
        self._pool_lock = threading.Lock()
        self._conns = []
        with self.conn.cursor() as cur:
            cur.execute("BEGIN")
            try:
                for statement in PG_DDL:
                    cur.execute(statement)
                cur.execute("COMMIT")
            except BaseException:
                cur.execute("ROLLBACK")
                raise

    def _open_connection(self):
        if self._connect_fn is None:
            try:
                import psycopg
            except ImportError as exc:  # pragma: no cover - optional backend
                raise RuntimeError("PostgreSQL backend requires the 'psycopg' package") from exc
            conn = psycopg.connect(self._dsn, autocommit=True)
        else:
            conn = self._connect_fn(self._dsn)
        with self._pool_lock:
            self._conns.append(conn)
        return conn

    @property
    def conn(self):
        """Return this thread's lazily opened PostgreSQL connection."""
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = self._open_connection()
            self._local.conn = conn
        return conn

    def close(self):
        with self._pool_lock:
            conns, self._conns = self._conns, []
        self._local = threading.local()
        for conn in conns:
            conn.close()

    def checkpoint(self):
        """No-op for PostgreSQL (server manages WAL checkpoints)."""

    @contextmanager
    def transaction(self, durable=True):
        """Execute inside a PostgreSQL transaction; commands sync WAL, read-only audits may use async commit."""
        with self.conn.cursor() as cur:
            cur.execute("BEGIN")
            cur.execute("SET LOCAL synchronous_commit = on" if durable else "SET LOCAL synchronous_commit = off")
            try:
                yield self
            except BaseException:
                cur.execute("ROLLBACK")
                raise
            cur.execute("COMMIT")

    @contextmanager
    def handler_savepoint(self):
        with self.conn.cursor() as cur:
            cur.execute("SAVEPOINT handler")
            try:
                yield
            except BaseException:
                cur.execute("ROLLBACK TO SAVEPOINT handler")
                cur.execute("RELEASE SAVEPOINT handler")
                raise
            cur.execute("RELEASE SAVEPOINT handler")

    def append_event(self, event):
        raw = self.canonical(event)
        with self.conn.cursor() as cur:
            cur.execute(
                "INSERT INTO events (event_urn, stream_urn, version, hash, canonical) VALUES (%s,%s,%s,%s,%s)",
                (event["eventUrn"], event["streamUrn"], int(event["streamVersion"]), event["eventHash"], raw),
            )

    def stream_head(self, stream_urn):
        with self.conn.cursor() as cur:
            cur.execute(
                "SELECT version, hash FROM events WHERE stream_urn=%s ORDER BY version DESC LIMIT 1",
                (stream_urn,),
            )
            row = cur.fetchone()
        return (int(row[0]), row[1]) if row else (0, ZERO)

    def receipt(self, operation, key):
        with self.conn.cursor() as cur:
            cur.execute("SELECT input_hash, result FROM receipts WHERE operation=%s AND key=%s", (operation, key))
            row = cur.fetchone()
        return (row[0], bytes(row[1])) if row else None

    def put_receipt(self, operation, key, input_hash, result):
        with self.conn.cursor() as cur:
            cur.execute(
                "INSERT INTO receipts (operation, key, input_hash, result) VALUES (%s,%s,%s,%s)",
                (operation, key, input_hash, self.canonical(result)),
            )

    def put_resource(self, urn, sha256, content, media_type, version):
        with self.conn.cursor() as cur:
            cur.execute(
                """WITH ins_blob AS (
                       INSERT INTO blobs (sha256, content) VALUES (%s,%s) ON CONFLICT DO NOTHING
                   )
                   INSERT INTO resources (urn, sha256, media_type, byte_length, version)
                   VALUES (%s,%s,%s,%s,%s)""",
                (sha256, content, urn, sha256, media_type, len(content), version),
            )

    def resource(self, urn):
        with self.conn.cursor() as cur:
            cur.execute(
                """SELECT r.sha256, r.media_type, r.byte_length, b.content
                   FROM resources r JOIN blobs b USING (sha256) WHERE r.urn=%s""",
                (urn,),
            )
            row = cur.fetchone()
        return (row[0], row[1], int(row[2]), bytes(row[3])) if row else None

    def _audit_stream(self, subject):
        if self.audit_lanes == 1:
            return AUDIT_STREAM
        lane = zlib.crc32((subject or "").encode("utf-8")) % self.audit_lanes
        return f"{AUDIT_STREAM}:lane-{lane:02d}"

    def append_audit(self, build, *, subject=None):
        stream_name = self._audit_stream(subject)
        with self.conn.cursor() as cur:
            cur.execute(
                "SELECT sequence, hash FROM audit WHERE stream_name=%s ORDER BY sequence DESC LIMIT 1 FOR UPDATE",
                (stream_name,),
            )
            row = cur.fetchone()
            sequence, previous = (int(row[0]) + 1, row[1]) if row else (1, ZERO)
            event = build(sequence, previous)
            if self.audit_lanes > 1:
                event["stream"] = stream_name
            event["eventHash"] = self.event_hash(event)
            cur.execute(
                "INSERT INTO audit (stream_name, sequence, hash, canonical) VALUES (%s,%s,%s,%s)",
                (stream_name, sequence, event["eventHash"], self.canonical(event)),
            )
        return event

    def audit_jsonl(self):
        with self.conn.cursor() as cur:
            cur.execute("SELECT canonical FROM audit ORDER BY stream_name, sequence")
            rows = cur.fetchall()
        return b"".join(bytes(row[0]) + b"\n" for row in rows)

    def domain_events(self):
        with self.conn.cursor() as cur:
            cur.execute("SELECT canonical FROM events ORDER BY seq")
            rows = cur.fetchall()
        return [bytes(row[0]) for row in rows]
