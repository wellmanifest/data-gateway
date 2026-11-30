"""LMDB event store for the reference gateway with nested write transactions and group commit."""
from __future__ import annotations

import json
import struct
import threading
from collections import deque
from contextlib import contextmanager
from pathlib import Path

from data_gateway.upstream import data_plane

ZERO = "0" * 64
MAX_BATCH_HISTORY = 4096
DEFAULT_MAP_SIZE = 64 * 1024 * 1024
_U64 = struct.Struct(">Q")
_MAX_U64 = b"\xff" * 8


class _LmdbBatch:
    """Group of commands sharing one parent LMDB write transaction owned by a single creator thread."""

    def __init__(self, txn, durable):
        self.txn = txn
        self.durable = durable
        self.members = 0
        self.error = None
        self.commit_now = threading.Event()
        self.done = threading.Event()


class LmdbStore:
    """Single-node high-throughput LMDB StoreBackend with group commit and strict msync durability."""

    def __init__(
        self,
        path,
        *,
        commit_window=0.002,
        max_batch=64,
        map_size=DEFAULT_MAP_SIZE,
    ):
        if commit_window is not None and commit_window < 0:
            raise ValueError("commit_window must be non-negative or None")
        if not isinstance(max_batch, int) or isinstance(max_batch, bool) or max_batch < 1:
            raise ValueError("max_batch must be a positive integer")
        try:
            import lmdb
        except ImportError as exc:  # pragma: no cover - optional backend
            raise RuntimeError("LMDB backend requires the 'lmdb' package") from exc

        _, _, events = data_plane()
        self.canonical = events.canonical
        self.event_hash = events.event_hash
        target = Path(path)
        target.mkdir(parents=True, exist_ok=True)
        self.env = lmdb.open(
            str(target),
            max_dbs=8,
            map_size=map_size,
            subdir=True,
            sync=False,
            metasync=False,
            lock=True,
            max_readers=126,
        )
        self.db_events = self.env.open_db(b"events")
        self.db_stream_events = self.env.open_db(b"stream_events")
        self.db_event_order = self.env.open_db(b"event_order")
        self.db_blobs = self.env.open_db(b"blobs")
        self.db_resources = self.env.open_db(b"resources")
        self.db_receipts = self.env.open_db(b"receipts")
        self.db_audit = self.env.open_db(b"audit")
        self.lock = threading.Lock()
        self.state = threading.Lock()
        self.inflight = 0
        self.batch = None
        self._active_txn = None
        self._closed = False
        self.commit_window = commit_window
        self.max_batch = max_batch
        self.batches = deque(maxlen=MAX_BATCH_HISTORY)

    def close(self):
        with self.lock:
            if self._closed:
                return
            if self.batch is not None:
                self._commit_locked(self.batch)
            self._closed = True
            self.env.close()

    def checkpoint(self):
        """Force LMDB pages to disk."""
        self.env.sync(True)

    @contextmanager
    def _read_txn(self):
        if self._active_txn is not None:
            yield self._active_txn
            return
        with self.env.begin(write=False) as txn:
            yield txn

    def _require_write_txn(self):
        if self._active_txn is None:
            raise RuntimeError("write operation requires active store.transaction()")
        return self._active_txn

    @contextmanager
    def transaction(self, durable=True):
        """Run one command inside a nested LMDB child transaction and wait for group sync.

        Only the thread that opens the parent LMDB write transaction commits it, satisfying
        LMDB's single-thread write-mutex ownership while still batching concurrent threads.
        """
        with self.state:
            self.inflight += 1
        batch = None
        is_owner = False
        try:
            with self.lock:
                if self.batch is None:
                    self.batch = _LmdbBatch(self.env.begin(write=True), durable)
                    is_owner = True
                elif durable:
                    self.batch.durable = True
                batch = self.batch
                batch.members += 1
                cmd_txn = self.env.begin(write=True, parent=batch.txn)
                self._active_txn = cmd_txn
                try:
                    yield self
                except BaseException:
                    self._active_txn = None
                    cmd_txn.abort()
                    raise
                self._active_txn = None
                cmd_txn.commit()
                if is_owner and self.commit_window is None:
                    self._commit_locked(batch)
        finally:
            with self.state:
                self.inflight -= 1
                alone = self.inflight == 0
            if batch is not None:
                if alone or batch.members >= self.max_batch:
                    batch.commit_now.set()
                if is_owner:
                    if self.commit_window is not None and not alone and batch.members < self.max_batch:
                        batch.commit_now.wait(self.commit_window)
                    self._commit(batch)
                else:
                    batch.done.wait()
        if batch.error is not None:
            raise batch.error

    @contextmanager
    def handler_savepoint(self):
        """Isolate handler writes in a nested LMDB child transaction."""
        parent = self._require_write_txn()
        child = self.env.begin(write=True, parent=parent)
        self._active_txn = child
        try:
            yield
        except BaseException:
            self._active_txn = parent
            child.abort()
            raise
        self._active_txn = parent
        child.commit()

    def _commit(self, batch):
        with self.lock:
            self._commit_locked(batch)

    def _commit_locked(self, batch):
        if self.batch is not batch:
            return
        txn = batch.txn
        try:
            txn.commit()
            txn = None
            if batch.durable:
                self.env.sync(True)
        except Exception as error:
            batch.error = error
            if txn is not None:
                txn.abort()
        finally:
            self.batch = None
            self.batches.append(batch.members)
            batch.done.set()

    def append_event(self, event):
        stream_urn = event["streamUrn"]
        if "\x00" in stream_urn:
            raise ValueError("streamUrn cannot contain null byte")
        version = int(event["streamVersion"])
        if version < 0:
            raise ValueError("streamVersion must be non-negative")
        raw = self.canonical(event)
        ev_key = event["eventUrn"].encode("utf-8")
        txn = self._require_write_txn()
        if not txn.put(ev_key, raw, db=self.db_events, overwrite=False):
            raise ValueError("duplicate eventUrn")
        s_key = stream_urn.encode("utf-8") + b"\x00" + _U64.pack(version)
        s_val = event["eventHash"].encode("ascii") + ev_key
        if not txn.put(s_key, s_val, db=self.db_stream_events, overwrite=False):
            raise ValueError("duplicate stream version")
        with txn.cursor(db=self.db_event_order) as cur:
            seq = (_U64.unpack(cur.key())[0] + 1) if cur.last() else 1
        txn.put(_U64.pack(seq), raw, db=self.db_event_order, overwrite=False)

    def stream_head(self, stream_urn):
        if "\x00" in stream_urn:
            raise ValueError("streamUrn cannot contain null byte")
        prefix = stream_urn.encode("utf-8") + b"\x00"
        upper = prefix + _MAX_U64
        with self._read_txn() as txn, txn.cursor(db=self.db_stream_events) as cur:
            ok = cur.prev() if cur.set_range(upper) else cur.last()
            if not ok:
                return 0, ZERO
            key, val = cur.item()
            if not key.startswith(prefix):
                return 0, ZERO
            return _U64.unpack(key[len(prefix):])[0], bytes(val[:64]).decode("ascii")

    def receipt(self, operation, key):
        r_key = f"{operation}\x00{key}".encode("utf-8")
        with self._read_txn() as txn:
            raw = txn.get(r_key, db=self.db_receipts)
        if raw is None:
            return None
        return bytes(raw[:64]).decode("ascii"), bytes(raw[64:])

    def put_receipt(self, operation, key, input_hash, result):
        r_key = f"{operation}\x00{key}".encode("utf-8")
        r_val = input_hash.encode("ascii") + self.canonical(result)
        txn = self._require_write_txn()
        if not txn.put(r_key, r_val, db=self.db_receipts, overwrite=False):
            raise ValueError("duplicate receipt key")

    def put_resource(self, urn, sha256, content, media_type, version):
        txn = self._require_write_txn()
        txn.put(sha256.encode("ascii"), content, db=self.db_blobs, overwrite=False)
        meta = json.dumps(
            {"sha256": sha256, "mediaType": media_type, "byteLength": len(content), "version": version},
            separators=(",", ":"),
        ).encode("utf-8")
        if not txn.put(urn.encode("utf-8"), meta, db=self.db_resources, overwrite=False):
            raise ValueError("duplicate resource urn")

    def resource(self, urn):
        with self._read_txn() as txn:
            raw = txn.get(urn.encode("utf-8"), db=self.db_resources)
            if raw is None:
                return None
            meta = json.loads(bytes(raw))
            content = txn.get(meta["sha256"].encode("ascii"), db=self.db_blobs)
            if content is None:
                return None
            return meta["sha256"], meta["mediaType"], int(meta["byteLength"]), bytes(content)

    def append_audit(self, build, *, subject=None):
        del subject
        txn = self._require_write_txn()
        with txn.cursor(db=self.db_audit) as cur:
            if cur.last():
                key, val = cur.item()
                sequence, previous = _U64.unpack(key)[0] + 1, bytes(val[:64]).decode("ascii")
            else:
                sequence, previous = 1, ZERO
        event = build(sequence, previous)
        event["eventHash"] = self.event_hash(event)
        raw = self.canonical(event)
        txn.put(_U64.pack(sequence), event["eventHash"].encode("ascii") + raw, db=self.db_audit, overwrite=False)
        return event

    def audit_jsonl(self):
        with self._read_txn() as txn, txn.cursor(db=self.db_audit) as cur:
            return b"".join(bytes(v[64:]) + b"\n" for _, v in cur)

    def domain_events(self):
        with self._read_txn() as txn, txn.cursor(db=self.db_event_order) as cur:
            return [bytes(v) for _, v in cur]
