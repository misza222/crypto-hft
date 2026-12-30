"""Raw store: append-only Parquet partitions + a SQLite state DB.

Design sections 4 and 9:
- Raw records are never overwritten. They are buffered and flushed as Parquet
  files partitioned by source / parameter / day.
- The SQLite state DB holds the 2 things that must survive a restart:
  (1) the set of record_ids already stored (dedup index for
      insert-if-absent writes, design 4.1 mechanism 2), and
  (2) per-stream checkpoints, which advance ONLY after the corresponding
      records are durable (mechanism 3).
- GapRecords are first-class records written into the same store when a hole
  cannot be backfilled (mechanism 5).
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .envelope import DataEnvelope

ENVELOPE_SCHEMA = pa.schema([
    ("record_id", pa.string()),
    ("source_id", pa.string()),
    ("parameter_id", pa.string()),
    ("subject_id", pa.string()),
    ("event_time", pa.string()),
    ("published_time", pa.string()),
    ("ingested_time", pa.string()),
    ("source_native_id", pa.string()),
    ("schema_version", pa.string()),
    ("cleaning_version", pa.string()),
    ("value_json", pa.string()),
    ("attributes_json", pa.string()),
])


class RawStore:
    def __init__(self, root: str | Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.root / "state.db")
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS seen_records (record_id TEXT PRIMARY KEY)")
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS checkpoints ("
            " stream TEXT PRIMARY KEY, source_seq TEXT, updated_at TEXT)")
        self.db.commit()
        self._buffer: list[DataEnvelope] = []
        self.duplicates_absorbed = 0

    # -- writes ------------------------------------------------------------
    def insert(self, env: DataEnvelope) -> bool:
        """Insert-if-absent. Returns True if stored, False if duplicate.

        Deliberately does NOT commit per record: a commit (fsync) per trade
        makes ingestion slower than the feed, which overflows the WebSocket
        cache and manufactures the very gaps we are trying to avoid. Commits
        happen in flush() (every few seconds), after the Parquet write, so
        the dedup index never claims records that are not durable.
        """
        cur = self.db.execute(
            "INSERT OR IGNORE INTO seen_records (record_id) VALUES (?)",
            (env.record_id,))
        if cur.rowcount == 0:
            self.duplicates_absorbed += 1
            return False
        self._buffer.append(env)
        return True

    def flush(self) -> list[Path]:
        """Write buffered envelopes to Parquet partitions. Returns files written."""
        if not self._buffer:
            return []
        written = []
        by_partition: dict[tuple[str, str, str], list[DataEnvelope]] = {}
        for env in self._buffer:
            day = env.event_time[:10]
            by_partition.setdefault(
                (env.source_id, env.parameter_id, day), []).append(env)
        for (source, parameter, day), envs in by_partition.items():
            part_dir = (self.root / "raw" / f"source={source}"
                        / f"parameter={parameter}" / f"day={day}")
            part_dir.mkdir(parents=True, exist_ok=True)
            table = pa.table({
                "record_id": [e.record_id for e in envs],
                "source_id": [e.source_id for e in envs],
                "parameter_id": [e.parameter_id for e in envs],
                "subject_id": [e.subject_id for e in envs],
                "event_time": [e.event_time for e in envs],
                "published_time": [e.published_time for e in envs],
                "ingested_time": [e.ingested_time for e in envs],
                "source_native_id": [e.source_native_id for e in envs],
                "schema_version": [e.schema_version for e in envs],
                "cleaning_version": [e.cleaning_version for e in envs],
                "value_json": [json.dumps(e.value, sort_keys=True) for e in envs],
                "attributes_json": [json.dumps(e.attributes, sort_keys=True)
                                    for e in envs],
            }, schema=ENVELOPE_SCHEMA)
            name = (f"part-{envs[0].ingested_time[:19].replace(':', '')}-"
                    f"{len(envs)}.parquet")
            pq.write_table(table, part_dir / name, compression="zstd")
            written.append(part_dir / name)
        self._buffer = []
        self.db.commit()  # dedup index becomes durable only after the data is
        return written

    # -- checkpoints ---------------------------------------------------------
    def get_checkpoint(self, stream: str) -> str | None:
        row = self.db.execute(
            "SELECT source_seq FROM checkpoints WHERE stream = ?",
            (stream,)).fetchone()
        return row[0] if row else None

    def set_checkpoint(self, stream: str, source_seq: str, updated_at: str):
        """Call ONLY after the records up to source_seq are durable (flushed)."""
        self.db.execute(
            "INSERT INTO checkpoints (stream, source_seq, updated_at) "
            "VALUES (?, ?, ?) ON CONFLICT(stream) DO UPDATE SET "
            "source_seq = excluded.source_seq, updated_at = excluded.updated_at",
            (stream, source_seq, updated_at))
        self.db.commit()

    def count_seen(self) -> int:
        return self.db.execute("SELECT COUNT(*) FROM seen_records").fetchone()[0]
