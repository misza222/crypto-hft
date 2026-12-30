"""Canonical data model: the DataEnvelope every record shares.

Design: workspace design doc, section 3.1. Every record from every source is
normalised into this envelope: value + source + subject + 3 timestamps
(event_time, published_time, ingested_time). Reliability is NOT a field here;
it is derived data joined at serving time (design axiom: "reliability is a
join, not a field").
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone

SCHEMA_VERSION = "1"
CLEANING_VERSION = "raw-v1"


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def derive_record_id(source_id: str, parameter_id: str, subject_id: str,
                     source_native_id: str | None, event_time: str,
                     payload: dict) -> str:
    """Deterministic record identity (design section 4.1, mechanism 1).

    Prefer the source's own id (exchange trade id, sequence number, post id).
    Fall back to a hash of the identifying fields + payload. The same record
    arriving twice (live, then again in a backfill/overlap) MUST produce the
    same id so the store can absorb the duplicate.
    """
    if source_native_id:
        basis = f"{source_id}|{parameter_id}|{subject_id}|{source_native_id}"
    else:
        basis = "|".join([
            source_id, parameter_id, subject_id, event_time,
            json.dumps(payload, sort_keys=True, separators=(",", ":")),
        ])
    return hashlib.sha256(basis.encode("utf-8")).hexdigest()


@dataclass
class DataEnvelope:
    source_id: str
    parameter_id: str
    subject_id: str
    event_time: str            # when it happened (source clock, UTC ISO)
    published_time: str        # when the source published it (== event_time if unknown)
    ingested_time: str         # when WE received it (our clock, UTC ISO)
    value: dict                # the normalised payload
    source_native_id: str | None = None
    schema_version: str = SCHEMA_VERSION
    cleaning_version: str = CLEANING_VERSION
    attributes: dict = field(default_factory=dict)
    record_id: str = ""

    def __post_init__(self):
        if not self.record_id:
            self.record_id = derive_record_id(
                self.source_id, self.parameter_id, self.subject_id,
                self.source_native_id, self.event_time, self.value)

    def to_dict(self) -> dict:
        return asdict(self)
