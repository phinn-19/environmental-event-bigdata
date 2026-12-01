"""Read-only daily archive view. Never concatenate overlapping rolling snapshots.

The adapter ledger defines the day/sequence; the event checkpoint is the commit
boundary. Older archives are schema checked, not independently hash-attested.
"""
from datetime import date, timedelta
from pathlib import Path
import hashlib
import json

from src.common.validation import read_json, timestamp, validate_events
from src.events.handoff import BATCH_ID


def load_daily_archive(events_dir: Path, adapter_state_dir: Path) -> dict:
    events_dir = Path(events_dir)
    ledger = read_json(Path(adapter_state_dir) / "ledger.json")
    checkpoint = read_json(events_dir / "checkpoint.json")
    if ledger.get("protocol") != "hf_rolling_adapter_v1" or ledger.get("window_days") != 1:
        raise ValueError("Daily archive requires the one-day adapter protocol")
    committed = checkpoint.get("sequence")
    if type(committed) is not int or committed < 1:
        raise ValueError("Invalid event checkpoint")
    latest = {}
    seen_sequences = set()
    for record in ledger["published_snapshots"]:
        seq = record["sequence"]
        if type(seq) is not int or seq < 1:
            raise ValueError("Invalid snapshot sequence")
        if seq > committed:
            continue  # adapter publication can precede event commit
        if seq in seen_sequences:
            raise ValueError("Duplicate snapshot sequence")
        seen_sequences.add(seq)
        batch = record["batch_id"]
        days = record["window_days_included"]
        if not isinstance(batch, str) or not BATCH_ID.fullmatch(batch):
            raise ValueError("Invalid batch identifier")
        if not isinstance(days, list) or len(days) != 1:
            raise ValueError("Overlapping/multi-day snapshot is not a daily archive")
        day = date.fromisoformat(days[0])
        if day.isoformat() != days[0]:
            raise ValueError("Invalid day format")
        if seq == committed and batch != checkpoint.get("batch_id"):
            raise ValueError("Ledger/checkpoint batch mismatch")
        if day not in latest or seq > latest[day][0]:
            latest[day] = (seq, batch)
    if committed not in seen_sequences:
        raise ValueError("Checkpoint is absent from adapter ledger")
    events = []
    coverage = []
    evidence = set()
    fingerprint = hashlib.sha256()
    for day, (seq, batch) in sorted(latest.items()):
        path = events_dir / "history" / batch / "events.json"
        raw = path.read_bytes()
        digest = hashlib.sha256(raw).hexdigest()
        if seq == committed and digest != checkpoint.get("events_sha256"):
            raise ValueError("Latest archive checksum differs from checkpoint")
        rows = json.loads(raw.decode("utf-8"))
        validate_events(rows)
        if seq == committed and len(rows) != checkpoint.get("event_count"):
            raise ValueError("Latest archive count differs from checkpoint")
        for row in rows:
            if (timestamp(row["start_time_utc"]).date() != day or
                    timestamp(row["end_time_utc"]) > timestamp((day + timedelta(days=1)).isoformat()+"T00:00:00Z")):
                raise ValueError("Event outside its daily snapshot scope")
            ids = {(row["event_type"], x) for x in row["evidence_ids"]}
            if ids & evidence:
                raise ValueError("Evidence overlap across daily events")
            evidence.update(ids)
        events.extend(rows)
        coverage.append({"day_utc": day.isoformat(), "batch_id": batch,
                         "sequence": seq, "event_count": len(rows), "sha256": digest})
        fingerprint.update(f"{day.isoformat()}:{batch}:{digest}\n".encode())
    validate_events(events)  # reject duplicate event IDs across days
    return {"events": events, "coverage": coverage, "sha256": fingerprint.hexdigest()}
