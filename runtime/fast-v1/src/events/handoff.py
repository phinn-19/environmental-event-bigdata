"""Local/shared-filesystem handoff: publish a complete immutable curated snapshot.

This is a proposed Processing -> Events protocol, separate from ingestion manifests.
"""
import hashlib
import json
import os
import re
import shutil
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from src.common.validation import read_json, timestamp

TABLES = ("air_quality_context_hourly", "air_quality_baseline", "fire_hotspots_context")
BATCH_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,79}\Z")


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def atomic_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=".tmp-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(value, f, ensure_ascii=False, indent=2, allow_nan=False)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def sha(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def inventory(directory):
    result = {}
    for table in TABLES:
        path = directory / table
        files = sorted(path.rglob("*.parquet")) if path.is_dir() else []
        if not files:
            raise ValueError(f"Missing Parquet dataset: {path}")
        if any(part.startswith(('.', '_')) for p in files for part in p.relative_to(path).parts):
            raise ValueError(f"Temporary/hidden Parquet file in {path}")
        for f in files:
            if f.is_symlink() or not f.is_file():
                raise ValueError(f"Not a regular file: {f}")
            result[f.relative_to(directory).as_posix()] = sha(f)
    return result


def read_manifest(directory):
    directory = Path(directory)
    manifest = read_json(directory / "ready.json")
    if (not isinstance(manifest, dict) or manifest.get("protocol") != "curated_snapshot_v1"
            or manifest.get("status") != "SUCCESS" or manifest.get("mode") != "full_snapshot"
            or manifest.get("batch_id") != directory.name or not BATCH_ID.fullmatch(directory.name)
            or type(manifest.get("sequence")) is not int or manifest["sequence"] < 1
            or not isinstance(manifest.get("files"), dict)):
        raise ValueError(f"Invalid ready manifest: {directory}")
    timestamp(manifest.get("completed_at_utc"))
    return manifest


def discover(batches_dir):
    root = Path(batches_dir)
    if not root.exists():
        return []
    batches = [(read_manifest(p), p) for p in root.iterdir()
               if p.is_dir() and not p.name.startswith('.') and (p / 'ready.json').is_file()]
    batches.sort(key=lambda pair: pair[0]['sequence'])
    sequences = [m['sequence'] for m, _ in batches]
    if len(sequences) != len(set(sequences)):
        raise ValueError('Duplicate batch sequence; resolve before processing')
    return batches


def publish_snapshot(curated, batches_dir, batch_id, sequence):
    """Call only after all three tables finished successfully; single producer.

    A full cumulative snapshot is required, not a batch of delta rows.
    """
    if not BATCH_ID.fullmatch(batch_id) or type(sequence) is not int or sequence < 1:
        raise ValueError('Invalid batch ID or sequence')
    curated, root = Path(curated).resolve(), Path(batches_dir).resolve()
    if root == curated or curated in root.parents or root in curated.parents:
        raise ValueError('Snapshot directory must be separate from curated source')
    root.mkdir(parents=True, exist_ok=True)
    target = root / batch_id
    if target.exists() or any(m['sequence'] >= sequence for m, _ in discover(root)):
        raise ValueError('Batch ID must be new and sequence strictly increasing')
    for table in TABLES:
        if not (curated / table / '_SUCCESS').is_file():
            raise ValueError(f'Missing Spark _SUCCESS marker: {curated / table}')
    before = inventory(curated)
    stage = Path(tempfile.mkdtemp(prefix='.staging-', dir=root))
    try:
        # Copy only parquet files and their relative partition paths.
        for rel in before:
            dest = stage / rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(curated / rel, dest)
        if inventory(stage) != before or inventory(curated) != before:
            raise ValueError('Curated files changed during publish; retry after writer completes')
        manifest = dict(protocol='curated_snapshot_v1', status='SUCCESS', mode='full_snapshot',
                        batch_id=batch_id, sequence=sequence, completed_at_utc=now(), files=before)
        atomic_json(stage / 'ready.json', manifest)
        stage.rename(target)
        return manifest
    finally:
        if stage.exists():
            shutil.rmtree(stage)
