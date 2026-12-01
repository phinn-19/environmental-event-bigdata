"""Offline HF daily package -> bounded rolling curated_snapshot_v1 adapter.

Transforms checksum-verified, publish-gate-validated daily HF Processing
packages into a bounded contiguous rolling Curated snapshot compatible with
Member 3's ``curated_snapshot_v1`` protocol without overwriting prior days in
the active window.

Protected contracts and scripts are reused as-is:
- ``scripts.processing_hf_package.validate`` for SHA256SUMS/traversal/symlink verification
- ``scripts.processing_hf_publish_gate.check`` for six-table non-empty & coverage gate
- ``src.events.handoff.publish_snapshot`` for atomic ``ready.json`` publication
- ``src.events.fire_detection.filter_fire_candidates`` for pre-publish candidate cap guard
- ``contracts/schemas/table_contracts.json`` for strict Parquet schema & primary-key checks

No network access, remote HF calls, or upstream 30-day baseline recomputation.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import sqlite3
import sys
import tempfile

from scripts.processing_hf_package import validate as validate_hf_package
from scripts.processing_hf_publish_gate import check as check_hf_publish_gate
from src.common.validation import read_json, timestamp, validate_config
from src.events.fire_detection import filter_fire_candidates
from src.events.handoff import (
    BATCH_ID,
    TABLES as CURATED_TABLES,
    atomic_json,
    discover,
    inventory,
    now,
    publish_snapshot,
    read_manifest,
    sha,
)

ROOT = Path(__file__).resolve().parents[2]
LEDGER_PROTOCOL = "hf_rolling_adapter_v1"
RUN_ID_RE = re.compile(r"run_[A-Za-z0-9_-]{4,90}\Z")
DAY_RE = re.compile(r"\d{4}-\d{2}-\d{2}\Z")
DEFAULT_MAX_PACKAGE_BYTES = 256 * 1024 * 1024
DEFAULT_MAX_PACKAGE_FILES = 500


def _parse_day(text: str) -> date:
    if not isinstance(text, str) or not DAY_RE.fullmatch(text):
        raise ValueError(f"Invalid UTC day string: {text!r}")
    parsed = datetime.strptime(text, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    if parsed.strftime("%Y-%m-%d") != text:
        raise ValueError(f"Invalid calendar UTC day: {text!r}")
    return parsed.date()


def _day_bounds(day_text: str) -> tuple[datetime, datetime]:
    d = _parse_day(day_text)
    start = datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
    return start, start + timedelta(days=1)


def _format_utc(value: datetime | str | None) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        dt = timestamp(value)
    elif isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        dt = dt.astimezone(timezone.utc)
    else:
        raise ValueError(f"Unsupported timestamp value: {value!r}")
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _table_contracts(repo_root: Path = ROOT) -> dict:
    return read_json(repo_root / "contracts/schemas/table_contracts.json")["tables"]


def _science_signature(config: dict) -> str:
    payload = {
        "timezone": config["project"]["timezone"],
        "crs": config["project"]["crs"],
        "region_id": config["integration"]["region_id"],
        "algorithms": config["algorithms"],
    }
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _resolve_engine(engine: str) -> str:
    if engine in ("spark", "pyarrow"):
        return engine
    if engine != "auto":
        raise ValueError(f"Unsupported Parquet engine: {engine!r}")
    if os.name != "nt":
        try:
            import pyspark  # noqa: F401
            return "spark"
        except ImportError:
            pass
    try:
        import pyarrow  # noqa: F401
        return "pyarrow"
    except ImportError:
        pass
    try:
        import pyspark  # noqa: F401
        return "spark"
    except ImportError as exc:
        raise RuntimeError("Neither pyspark nor pyarrow is available") from exc


def _read_curated_spark(
    curated_dir: Path, config: dict, registry: dict, require_success: bool = True
) -> dict[str, list[dict]]:
    from pyspark.sql import SparkSession, functions as F

    spark = (
        SparkSession.builder
        .appName("Member3-HFRollingAdapter-Read")
        .master(config["processing"]["spark_master"])
        .config("spark.driver.memory", config["processing"]["spark_driver_memory"])
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("ERROR")
        result: dict[str, list[dict]] = {}
        for table in CURATED_TABLES:
            path = curated_dir / table
            if (require_success and not (path / "_SUCCESS").is_file()) or not list(path.glob("*.parquet")):
                raise ValueError(f"Incomplete curated table {table}: {path}")
            df = spark.read.parquet(str(path))
            expected = registry[table]["fields"]
            if set(df.columns) != set(expected):
                raise ValueError(
                    f"{table}: Parquet columns differ from Data Contract "
                    f"(actual={sorted(df.columns)}, expected={sorted(expected)})"
                )
            for col, kind in expected.items():
                expected_type = kind.removesuffix("?").replace("utc", "timestamp")
                actual_type = df.schema[col].dataType.simpleString()
                if actual_type != expected_type:
                    raise ValueError(
                        f"{table}.{col}: Parquet type differs from Data Contract "
                        f"(actual={actual_type}, expected={expected_type})"
                    )
            ordered_cols = list(expected.keys())
            df = df.select(*ordered_cols)
            for col, kind in expected.items():
                if kind.removesuffix("?") == "utc":
                    df = df.withColumn(col, F.date_format(F.col(col), "yyyy-MM-dd'T'HH:mm:ss'Z'"))
            result[table] = [r.asDict(recursive=True) for r in df.collect()]
        return result
    finally:
        spark.stop()


def _arrow_type_matches(arrow_type, contract_kind: str) -> bool:
    import pyarrow.types as pat

    base = contract_kind.removesuffix("?")
    if base == "string":
        return pat.is_string(arrow_type) or pat.is_large_string(arrow_type)
    if base == "double":
        return pat.is_float64(arrow_type)
    if base == "int":
        return pat.is_int32(arrow_type)
    if base == "boolean":
        return pat.is_boolean(arrow_type)
    if base == "utc":
        return pat.is_timestamp(arrow_type)
    return False


def _read_curated_pyarrow(
    curated_dir: Path, registry: dict, require_success: bool = True
) -> dict[str, list[dict]]:
    import pyarrow.parquet as pq

    result: dict[str, list[dict]] = {}
    for table in CURATED_TABLES:
        path = curated_dir / table
        parquets = sorted(path.glob("*.parquet"))
        if (require_success and not (path / "_SUCCESS").is_file()) or not parquets:
            raise ValueError(f"Incomplete curated table {table}: {path}")
        tbl = pq.read_table(parquets)
        expected = registry[table]["fields"]
        actual_names = list(tbl.schema.names)
        if set(actual_names) != set(expected):
            raise ValueError(
                f"{table}: Parquet columns differ from Data Contract "
                f"(actual={sorted(actual_names)}, expected={sorted(expected)})"
            )
        for col, kind in expected.items():
            field = tbl.schema.field(col)
            if not _arrow_type_matches(field.type, kind):
                raise ValueError(
                    f"{table}.{col}: Parquet type differs from Data Contract "
                    f"(actual={field.type}, expected={kind})"
                )
        raw_rows = tbl.to_pylist()
        rows: list[dict] = []
        for row in raw_rows:
            converted = {}
            for col, kind in expected.items():
                val = row[col]
                if val is not None and kind.removesuffix("?") == "utc":
                    converted[col] = _format_utc(val)
                else:
                    converted[col] = val
            rows.append(converted)
        result[table] = rows
    return result


def read_curated_tables(
    curated_dir: Path,
    config: dict,
    engine: str = "auto",
    repo_root: Path = ROOT,
    require_success: bool = True,
) -> dict[str, list[dict]]:
    registry = _table_contracts(repo_root)
    resolved = _resolve_engine(engine)
    if resolved == "spark":
        return _read_curated_spark(Path(curated_dir), config, registry, require_success=require_success)
    return _read_curated_pyarrow(Path(curated_dir), registry, require_success=require_success)


def _write_curated_spark(
    tables_rows: dict[str, list[dict]],
    out_dir: Path,
    config: dict,
    registry: dict,
) -> None:
    from pyspark.sql import SparkSession, types as T

    type_map = {
        "string": T.StringType(),
        "double": T.DoubleType(),
        "int": T.IntegerType(),
        "boolean": T.BooleanType(),
        "utc": T.TimestampType(),
    }

    spark = (
        SparkSession.builder
        .appName("Member3-HFRollingAdapter-Write")
        .master(config["processing"]["spark_master"])
        .config("spark.driver.memory", config["processing"]["spark_driver_memory"])
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("ERROR")
        out_dir.mkdir(parents=True, exist_ok=True)
        for table in CURATED_TABLES:
            fields_spec = registry[table]["fields"]
            schema = T.StructType([
                T.StructField(col, type_map[kind.removesuffix("?")], kind.endswith("?"))
                for col, kind in fields_spec.items()
            ])
            prepared = []
            for row in tables_rows[table]:
                rec = []
                for col, kind in fields_spec.items():
                    val = row[col]
                    if val is None:
                        rec.append(None)
                    elif kind.removesuffix("?") == "utc":
                        rec.append(timestamp(val))
                    elif kind.removesuffix("?") == "double":
                        rec.append(float(val))
                    elif kind.removesuffix("?") == "int":
                        rec.append(int(val))
                    elif kind.removesuffix("?") == "boolean":
                        rec.append(bool(val))
                    else:
                        rec.append(str(val))
                prepared.append(tuple(rec))
            df = spark.createDataFrame(prepared, schema=schema)
            target = out_dir / table
            df.coalesce(1).write.mode("errorifexists").parquet(str(target))
            if not (target / "_SUCCESS").is_file():
                raise RuntimeError(f"Spark write missing _SUCCESS for {table}")
    finally:
        spark.stop()


def _write_curated_pyarrow(
    tables_rows: dict[str, list[dict]],
    out_dir: Path,
    registry: dict,
) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    type_map = {
        "string": pa.string(),
        "double": pa.float64(),
        "int": pa.int32(),
        "boolean": pa.bool_(),
        "utc": pa.timestamp("us", tz="UTC"),
    }

    out_dir.mkdir(parents=True, exist_ok=True)
    for table in CURATED_TABLES:
        fields_spec = registry[table]["fields"]
        schema = pa.schema([
            pa.field(col, type_map[kind.removesuffix("?")], nullable=kind.endswith("?"))
            for col, kind in fields_spec.items()
        ])
        columns = {}
        for col, kind in fields_spec.items():
            base = kind.removesuffix("?")
            vals = []
            for row in tables_rows[table]:
                val = row[col]
                if val is None:
                    vals.append(None)
                elif base == "utc":
                    vals.append(timestamp(val))
                elif base == "double":
                    vals.append(float(val))
                elif base == "int":
                    vals.append(int(val))
                elif base == "boolean":
                    vals.append(bool(val))
                else:
                    vals.append(str(val))
            columns[col] = pa.array(vals, type=type_map[base])
        pa_tbl = pa.table(columns, schema=schema)
        target = out_dir / table
        target.mkdir(parents=True, exist_ok=False)
        pq.write_table(pa_tbl, target / "part-00000.parquet")
        (target / "_SUCCESS").write_text("", encoding="utf-8")


def write_curated_tables(
    tables_rows: dict[str, list[dict]],
    out_dir: Path,
    config: dict,
    engine: str = "auto",
    repo_root: Path = ROOT,
) -> None:
    registry = _table_contracts(repo_root)
    resolved = _resolve_engine(engine)
    if resolved == "spark":
        _write_curated_spark(tables_rows, Path(out_dir), config, registry)
    else:
        _write_curated_pyarrow(tables_rows, Path(out_dir), registry)


def _validate_rows_strict(
    tables_rows: dict[str, list[dict]],
    config: dict,
    registry: dict,
    expected_day: str | None = None,
) -> dict[str, int]:
    """Validate non-nulls, finite numbers, key uniqueness, AQ parity, and day bounds."""
    lo, hi = _day_bounds(expected_day) if expected_day is not None else (None, None)
    expected_baseline_method = config["algorithms"]["air_quality"]["baseline"]["method"]
    row_counts: dict[str, int] = {}
    key_sets: dict[str, set[tuple]] = {}

    for table in CURATED_TABLES:
        rows = tables_rows[table]
        fields_spec = registry[table]["fields"]
        key_cols = registry[table]["key"]
        seen: set[tuple] = set()
        for idx, row in enumerate(rows):
            if set(row.keys()) != set(fields_spec.keys()):
                raise ValueError(f"{table}[{idx}]: field mismatch")
            for col, kind in fields_spec.items():
                val = row[col]
                nullable = kind.endswith("?")
                base = kind.removesuffix("?")
                if val is None:
                    if not nullable:
                        raise ValueError(f"{table}[{idx}].{col}: null not allowed")
                    continue
                if base == "double":
                    if type(val) not in (int, float) or not math.isfinite(val):
                        raise ValueError(f"{table}[{idx}].{col}: non-finite number {val!r}")
                elif base == "int":
                    if type(val) is not int:
                        raise ValueError(f"{table}[{idx}].{col}: expected int, got {type(val).__name__}")
                elif base == "boolean":
                    if type(val) is not bool:
                        raise ValueError(f"{table}[{idx}].{col}: expected bool, got {type(val).__name__}")
                elif base == "utc":
                    dt = timestamp(val)
                    if col == "timestamp_utc" and lo is not None and hi is not None:
                        if not (lo <= dt < hi):
                            raise ValueError(
                                f"{table}[{idx}]: timestamp_utc {val} outside claimed UTC day {expected_day}"
                            )
                elif base == "string":
                    if not isinstance(val, str):
                        raise ValueError(f"{table}[{idx}].{col}: expected string")
            if "latitude" in row and not (-90.0 <= row["latitude"] <= 90.0):
                raise ValueError(f"{table}[{idx}]: invalid latitude {row['latitude']}")
            if "longitude" in row and not (-180.0 <= row["longitude"] <= 180.0):
                raise ValueError(f"{table}[{idx}]: invalid longitude {row['longitude']}")
            if "period_end_utc" in row:
                if timestamp(row["period_end_utc"]) <= timestamp(row["timestamp_utc"]):
                    raise ValueError(f"{table}[{idx}]: period_end_utc <= timestamp_utc")
            if table == "air_quality_baseline":
                if row["method"] != expected_baseline_method:
                    raise ValueError(
                        f"{table}[{idx}]: baseline method {row['method']!r} != config {expected_baseline_method!r}"
                    )
            key = tuple(row[k] for k in key_cols)
            if key in seen:
                raise ValueError(f"{table}: duplicate primary key {key}")
            seen.add(key)
        row_counts[table] = len(rows)
        key_sets[table] = seen

    if key_sets["air_quality_context_hourly"] != key_sets["air_quality_baseline"]:
        raise ValueError(
            "Inconsistent AQ keys between air_quality_context_hourly and air_quality_baseline"
        )
    return row_counts


def inspect_and_verify_package(
    package_dir: Path,
    config: dict,
    engine: str = "auto",
    max_package_bytes: int = DEFAULT_MAX_PACKAGE_BYTES,
    max_package_files: int = DEFAULT_MAX_PACKAGE_FILES,
    repo_root: Path = ROOT,
) -> dict:
    """Run official HF checksum + publish gate + strict schema/day/provenance validation."""
    raw_path = Path(package_dir)
    if raw_path.is_symlink():
        raise ValueError(f"Package directory must not be a symlink: {raw_path}")
    pkg = raw_path.resolve()
    if not pkg.is_dir():
        raise FileNotFoundError(f"Package directory not found: {pkg}")

    # Resource limits checked before parsing/loading
    file_count = 0
    total_bytes = 0
    for item in pkg.rglob("*"):
        if item.is_symlink():
            raise ValueError(f"Symlink prohibited inside package: {item}")
        if item.is_file():
            file_count += 1
            total_bytes += item.stat().st_size
            if file_count > max_package_files:
                raise ValueError(f"Package exceeds max_package_files={max_package_files}")
            if total_bytes > max_package_bytes:
                raise ValueError(f"Package exceeds max_package_bytes={max_package_bytes}")

    # Reuse official HF checksum verifier and technical publish gate as-is
    verified_file_count = validate_hf_package(pkg)
    scope_report = check_hf_publish_gate(pkg)

    selection = read_json(pkg / "SELECTION.json")
    provenance = read_json(pkg / "PROVENANCE.json")

    run_id = provenance.get("run_id")
    git_commit = provenance.get("git_commit")
    if not isinstance(run_id, str) or not RUN_ID_RE.fullmatch(run_id):
        raise ValueError(f"Invalid or unsafe PROVENANCE.json run_id: {run_id!r}")
    if not isinstance(git_commit, str) or not re.fullmatch(r"[0-9a-fA-F]{7,40}", git_commit):
        raise ValueError(f"Invalid PROVENANCE.json git_commit: {git_commit!r}")

    aq_day = selection.get("aq_day")
    firms_day = selection.get("firms_day")
    era5_day = selection.get("era5_day")
    _parse_day(aq_day)
    _parse_day(firms_day)
    _parse_day(era5_day)
    if not (aq_day == firms_day == era5_day):
        raise ValueError(
            f"Package target days disagree across sources: aq={aq_day}, firms={firms_day}, era5={era5_day}"
        )

    era5_region = selection.get("era5_region")
    if era5_region not in ("HANOI", "VN_BBOX"):
        raise ValueError(f"Unsupported SELECTION.json era5_region: {era5_region!r}")
    firms_product = selection.get("firms_preferred_product")
    if firms_product not in ("VIIRS_NOAA20_SP", "VIIRS_NOAA20_NRT"):
        raise ValueError(f"Unsupported SELECTION.json firms_preferred_product: {firms_product!r}")

    package_digest = sha(pkg / "SHA256SUMS.txt")
    registry = _table_contracts(repo_root)
    tables_rows = read_curated_tables(pkg / "curated", config, engine=engine, repo_root=repo_root)
    row_counts = _validate_rows_strict(tables_rows, config, registry, expected_day=aq_day)

    # Confirm actual Parquet row counts match SCOPE_REPORT.json
    for table in CURATED_TABLES:
        reported_rows = scope_report["tables"][table]["rows"]
        if row_counts[table] != reported_rows:
            raise ValueError(
                f"{table}: Parquet row count ({row_counts[table]}) disagrees with SCOPE_REPORT.json ({reported_rows})"
            )

    # Verify source digest did not mutate during read
    if sha(pkg / "SHA256SUMS.txt") != package_digest:
        raise ValueError(f"Package SHA256SUMS.txt changed during validation: {pkg}")

    return {
        "package_dir": str(pkg),
        "day_utc": aq_day,
        "run_id": run_id,
        "git_commit": git_commit,
        "package_digest": package_digest,
        "era5_region": era5_region,
        "firms_preferred_product": firms_product,
        "verified_file_count": verified_file_count,
        "total_bytes": total_bytes,
        "row_counts": row_counts,
        "qc_warnings": list(scope_report.get("qc_warnings", [])),
        "tables_rows": tables_rows,
    }


def _default_ledger(window_days: int) -> dict:
    return {
        "protocol": LEDGER_PROTOCOL,
        "window_days": window_days,
        "compatibility": None,
        "last_sequence": 0,
        "days": {},
        "active_window": [],
        "published_snapshots": [],
        "pending_publish": None,
    }


def _load_ledger(state_dir: Path, window_days: int) -> dict:
    ledger_path = state_dir / "ledger.json"
    if not ledger_path.exists():
        return _default_ledger(window_days)
    ledger = read_json(ledger_path)
    if (
        not isinstance(ledger, dict)
        or ledger.get("protocol") != LEDGER_PROTOCOL
        or type(ledger.get("last_sequence")) is not int
        or ledger["last_sequence"] < 0
        or not isinstance(ledger.get("days"), dict)
        or not isinstance(ledger.get("active_window"), list)
        or not isinstance(ledger.get("published_snapshots"), list)
    ):
        raise ValueError(f"Corrupt adapter ledger: {ledger_path}")
    return ledger


def _input_set_digest(active_days: list[str], days_map: dict[str, dict]) -> str:
    payload = [
        {"day_utc": d, "package_digest": days_map[d]["package_digest"], "run_id": days_map[d]["run_id"]}
        for d in sorted(active_days)
    ]
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _reconcile_ledger(state_dir: Path, batches_dir: Path, ledger: dict) -> bool:
    """Reconcile interrupted publish/ledger state against committed batches_dir.

    Returns True if recovery finalized an interrupted publish.
    """
    existing_batches = discover(batches_dir)
    by_seq = {m["sequence"]: (m, p) for m, p in existing_batches}
    pending = ledger.get("pending_publish")
    recovered = False

    if pending is not None:
        p_seq = pending["sequence"]
        p_batch = pending["batch_id"]
        match = by_seq.get(p_seq)
        if match is not None:
            manifest, batch_path = match
            if manifest["batch_id"] != p_batch:
                raise ValueError(
                    f"Pending publish sequence {p_seq} conflicts with existing batch {manifest['batch_id']}"
                )
            if inventory(batch_path) != manifest["files"]:
                raise ValueError(f"Committed snapshot {p_batch} failed checksum inventory during recovery")
            # Publish succeeded before interruption: finalize ledger without republishing!
            ledger["days"] = pending["target_days"]
            ledger["active_window"] = pending["target_active_window"]
            ledger["compatibility"] = pending["target_compatibility"]
            ledger["window_days"] = pending["window_days"]
            ledger["last_sequence"] = p_seq
            ready_sha = sha(batch_path / "ready.json")
            pub_record = {
                "sequence": p_seq,
                "batch_id": p_batch,
                "input_set_digest": pending["input_set_digest"],
                "window_days_included": list(pending["target_active_window"]),
                "row_counts": pending["row_counts"],
                "fire_candidates_count": pending["fire_candidates_count"],
                "ready_sha256": ready_sha,
                "published_at_utc": manifest["completed_at_utc"],
                "recovered_from_pending": True,
            }
            ledger["published_snapshots"].append(pub_record)
            ledger["pending_publish"] = None
            prov_path = state_dir / "provenance" / f"{p_batch}.provenance.json"
            if not prov_path.exists():
                atomic_json(prov_path, {
                    "protocol": LEDGER_PROTOCOL,
                    "batch_id": p_batch,
                    "sequence": p_seq,
                    "ready_sha256": ready_sha,
                    "input_set_digest": pending["input_set_digest"],
                    "window_days_included": list(pending["target_active_window"]),
                    "packages": {
                        d: pending["target_days"][d] for d in pending["target_active_window"]
                    },
                    "row_counts": pending["row_counts"],
                    "fire_candidates_count": pending["fire_candidates_count"],
                    "recovered_from_pending": True,
                })
            atomic_json(state_dir / "ledger.json", ledger)
            recovered = True
        else:
            # Crash happened before atomic rename in publish_snapshot; roll back intent cleanly.
            ledger["pending_publish"] = None
            atomic_json(state_dir / "ledger.json", ledger)

    # Verify no unrecorded higher sequence exists in batches_dir
    max_disk_seq = max(by_seq.keys(), default=0)
    if max_disk_seq > ledger["last_sequence"]:
        raise ValueError(
            f"Sequence conflict: batches_dir has sequence {max_disk_seq} > adapter ledger {ledger['last_sequence']}"
        )
    if ledger["last_sequence"] > 0 and ledger["last_sequence"] in by_seq:
        last_pub = ledger["published_snapshots"][-1] if ledger["published_snapshots"] else None
        if last_pub and by_seq[ledger["last_sequence"]][0]["batch_id"] != last_pub["batch_id"]:
            raise ValueError("Adapter ledger last batch_id disagrees with batches_dir")
    return recovered


def _copy_immutable_slice(verified_pkg: dict, state_dir: Path) -> tuple[str, dict[str, str]]:
    """Persist verified daily curated tables in an immutable digest-addressed slice folder."""
    day_utc = verified_pkg["day_utc"]
    digest_short = verified_pkg["package_digest"][:16]
    rel_slice = f"slices/{day_utc}/{digest_short}"
    dest = state_dir / rel_slice
    src_pkg = Path(verified_pkg["package_dir"])

    if not dest.exists():
        stage = Path(tempfile.mkdtemp(prefix=".slice-stage-", dir=state_dir))
        try:
            for table in CURATED_TABLES:
                shutil.copytree(src_pkg / "curated" / table, stage / "curated" / table)
            for meta in ("SELECTION.json", "SCOPE_REPORT.json", "PROVENANCE.json", "SHA256SUMS.txt"):
                shutil.copy2(src_pkg / meta, stage / meta)
            dest.parent.mkdir(parents=True, exist_ok=True)
            stage.rename(dest)
        finally:
            if stage.exists():
                shutil.rmtree(stage)

    # Verify source digest after copy
    if sha(src_pkg / "SHA256SUMS.txt") != verified_pkg["package_digest"]:
        raise ValueError(f"Source package mutated during slice copy: {src_pkg}")

    slice_hashes = {
        p.relative_to(dest).as_posix(): sha(p)
        for p in sorted(dest.rglob("*"))
        if p.is_file()
    }
    return rel_slice, slice_hashes


def _verify_slice_integrity(state_dir: Path, day_record: dict) -> Path:
    slice_dir = state_dir / day_record["slice_dir"]
    if not slice_dir.is_dir():
        raise FileNotFoundError(f"Missing stored slice directory: {slice_dir}")
    expected = day_record["slice_files_sha256"]
    actual = {
        p.relative_to(slice_dir).as_posix(): sha(p)
        for p in sorted(slice_dir.rglob("*"))
        if p.is_file()
    }
    if actual != expected:
        raise ValueError(f"Stored slice checksum mismatch for day {day_record['day_utc']}: {slice_dir}")
    return slice_dir


def _compute_contiguous_active_window(
    existing_days: dict[str, dict],
    incoming_days: list[str],
    window_days: int,
) -> list[str]:
    """Validate strict contiguity (no silent gaps or stale out-of-window arrivals) and return active days."""
    if type(window_days) is not int or window_days < 1:
        raise ValueError("window_days must be an integer >= 1")

    existing_active = sorted(existing_days.keys())
    if existing_active:
        prev_latest = _parse_day(existing_active[-1])
        prev_window_start = prev_latest - timedelta(days=window_days - 1)
        prev_active_days = [d for d in existing_active if _parse_day(d) >= prev_window_start]
    else:
        prev_active_days = []

    all_candidate = sorted(set(prev_active_days) | set(incoming_days))
    if not all_candidate:
        raise ValueError("No days available to assemble rolling window")

    latest = _parse_day(all_candidate[-1])
    window_start = latest - timedelta(days=window_days - 1)

    # Reject out-of-order incoming day that falls strictly before the new retention window
    for d in incoming_days:
        if _parse_day(d) < window_start:
            raise ValueError(
                f"Out-of-order package day {d} is older than active rolling window "
                f"[{window_start.isoformat()}, {latest.isoformat()}]"
            )

    # Check strict calendar contiguity across all days from earliest active/candidate to latest
    window_days_set = [d for d in all_candidate if _parse_day(d) >= window_start]
    earliest_in_span = _parse_day(window_days_set[0])

    # If previous active days existed and earliest new day jumps past prev_latest + 1 day,
    # detect the gap explicitly even if window_days=1 or 2!
    if prev_active_days:
        prev_max = _parse_day(prev_active_days[-1])
        new_only = sorted(d for d in incoming_days if d not in existing_days)
        if new_only:
            first_new = _parse_day(new_only[0])
            if first_new > prev_max + timedelta(days=1):
                missing = []
                cur = prev_max + timedelta(days=1)
                while cur < first_new:
                    missing.append(cur.isoformat())
                    cur += timedelta(days=1)
                raise ValueError(
                    f"Non-contiguous day gap: cannot jump from {prev_max.isoformat()} to "
                    f"{first_new.isoformat()}; missing UTC day(s): {missing}"
                )

    expected_span = []
    cur = earliest_in_span
    while cur <= latest:
        expected_span.append(cur.isoformat())
        cur += timedelta(days=1)
    missing_in_span = [d for d in expected_span if d not in window_days_set]
    if missing_in_span:
        raise ValueError(
            f"Non-contiguous rolling window [{earliest_in_span.isoformat()}, {latest.isoformat()}]; "
            f"missing UTC day(s): {missing_in_span}"
        )

    return expected_span[-window_days:]


def ingest_and_publish(
    package_dirs: list[Path],
    state_dir: Path,
    batches_dir: Path,
    config_path: Path,
    window_days: int = 2,
    min_window_days: int = 1,
    batch_prefix: str = "hf-rolling",
    allow_revision: bool = False,
    revision_reason: str | None = None,
    engine: str = "auto",
    max_package_bytes: int = DEFAULT_MAX_PACKAGE_BYTES,
    max_package_files: int = DEFAULT_MAX_PACKAGE_FILES,
    repo_root: Path = ROOT,
    on_after_publish=None,
) -> dict:
    """Validate daily HF packages, update bounded rolling window, and publish curated_snapshot_v1."""
    if type(window_days) is not int or window_days < 1:
        raise ValueError("window_days must be an integer >= 1")
    if type(min_window_days) is not int or min_window_days < 1 or min_window_days > window_days:
        raise ValueError("min_window_days must be between 1 and window_days")
    if not BATCH_ID.fullmatch(batch_prefix):
        raise ValueError(f"Invalid batch_prefix: {batch_prefix!r}")
    if allow_revision and (not isinstance(revision_reason, str) or not revision_reason.strip()):
        raise ValueError("--allow-revision requires a non-empty --revision-reason")

    config = validate_config(config_path)
    state_dir = Path(state_dir).resolve()
    batches_dir = Path(batches_dir).resolve()
    if state_dir == batches_dir or state_dir in batches_dir.parents or batches_dir in state_dir.parents:
        raise ValueError("state_dir and batches_dir must be separate directories")
    state_dir.mkdir(parents=True, exist_ok=True)
    batches_dir.mkdir(parents=True, exist_ok=True)

    lock_db = state_dir / ".adapter.sqlite3"
    conn = sqlite3.connect(lock_db, timeout=1)
    try:
        conn.execute("BEGIN IMMEDIATE")
        ledger = _load_ledger(state_dir, window_days)
        recovered = _reconcile_ledger(state_dir, batches_dir, ledger)

        if not package_dirs:
            return {
                "status": "RECONCILED_NOOP" if recovered else "NOOP",
                "recovered": recovered,
                "published": False,
                "sequence": ledger["last_sequence"],
                "active_window": ledger["active_window"],
            }

        # 1. Verify every incoming package BEFORE touching state
        verified_list = []
        for p in package_dirs:
            verified_list.append(
                inspect_and_verify_package(
                    Path(p),
                    config=config,
                    engine=engine,
                    max_package_bytes=max_package_bytes,
                    max_package_files=max_package_files,
                    repo_root=repo_root,
                )
            )
        # Sort by UTC day deterministically
        verified_list.sort(key=lambda item: (item["day_utc"], item["package_digest"]))

        # Check duplicate days inside the same CLI invocation
        seen_call_days: dict[str, str] = {}
        unique_verified = []
        for item in verified_list:
            d = item["day_utc"]
            if d in seen_call_days:
                if seen_call_days[d] == item["package_digest"]:
                    continue  # identical duplicate passed twice -> collapse cleanly
                raise ValueError(f"Conflicting packages for same UTC day {d} in single invocation")
            seen_call_days[d] = item["package_digest"]
            unique_verified.append(item)

        # 2. Compatibility check (region_id, era5_region, science signature)
        sig = _science_signature(config)
        compat = ledger.get("compatibility")
        for item in unique_verified:
            pkg_compat = {
                "region_id": config["integration"]["region_id"],
                "era5_region": item["era5_region"],
                "science_digest": sig,
            }
            if compat is None:
                compat = pkg_compat
            elif compat != pkg_compat:
                raise ValueError(
                    f"Incompatible provenance/config for {item['day_utc']}: "
                    f"expected {compat}, got {pkg_compat}"
                )

        # 3. Classify replays vs revisions vs new days
        new_days_map = dict(ledger["days"])
        incoming_days: list[str] = []
        changed = False
        revisions_applied = []

        for item in unique_verified:
            d = item["day_utc"]
            incoming_days.append(d)
            existing = new_days_map.get(d)
            if existing is not None:
                if existing["package_digest"] == item["package_digest"]:
                    continue  # identical replay -> no-op
                if not allow_revision:
                    raise ValueError(
                        f"Conflicting package digest for UTC day {d}: "
                        f"committed={existing['package_digest'][:16]} incoming={item['package_digest'][:16]}. "
                        "Use explicit --allow-revision with --revision-reason to replace."
                    )
                rel_slice, slice_hashes = _copy_immutable_slice(item, state_dir)
                new_days_map[d] = {
                    "day_utc": d,
                    "run_id": item["run_id"],
                    "git_commit": item["git_commit"],
                    "package_digest": item["package_digest"],
                    "source_path": item["package_dir"],
                    "era5_region": item["era5_region"],
                    "firms_preferred_product": item["firms_preferred_product"],
                    "qc_warnings": item["qc_warnings"],
                    "row_counts": item["row_counts"],
                    "revision": existing.get("revision", 1) + 1,
                    "previous_package_digest": existing["package_digest"],
                    "revision_reason": revision_reason.strip(),
                    "ingested_at_utc": now(),
                    "slice_dir": rel_slice,
                    "slice_files_sha256": slice_hashes,
                }
                changed = True
                revisions_applied.append(d)
            else:
                # Delay slice copy until contiguity passes
                changed = True

        # 4. Contiguity & retention window computation (before mutating slices for brand-new days)
        active_window = _compute_contiguous_active_window(
            ledger["days"], incoming_days, window_days=window_days
        )

        # Now copy slices for genuinely new days
        for item in unique_verified:
            d = item["day_utc"]
            if d not in new_days_map:
                rel_slice, slice_hashes = _copy_immutable_slice(item, state_dir)
                new_days_map[d] = {
                    "day_utc": d,
                    "run_id": item["run_id"],
                    "git_commit": item["git_commit"],
                    "package_digest": item["package_digest"],
                    "source_path": item["package_dir"],
                    "era5_region": item["era5_region"],
                    "firms_preferred_product": item["firms_preferred_product"],
                    "qc_warnings": item["qc_warnings"],
                    "row_counts": item["row_counts"],
                    "revision": 1,
                    "previous_package_digest": None,
                    "revision_reason": None,
                    "ingested_at_utc": now(),
                    "slice_dir": rel_slice,
                    "slice_files_sha256": slice_hashes,
                }

        # 5. Compute input_set_digest and check idempotency
        set_digest = _input_set_digest(active_window, new_days_map)
        last_pub = ledger["published_snapshots"][-1] if ledger["published_snapshots"] else None
        if not changed and last_pub is not None and last_pub["input_set_digest"] == set_digest:
            return {
                "status": "NOOP_IDENTICAL_REPLAY",
                "recovered": recovered,
                "published": False,
                "sequence": ledger["last_sequence"],
                "batch_id": last_pub["batch_id"],
                "active_window": ledger["active_window"],
                "input_set_digest": set_digest,
            }

        # Hold without publishing if fewer than min_window_days are accumulated
        if len(active_window) < min_window_days:
            ledger["days"] = new_days_map
            ledger["active_window"] = active_window
            ledger["compatibility"] = compat
            ledger["window_days"] = window_days
            atomic_json(state_dir / "ledger.json", ledger)
            return {
                "status": "HELD_BELOW_MIN_WINDOW",
                "recovered": recovered,
                "published": False,
                "sequence": ledger["last_sequence"],
                "active_window": active_window,
                "input_set_digest": set_digest,
            }

        # 6. Assemble deterministic union across active_window slices
        registry = _table_contracts(repo_root)
        combined: dict[str, list[dict]] = {t: [] for t in CURATED_TABLES}
        fresh_by_day = {item["day_utc"]: item for item in unique_verified}

        for d in active_window:
            day_rec = new_days_map[d]
            slice_dir = _verify_slice_integrity(state_dir, day_rec)
            if d in fresh_by_day and fresh_by_day[d]["package_digest"] == day_rec["package_digest"]:
                day_tables = fresh_by_day[d]["tables_rows"]
            else:
                day_tables = read_curated_tables(
                    slice_dir / "curated", config, engine=engine, repo_root=repo_root
                )
            for table in CURATED_TABLES:
                combined[table].extend(day_tables[table])

        # Sort deterministically by contract primary key
        for table in CURATED_TABLES:
            key_cols = registry[table]["key"]
            combined[table].sort(key=lambda row: tuple(row[k] for k in key_cols))

        # Validate combined snapshot strictly (no duplicate keys across days, valid schema/parity)
        combined_counts = _validate_rows_strict(combined, config, registry, expected_day=None)

        # Enforce Member 3 runtime caps BEFORE publish
        max_rows = config.get("event_runtime", {}).get("max_rows_per_table", 100000)
        if type(max_rows) is not int or max_rows < 1:
            raise ValueError("max_rows_per_table must be a positive integer")
        for table, count in combined_counts.items():
            if count > max_rows:
                raise ValueError(
                    f"Combined rolling table {table} has {count} rows > max_rows_per_table={max_rows}; "
                    "refusing publish"
                )

        max_fire = config.get("event_runtime", {}).get("max_fire_candidates", 5000)
        if type(max_fire) is not int or max_fire < 1:
            raise ValueError("max_fire_candidates must be a positive integer")
        fire_candidates, _ = filter_fire_candidates(combined["fire_hotspots_context"], config)
        if len(fire_candidates) > max_fire:
            raise ValueError(
                f"Combined rolling fire candidates ({len(fire_candidates)}) > max_fire_candidates={max_fire}; "
                "refusing publish"
            )

        # 7. Record crash-recovery intent BEFORE atomic publish_snapshot()
        next_seq = ledger["last_sequence"] + 1
        span_tag = (
            active_window[0].replace("-", "")
            if len(active_window) == 1
            else f"{active_window[0].replace('-', '')}_{active_window[-1].replace('-', '')}"
        )
        batch_id = f"{batch_prefix}-s{next_seq:04d}-{span_tag}"
        if not BATCH_ID.fullmatch(batch_id):
            raise ValueError(f"Generated batch_id invalid: {batch_id}")

        ledger["pending_publish"] = {
            "sequence": next_seq,
            "batch_id": batch_id,
            "input_set_digest": set_digest,
            "window_days": window_days,
            "target_days": new_days_map,
            "target_active_window": active_window,
            "target_compatibility": compat,
            "row_counts": combined_counts,
            "fire_candidates_count": len(fire_candidates),
        }
        atomic_json(state_dir / "ledger.json", ledger)

        # 8. Stage combined Parquet and publish via existing curated_snapshot_v1 publisher
        stage_curated = Path(tempfile.mkdtemp(prefix=".staging-curated-", dir=state_dir))
        try:
            write_curated_tables(combined, stage_curated, config, engine=engine, repo_root=repo_root)
            manifest = publish_snapshot(stage_curated, batches_dir, batch_id, next_seq)
        finally:
            if stage_curated.exists():
                shutil.rmtree(stage_curated)

        # Optional test-only fault injection point (simulates crash after publish, before ledger commit)
        if on_after_publish is not None:
            on_after_publish(batch_id, next_seq)

        # 9. Commit provenance sidecar and finalize adapter ledger
        ready_sha = sha(batches_dir / batch_id / "ready.json")
        prov_path = state_dir / "provenance" / f"{batch_id}.provenance.json"
        atomic_json(prov_path, {
            "protocol": LEDGER_PROTOCOL,
            "batch_id": batch_id,
            "sequence": next_seq,
            "ready_sha256": ready_sha,
            "input_set_digest": set_digest,
            "window_days": window_days,
            "window_days_included": active_window,
            "packages": {d: new_days_map[d] for d in active_window},
            "row_counts": combined_counts,
            "fire_candidates_count": len(fire_candidates),
            "revisions_applied": revisions_applied,
            "recovered_from_pending": False,
        })

        ledger["days"] = new_days_map
        ledger["active_window"] = active_window
        ledger["compatibility"] = compat
        ledger["window_days"] = window_days
        ledger["last_sequence"] = next_seq
        ledger["published_snapshots"].append({
            "sequence": next_seq,
            "batch_id": batch_id,
            "input_set_digest": set_digest,
            "window_days_included": active_window,
            "row_counts": combined_counts,
            "fire_candidates_count": len(fire_candidates),
            "ready_sha256": ready_sha,
            "published_at_utc": manifest["completed_at_utc"],
            "recovered_from_pending": False,
        })
        ledger["pending_publish"] = None
        atomic_json(state_dir / "ledger.json", ledger)

        return {
            "status": "PUBLISHED",
            "recovered": recovered,
            "published": True,
            "sequence": next_seq,
            "batch_id": batch_id,
            "active_window": active_window,
            "input_set_digest": set_digest,
            "row_counts": combined_counts,
            "fire_candidates_count": len(fire_candidates),
            "ready_sha256": ready_sha,
            "provenance_path": str(prov_path),
            "revisions_applied": revisions_applied,
        }
    finally:
        conn.close()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Offline HF daily package -> bounded rolling curated_snapshot_v1 adapter"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_pub = sub.add_parser(
        "publish",
        help="Validate daily HF package(s), update rolling window, and publish curated_snapshot_v1",
    )
    p_pub.add_argument("--package", action="append", default=[], help="Path to verified daily HF package (repeatable)")
    p_pub.add_argument("--state-dir", required=True, help="Separate adapter ledger & immutable slice workspace")
    p_pub.add_argument("--batches-dir", required=True, help="Target curated_snapshot_v1 batches directory")
    p_pub.add_argument("--config", default="configs/project.yaml", help="Path to project YAML config")
    p_pub.add_argument("--window-days", type=int, default=2, help="Bounded contiguous rolling retention window in UTC days")
    p_pub.add_argument("--min-window-days", type=int, default=1, help="Minimum contiguous days required before publishing")
    p_pub.add_argument("--batch-prefix", default="hf-rolling", help="Prefix for generated snapshot batch IDs")
    p_pub.add_argument("--allow-revision", action="store_true", help="Explicitly allow replacing an existing UTC day with a new verified digest")
    p_pub.add_argument("--revision-reason", default=None, help="Audit reason required when --allow-revision is set")
    p_pub.add_argument("--engine", choices=("auto", "spark", "pyarrow"), default="auto", help="Parquet I/O engine")

    p_rec = sub.add_parser("reconcile", help="Reconcile interrupted publish/ledger state without ingesting new packages")
    p_rec.add_argument("--state-dir", required=True)
    p_rec.add_argument("--batches-dir", required=True)
    p_rec.add_argument("--config", default="configs/project.yaml")
    p_rec.add_argument("--window-days", type=int, default=2)

    p_st = sub.add_parser("status", help="Inspect adapter ledger summary")
    p_st.add_argument("--state-dir", required=True)

    args = parser.parse_args(argv)
    if args.command == "status":
        ledger_path = Path(args.state_dir) / "ledger.json"
        if not ledger_path.exists():
            print(json.dumps({"exists": False, "state_dir": str(args.state_dir)}, indent=2))
            return 0
        print(json.dumps(read_json(ledger_path), indent=2))
        return 0

    config_path = Path(args.config)
    if not config_path.is_absolute():
        config_path = ROOT / config_path

    if args.command == "reconcile":
        res = ingest_and_publish(
            package_dirs=[],
            state_dir=Path(args.state_dir),
            batches_dir=Path(args.batches_dir),
            config_path=config_path,
            window_days=args.window_days,
        )
        print(json.dumps(res, indent=2))
        return 0

    if not args.package:
        parser.error("publish requires at least one --package")

    res = ingest_and_publish(
        package_dirs=[Path(p) for p in args.package],
        state_dir=Path(args.state_dir),
        batches_dir=Path(args.batches_dir),
        config_path=config_path,
        window_days=args.window_days,
        min_window_days=args.min_window_days,
        batch_prefix=args.batch_prefix,
        allow_revision=args.allow_revision,
        revision_reason=args.revision_reason,
        engine=args.engine,
    )
    print(json.dumps(res, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
