"""Automatic Hugging Face Cloud Sync Service (read-only discovery -> Event Pipeline).

Discovers verified Curated processing packages published under a private HF
bucket prefix, performs manifest/metadata-first inspection, safely stages and
checksum-validates each package, runs the official package validator and QC
publish gate, and orchestrates the existing rolling ``hf_adapter`` and
``events.pipeline`` into isolated, config-driven operational namespaces.

Invariants:
- Strictly read-only against Hugging Face (never uploads, modifies, or deletes
  remote objects; never reads or logs credential/token values).
- Never mixes historical (e.g., 2024 / VN_BBOX) and recent (e.g., 2026 / HANOI)
  timelines into a single rolling window.
- Never modifies scientific Event Detection algorithms or QC thresholds.
- Enforces single-writer SQLite locking per operational namespace and durable
  transaction-boundary crash recovery (post-adapter and post-events crashes).
"""
from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timezone
import hashlib
import json
import logging
import math
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import signal
import sqlite3
import sys
import tempfile
import threading
import time
from typing import Any, Callable, Protocol
import uuid

import yaml

from scripts.processing_hf_package import TABLES as PROCESSING_TABLES, validate as validate_hf_package
from scripts.processing_hf_publish_gate import check as check_hf_publish_gate
from src.common.validation import read_json, validate_config, validate_events
from src.events.handoff import TABLES as CURATED_TABLES, atomic_json, discover as discover_batches, now, sha
from src.events.hf_adapter import (
    DEFAULT_MAX_PACKAGE_BYTES,
    DEFAULT_MAX_PACKAGE_FILES,
    RUN_ID_RE,
    ingest_and_publish,
    read_curated_tables,
)
from src.events.pipeline import COLUMNS as PIPELINE_COLUMNS, load_parquet as load_parquet_spark, run_pending

LOG = logging.getLogger(__name__)
ROOT = Path(__file__).resolve().parents[2]

SYNC_STATE_SCHEMA = "cloud_sync_state_v1"
SYNC_CONFIG_SCHEMA = "cloud_sync_config_v1"
REQUIRED_META_FILES = (
    "SELECTION.json",
    "PROVENANCE.json",
    "SCOPE_REPORT.json",
    "SHA256SUMS.txt",
    "INVENTORY.csv",
)
DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
SAFE_BUCKET_RE = re.compile(r"^[^/\s]+/[^/\s]+$")


@dataclass(frozen=True)
class RemoteFileInfo:
    rel_path: str
    remote_key: str
    size: int


@dataclass(frozen=True)
class RemotePackageListing:
    run_id: str
    remote_prefix: str
    files: dict[str, RemoteFileInfo]

    @property
    def total_bytes(self) -> int:
        return sum(f.size for f in self.files.values())

    @property
    def file_count(self) -> int:
        return len(self.files)


@dataclass(frozen=True)
class SyncLimits:
    max_packages_per_cycle: int = 2
    max_files_per_package: int = DEFAULT_MAX_PACKAGE_FILES
    max_bytes_per_package: int = DEFAULT_MAX_PACKAGE_BYTES
    max_total_bytes_per_cycle: int = DEFAULT_MAX_PACKAGE_BYTES
    max_metadata_file_bytes: int = 2 * 1024 * 1024


@dataclass(frozen=True)
class NamespaceSpec:
    name: str
    era5_region: str
    min_day_utc: str
    max_day_utc: str | None
    window_days: int
    min_window_days: int
    batch_prefix: str
    project_config: Path
    staging_dir: Path
    verified_dir: Path
    adapter_state_dir: Path
    batches_dir: Path
    events_dir: Path
    sync_state_dir: Path
    enabled: bool = True
    description: str = ""

    def matches(self, day_utc: str, era5_region: str) -> bool:
        if not self.enabled or era5_region != self.era5_region:
            return False
        d = _parse_day(day_utc)
        if d < _parse_day(self.min_day_utc):
            return False
        if self.max_day_utc is not None and d > _parse_day(self.max_day_utc):
            return False
        return True


@dataclass(frozen=True)
class SyncConfig:
    bucket: str
    prefix: str
    namespaces: tuple[NamespaceSpec, ...]
    limits: SyncLimits = field(default_factory=SyncLimits)
    timeout_seconds: float = 30.0
    max_retries: int = 2
    retry_backoff_seconds: float = 1.0
    watch_interval_seconds: float = 60.0


class RemoteTransport(Protocol):
    transport_name: str

    def list_packages(self, bucket: str, prefix: str, *, timeout_s: float) -> list[RemotePackageListing]:
        ...

    def download_files(
        self,
        bucket: str,
        pairs: list[tuple[str, Path]],
        *,
        timeout_s: float,
    ) -> None:
        ...


class ConcurrentWriterError(RuntimeError):
    """Raised when another sync process holds the namespace writer lock."""


class SyncSecurityError(ValueError):
    """Raised on path traversal, symlink, or unsafe identifier violations."""


def _parse_day(text: str) -> date:
    if not isinstance(text, str) or not DAY_RE.fullmatch(text):
        raise ValueError(f"Invalid UTC day: {text!r}")
    parsed = date.fromisoformat(text)
    if parsed.isoformat() != text:
        raise ValueError(f"Invalid calendar UTC day: {text!r}")
    return parsed


def _validate_rel_posix(rel_path: str) -> PurePosixPath:
    if not isinstance(rel_path, str) or not rel_path or "\\" in rel_path:
        raise SyncSecurityError(f"Unsafe relative path: {rel_path!r}")
    posix = PurePosixPath(rel_path)
    if posix.is_absolute() or posix.as_posix() != rel_path or any(p in ("", ".", "..") for p in posix.parts):
        raise SyncSecurityError(f"Path traversal or non-canonical relative path: {rel_path!r}")
    return posix


def _prefix_ok(prefix: str) -> bool:
    clean = prefix.strip("/")
    return bool(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]*", clean)) and all(
        part not in ("", ".", "..") for part in clean.split("/")
    )


def _resolve_repo_path(raw: str | Path, base: Path) -> Path:
    p = Path(raw)
    return p.resolve() if p.is_absolute() else (base / p).resolve()


def load_sync_config(config_path: Path, *, repo_root: Path = ROOT) -> SyncConfig:
    path = Path(config_path)
    if not path.is_absolute():
        path = (repo_root / path).resolve()
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict) or raw.get("schema_version") != SYNC_CONFIG_SCHEMA:
        raise ValueError(f"Invalid cloud sync config schema in {path}")
    remote = raw.get("remote") or {}
    bucket = str(remote.get("bucket", "")).strip()
    prefix = str(remote.get("prefix", "")).strip().strip("/")
    if not SAFE_BUCKET_RE.fullmatch(bucket) or not _prefix_ok(prefix):
        raise ValueError(f"Invalid remote bucket/prefix: {bucket!r} / {prefix!r}")
    lim = raw.get("limits") or {}
    limits = SyncLimits(
        max_packages_per_cycle=int(lim.get("max_packages_per_cycle", 2)),
        max_files_per_package=int(lim.get("max_files_per_package", DEFAULT_MAX_PACKAGE_FILES)),
        max_bytes_per_package=int(lim.get("max_bytes_per_package", DEFAULT_MAX_PACKAGE_BYTES)),
        max_total_bytes_per_cycle=int(lim.get("max_total_bytes_per_cycle", DEFAULT_MAX_PACKAGE_BYTES)),
        max_metadata_file_bytes=int(lim.get("max_metadata_file_bytes", 2 * 1024 * 1024)),
    )
    if limits.max_packages_per_cycle < 1 or limits.max_files_per_package < 1 or limits.max_bytes_per_package < 1:
        raise ValueError("Sync limits must be positive integers")

    ns_items = raw.get("namespaces")
    if not isinstance(ns_items, list) or not ns_items:
        raise ValueError("At least one namespace must be configured")

    seen_names: set[str] = set()
    specs: list[NamespaceSpec] = []
    for item in ns_items:
        name = str(item["name"]).strip()
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", name) or name in seen_names:
            raise ValueError(f"Invalid or duplicate namespace name: {name!r}")
        seen_names.add(name)
        era5_region = str(item["era5_region"])
        if era5_region not in ("HANOI", "VN_BBOX"):
            raise ValueError(f"Unsupported era5_region in namespace {name}: {era5_region!r}")
        min_d = str(item["min_day_utc"])
        _parse_day(min_d)
        max_d = str(item["max_day_utc"]) if item.get("max_day_utc") is not None else None
        if max_d is not None:
            if _parse_day(max_d) < _parse_day(min_d):
                raise ValueError(f"Namespace {name}: max_day_utc < min_day_utc")
        window_days = int(item.get("window_days", 2))
        min_window_days = int(item.get("min_window_days", 1))
        if window_days < 1 or not (1 <= min_window_days <= window_days):
            raise ValueError(f"Invalid window_days/min_window_days for namespace {name}")
        specs.append(
            NamespaceSpec(
                name=name,
                era5_region=era5_region,
                min_day_utc=min_d,
                max_day_utc=max_d,
                window_days=window_days,
                min_window_days=min_window_days,
                batch_prefix=str(item.get("batch_prefix", "hf-rolling")),
                project_config=_resolve_repo_path(item["project_config"], repo_root),
                staging_dir=_resolve_repo_path(item["staging_dir"], repo_root),
                verified_dir=_resolve_repo_path(item["verified_dir"], repo_root),
                adapter_state_dir=_resolve_repo_path(item["adapter_state_dir"], repo_root),
                batches_dir=_resolve_repo_path(item["batches_dir"], repo_root),
                events_dir=_resolve_repo_path(item["events_dir"], repo_root),
                sync_state_dir=_resolve_repo_path(item["sync_state_dir"], repo_root),
                enabled=bool(item.get("enabled", True)),
                description=str(item.get("description", "")),
            )
        )

    watch_cfg = raw.get("watch") or {}
    return SyncConfig(
        bucket=bucket,
        prefix=prefix,
        namespaces=tuple(specs),
        limits=limits,
        timeout_seconds=float(remote.get("timeout_seconds", 30.0)),
        max_retries=int(remote.get("max_retries", 2)),
        retry_backoff_seconds=float(remote.get("retry_backoff_seconds", 1.0)),
        watch_interval_seconds=float(watch_cfg.get("interval_seconds", 60.0)),
    )


def resolve_hf_read_token(
    explicit_token: str | None = None,
    *,
    env: dict[str, str] | os._Environ[str] | None = None,
    secrets_paths: tuple[Path, ...] | None = None,
    repo_root: Path = ROOT,
) -> tuple[str | None, str]:
    """Resolve strictly read-only Hugging Face credential without leaking token values.

    Precedence (never reads HF_WRITE_TOKEN and never passes tokens via CLI args):
      1. explicit_token argument (testing / programmatic injection)
      2. Env var HF_READ_TOKEN (read-only scoped token)
      3. Env var HF_TOKEN (standard HF token env var)
      4. Gitignored .streamlit/secrets.toml (HF_READ_TOKEN, then HF_TOKEN via stdlib tomllib)
      5. Cached HF CLI login (~/.cache/huggingface/token handled by huggingface_hub when token=None)
    """
    if explicit_token is not None:
        clean = explicit_token.strip()
        return (clean or None), ("explicit_arg" if clean else "cached_hf_cli")

    env_map = os.environ if env is None else env
    for key in ("HF_READ_TOKEN", "HF_TOKEN"):
        val = (env_map.get(key) or "").strip()
        if val:
            return val, f"env:{key}"

    try:
        import tomllib
    except ImportError:
        tomllib = None

    if tomllib is not None:
        candidates = (
            secrets_paths
            if secrets_paths is not None
            else (repo_root / ".streamlit" / "secrets.toml", Path.home() / ".streamlit" / "secrets.toml")
        )
        for spath in candidates:
            if not spath.is_file():
                continue
            try:
                doc = tomllib.loads(spath.read_text(encoding="utf-8"))
            except Exception:
                continue
            if not isinstance(doc, dict):
                continue
            for key in ("HF_READ_TOKEN", "HF_TOKEN"):
                raw = doc.get(key)
                if isinstance(raw, str):
                    val = raw.strip()
                    if val and not val.startswith(("DAN_", "YOUR_", "REPLACE_")):
                        return val, f"streamlit_secrets:{key}"

    return None, "cached_hf_cli"


class HuggingFaceReadOnlyTransport:
    """Strictly read-only Hugging Face bucket transport (never writes or logs tokens)."""

    transport_name = "hf_readonly_live"

    def __init__(
        self,
        *,
        token: str | None = None,
        get_info: Callable | None = None,
        list_tree: Callable | None = None,
        download: Callable | None = None,
        secrets_paths: tuple[Path, ...] | None = None,
    ) -> None:
        # Never expose HF_WRITE_TOKEN; follow documented read-only precedence cleanly.
        self._token, self.credential_source = resolve_hf_read_token(
            token, secrets_paths=secrets_paths
        )
        self._get_info = get_info
        self._list_tree = list_tree
        self._download = download

    def _ops(self) -> tuple[Callable, Callable, Callable]:
        if self._get_info and self._list_tree and self._download:
            return self._get_info, self._list_tree, self._download
        from huggingface_hub import bucket_info, download_bucket_files, list_bucket_tree

        return (
            self._get_info or bucket_info,
            self._list_tree or list_bucket_tree,
            self._download or download_bucket_files,
        )

    def list_packages(self, bucket: str, prefix: str, *, timeout_s: float) -> list[RemotePackageListing]:
        get_info, list_tree, _ = self._ops()
        info = get_info(bucket, token=self._token)
        if getattr(info, "private", None) is not True:
            raise ValueError("Target HF bucket must be private")

        clean = prefix.strip("/") + "/"
        by_run: dict[str, dict[str, RemoteFileInfo]] = {}
        for node in list_tree(bucket, prefix=clean, recursive=True, token=self._token):
            if getattr(node, "type", None) != "file":
                continue
            key = getattr(node, "path", "")
            size = getattr(node, "size", None)
            if not isinstance(key, str) or not key.startswith(clean) or type(size) is not int or size < 0:
                raise ValueError("Unexpected remote bucket node metadata")
            sub = key[len(clean) :]
            if "/" not in sub:
                continue
            run_id, rel = sub.split("/", 1)
            by_run.setdefault(run_id, {})[rel] = RemoteFileInfo(rel_path=rel, remote_key=key, size=size)

        return [
            RemotePackageListing(run_id=rid, remote_prefix=clean + rid, files=files)
            for rid, files in sorted(by_run.items())
        ]

    def download_files(
        self,
        bucket: str,
        pairs: list[tuple[str, Path]],
        *,
        timeout_s: float,
    ) -> None:
        _, _, download = self._ops()
        if not pairs:
            return
        for start in range(0, len(pairs), 40):
            chunk = pairs[start : start + 40]
            for _, dest in chunk:
                dest.parent.mkdir(parents=True, exist_ok=True)
            download(
                bucket,
                files=[(remote_key, str(dest)) for remote_key, dest in chunk],
                token=self._token,
                raise_on_missing_files=True,
            )


class LocalDirectoryTransport:
    """Controlled local-directory remote transport for offline real-package testing."""

    transport_name = "controlled_mock_local"

    def __init__(
        self,
        source_root: Path,
        *,
        allowed_run_ids_file: Path | None = None,
        allowed_run_ids: Callable[[], set[str] | None] | None = None,
    ) -> None:
        self.source_root = Path(source_root).resolve()
        self.allowed_run_ids_file = Path(allowed_run_ids_file).resolve() if allowed_run_ids_file else None
        self.allowed_run_ids_fn = allowed_run_ids

    def _allowed_set(self) -> set[str] | None:
        if self.allowed_run_ids_fn is not None:
            return self.allowed_run_ids_fn()
        if self.allowed_run_ids_file is not None and self.allowed_run_ids_file.is_file():
            doc = json.loads(self.allowed_run_ids_file.read_text(encoding="utf-8"))
            if isinstance(doc, list):
                return {str(x) for x in doc}
            if isinstance(doc, dict) and isinstance(doc.get("run_ids"), list):
                return {str(x) for x in doc["run_ids"]}
        return None

    def list_packages(self, bucket: str, prefix: str, *, timeout_s: float) -> list[RemotePackageListing]:
        if not self.source_root.is_dir():
            return []
        allowed = self._allowed_set()
        clean = prefix.strip("/") + "/"
        listings: list[RemotePackageListing] = []
        for entry in sorted(self.source_root.iterdir()):
            if not entry.is_dir() or entry.name.startswith("."):
                continue
            if allowed is not None and entry.name not in allowed:
                continue
            files: dict[str, RemoteFileInfo] = {}
            for f in sorted(entry.rglob("*")):
                if f.is_file() or f.is_symlink():
                    rel = f.relative_to(entry).as_posix()
                    size = f.lstat().st_size if f.is_symlink() else f.stat().st_size
                    files[rel] = RemoteFileInfo(
                        rel_path=rel,
                        remote_key=clean + entry.name + "/" + rel,
                        size=size,
                    )
            listings.append(RemotePackageListing(run_id=entry.name, remote_prefix=clean + entry.name, files=files))
        return listings

    def download_files(
        self,
        bucket: str,
        pairs: list[tuple[str, Path]],
        *,
        timeout_s: float,
    ) -> None:
        for remote_key, dest in pairs:
            parts = PurePosixPath(remote_key).parts
            # Remote key ends with <run_id>/<rel...> after prefix
            matched_src: Path | None = None
            for idx in range(len(parts)):
                candidate = self.source_root.joinpath(*parts[idx:])
                if candidate.exists() or candidate.is_symlink():
                    matched_src = candidate
                    break
            if matched_src is None:
                raise FileNotFoundError(f"Mock remote file not found: {remote_key}")
            if matched_src.is_symlink():
                raise SyncSecurityError(f"Symlink refused from remote source: {remote_key}")
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(matched_src, dest)


def load_parquet_pyarrow(snapshot: Path, config: dict) -> dict[str, list[dict]]:
    """Contract-verified PyArrow Parquet loader matching pipeline.load_parquet exactly."""
    tables_full = read_curated_tables(
        Path(snapshot),
        config,
        engine="pyarrow",
        repo_root=ROOT,
        require_success=False,
    )
    max_rows = config.get("event_runtime", {}).get("max_rows_per_table", 100000)
    if type(max_rows) is not int or max_rows < 1:
        raise ValueError("max_rows_per_table must be positive integer")
    result: dict[str, list[dict]] = {}
    for table, cols in PIPELINE_COLUMNS.items():
        rows = tables_full[table]
        if len(rows) > max_rows:
            raise ValueError(f"{table}: exceeds max_rows_per_table={max_rows}; no partial output published")
        result[table] = [{c: r[c] for c in cols} for r in rows]
    return result


def _resolve_execution_engine(engine: str) -> str:
    if engine in ("spark", "pyarrow"):
        return engine
    if engine != "auto":
        raise ValueError(f"Unsupported engine: {engine!r}")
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
        return "spark"


def _with_retry(
    fn: Callable[[], Any],
    *,
    max_retries: int,
    backoff_s: float,
    timeout_s: float,
    label: str,
) -> Any:
    last_exc: Exception | None = None
    attempts = max(1, max_retries + 1)
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except (SyncSecurityError, ValueError, FileExistsError):
            raise
        except Exception as exc:
            last_exc = exc
            if attempt >= attempts:
                raise
            LOG.warning("%s failed (attempt %d/%d: %s); retrying...", label, attempt, attempts, type(exc).__name__)
            if backoff_s > 0:
                time.sleep(backoff_s * attempt)
    assert last_exc is not None
    raise last_exc


def _default_sync_state(ns: NamespaceSpec, cfg: SyncConfig, transport_name: str) -> dict[str, Any]:
    return {
        "schema_version": SYNC_STATE_SCHEMA,
        "namespace": ns.name,
        "description": ns.description,
        "era5_region": ns.era5_region,
        "timeline_bounds": {"min_day_utc": ns.min_day_utc, "max_day_utc": ns.max_day_utc},
        "active_rolling_events": {
            "events_path": str(ns.events_dir / "events.json"),
            "event_count": 0,
            "events_sha256": None,
            "active_window_days": [],
            "window_days": ns.window_days,
            "batch_id": None,
            "sequence": 0,
            "is_bounded_rolling_window": True,
            "note": "Bounded rolling window snapshot, not a full longitudinal archive.",
        },
        "archived_batch_history": {
            "history_dir": str(ns.events_dir / "history"),
            "published_batch_count": 0,
            "latest_archived_batch_id": None,
        },
        "source_provenance": {
            "bucket": cfg.bucket,
            "remote_prefix": cfg.prefix,
            "transport_mode": transport_name,
            "packages_in_active_window": [],
        },
        "freshness": {
            "last_poll_utc": None,
            "last_successful_sync_utc": None,
            "last_observed_remote_package": None,
            "last_observed_remote_day_utc": None,
            "last_sync_error": None,
            "last_cycle_status": "INITIALIZED",
        },
        "processed_packages": {},
        "rejected_packages": {},
        "in_flight": None,
    }


def _load_sync_state(ns: NamespaceSpec, cfg: SyncConfig, transport_name: str) -> dict[str, Any]:
    path = ns.sync_state_dir / "sync_state.json"
    if not path.exists():
        return _default_sync_state(ns, cfg, transport_name)
    doc = read_json(path)
    if not isinstance(doc, dict) or doc.get("schema_version") != SYNC_STATE_SCHEMA or doc.get("namespace") != ns.name:
        raise ValueError(f"Corrupt sync_state.json for namespace {ns.name}: {path}")
    return doc


def _save_sync_state(ns: NamespaceSpec, state: dict[str, Any]) -> None:
    atomic_json(ns.sync_state_dir / "sync_state.json", state)


def _acquire_namespace_lock(ns: NamespaceSpec, timeout_s: float = 0.5) -> sqlite3.Connection:
    ns.sync_state_dir.mkdir(parents=True, exist_ok=True)
    db_path = ns.sync_state_dir / ".sync_writer.sqlite3"
    conn = sqlite3.connect(db_path, timeout=timeout_s, isolation_level=None)
    try:
        conn.execute("BEGIN IMMEDIATE")
    except sqlite3.OperationalError as exc:
        conn.close()
        raise ConcurrentWriterError(f"Namespace {ns.name} is locked by another sync writer") from exc
    return conn


def _parse_sha256sums_entries(text: str) -> dict[str, str]:
    entries: dict[str, str] = {}
    for raw_line in text.splitlines():
        if not raw_line.strip():
            continue
        if "  " not in raw_line:
            raise ValueError("Malformed SHA256SUMS.txt line")
        digest, rel = raw_line.split("  ", 1)
        _validate_rel_posix(rel)
        if not SHA256_RE.fullmatch(digest) or rel == "SHA256SUMS.txt" or rel in entries:
            raise ValueError(f"Invalid or duplicate SHA256SUMS entry: {rel!r}")
        entries[rel] = digest
    if not entries:
        raise ValueError("Empty SHA256SUMS.txt")
    return entries


def inspect_remote_package_metadata(
    listing: RemotePackageListing,
    transport: RemoteTransport,
    cfg: SyncConfig,
) -> dict[str, Any]:
    """Metadata-first inspection before downloading full Parquet payloads."""
    run_id = listing.run_id
    if not RUN_ID_RE.fullmatch(run_id):
        return {"run_id": run_id, "decision": "REJECTED", "reason": "UNSAFE_RUN_ID"}

    # Validate all listed relative paths for traversal before touching disk
    for rel in listing.files:
        try:
            _validate_rel_posix(rel)
        except SyncSecurityError:
            return {"run_id": run_id, "decision": "REJECTED", "reason": f"UNSAFE_REMOTE_PATH:{rel}"}

    missing_meta = [f for f in REQUIRED_META_FILES if f not in listing.files]
    if missing_meta:
        return {
            "run_id": run_id,
            "decision": "IGNORED_LEGACY_INCOMPLETE",
            "reason": "MISSING_REQUIRED_METADATA:" + ",".join(missing_meta),
        }

    if listing.file_count > cfg.limits.max_files_per_package:
        return {
            "run_id": run_id,
            "decision": "REJECTED",
            "reason": f"EXCEEDS_MAX_FILES:{listing.file_count}>{cfg.limits.max_files_per_package}",
        }
    if listing.total_bytes > cfg.limits.max_bytes_per_package:
        return {
            "run_id": run_id,
            "decision": "REJECTED",
            "reason": f"EXCEEDS_MAX_BYTES:{listing.total_bytes}>{cfg.limits.max_bytes_per_package}",
        }
    for meta_name in REQUIRED_META_FILES:
        if listing.files[meta_name].size > cfg.limits.max_metadata_file_bytes:
            return {
                "run_id": run_id,
                "decision": "REJECTED",
                "reason": f"OVERSIZED_METADATA:{meta_name}",
            }

    with tempfile.TemporaryDirectory(prefix="cloud-sync-meta-") as tmp_str:
        tmp = Path(tmp_str)
        pairs = [(listing.files[m].remote_key, tmp / m) for m in REQUIRED_META_FILES]
        _with_retry(
            lambda: transport.download_files(cfg.bucket, pairs, timeout_s=cfg.timeout_seconds),
            max_retries=cfg.max_retries,
            backoff_s=cfg.retry_backoff_seconds,
            timeout_s=cfg.timeout_seconds,
            label=f"meta-download:{run_id}",
        )
        # Verify downloaded metadata byte sizes match listing (reject partial download)
        for m in REQUIRED_META_FILES:
            local_m = tmp / m
            if not local_m.is_file() or local_m.stat().st_size != listing.files[m].size:
                return {"run_id": run_id, "decision": "REJECTED", "reason": f"PARTIAL_METADATA_DOWNLOAD:{m}"}

        try:
            selection = read_json(tmp / "SELECTION.json")
            provenance = read_json(tmp / "PROVENANCE.json")
            scope_report = read_json(tmp / "SCOPE_REPORT.json")
            sums_entries = _parse_sha256sums_entries((tmp / "SHA256SUMS.txt").read_text(encoding="utf-8"))
        except Exception as exc:
            return {"run_id": run_id, "decision": "REJECTED", "reason": f"MALFORMED_METADATA:{type(exc).__name__}"}

        # Never treat SHA256SUMS.txt existence alone as package completeness:
        # every file listed in SHA256SUMS.txt must exist in remote listing (exact set match)!
        listed_files = set(listing.files.keys())
        expected_files = set(sums_entries.keys()) | {"SHA256SUMS.txt"}
        if listed_files != expected_files:
            missing_listed = sorted(expected_files - listed_files)
            extra_listed = sorted(listed_files - expected_files)
            return {
                "run_id": run_id,
                "decision": "REJECTED",
                "reason": f"INCOMPLETE_OR_MISMATCHED_REMOTE_INVENTORY:missing={len(missing_listed)},extra={len(extra_listed)}",
            }

        prov_run_id = provenance.get("run_id")
        git_commit = provenance.get("git_commit")
        if prov_run_id != run_id or not isinstance(git_commit, str) or not re.fullmatch(r"[0-9a-fA-F]{7,40}", git_commit):
            return {"run_id": run_id, "decision": "REJECTED", "reason": "INVALID_PROVENANCE"}

        aq_day = selection.get("aq_day")
        firms_day = selection.get("firms_day")
        era5_day = selection.get("era5_day")
        era5_region = selection.get("era5_region")
        firms_product = selection.get("firms_preferred_product")
        try:
            _parse_day(aq_day)
            _parse_day(firms_day)
            _parse_day(era5_day)
        except ValueError:
            return {"run_id": run_id, "decision": "REJECTED", "reason": "INVALID_TARGET_DAY"}
        if not (aq_day == firms_day == era5_day):
            return {"run_id": run_id, "decision": "REJECTED", "reason": "DISAGREEING_SOURCE_DAYS"}
        if era5_region not in ("HANOI", "VN_BBOX"):
            return {"run_id": run_id, "decision": "REJECTED", "reason": "UNSUPPORTED_ERA5_REGION"}
        if firms_product not in ("VIIRS_NOAA20_SP", "VIIRS_NOAA20_NRT"):
            return {"run_id": run_id, "decision": "REJECTED", "reason": "UNSUPPORTED_FIRMS_PRODUCT"}

        # Pre-check 6-table scope report contract before downloading Parquet
        expected_tables = {t for names in PROCESSING_TABLES.values() for t in names}
        tables = scope_report.get("tables")
        if not isinstance(tables, dict) or set(tables.keys()) != expected_tables:
            return {"run_id": run_id, "decision": "REJECTED", "reason": "INCOMPLETE_SCOPE_REPORT"}
        for t in expected_tables:
            rec = tables[t]
            if not isinstance(rec, dict) or type(rec.get("rows")) is not int or rec["rows"] < 1:
                return {"run_id": run_id, "decision": "REJECTED", "reason": f"EMPTY_OR_INVALID_TABLE:{t}"}
        for ctx_t in ("air_quality_context_hourly", "fire_hotspots_context"):
            matched = tables[ctx_t].get("weather_matched_rows")
            if type(matched) is not int or matched < 1 or matched > tables[ctx_t]["rows"]:
                return {"run_id": run_id, "decision": "REJECTED", "reason": f"INVALID_WEATHER_COVERAGE:{ctx_t}"}

        package_digest = sha(tmp / "SHA256SUMS.txt")
        manifest_checksums = selection.get("manifest_checksums")
        source_input_digest = (
            hashlib.sha256(json.dumps(manifest_checksums, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
            if isinstance(manifest_checksums, dict)
            else None
        )

        return {
            "run_id": run_id,
            "decision": "CANDIDATE",
            "reason": "METADATA_OK",
            "day_utc": aq_day,
            "era5_region": era5_region,
            "firms_preferred_product": firms_product,
            "git_commit": git_commit,
            "package_digest": package_digest,
            "source_input_digest": source_input_digest,
            "file_count": listing.file_count,
            "total_bytes": listing.total_bytes,
            "listing": listing,
        }


def download_and_verify_package(
    candidate: dict[str, Any],
    ns: NamespaceSpec,
    transport: RemoteTransport,
    cfg: SyncConfig,
) -> tuple[Path, float]:
    """Download package into isolated staging, validate SHA-256 + QC gate, promote to verified."""
    t0 = time.perf_counter()
    run_id = candidate["run_id"]
    pkg_digest = candidate["package_digest"]
    listing: RemotePackageListing = candidate["listing"]

    verified_target = ns.verified_dir / f"{run_id}__{pkg_digest[:12]}"
    if verified_target.is_dir():
        # Re-verify cached package before trusting it
        validate_hf_package(verified_target)
        check_hf_publish_gate(verified_target)
        if sha(verified_target / "SHA256SUMS.txt") == pkg_digest:
            return verified_target, time.perf_counter() - t0
        raise ValueError(f"Cached verified package digest mismatch: {verified_target}")

    ns.staging_dir.mkdir(parents=True, exist_ok=True)
    ns.verified_dir.mkdir(parents=True, exist_ok=True)
    stage_dir = ns.staging_dir / f".stage-{run_id}-{uuid.uuid4().hex[:10]}"
    stage_dir.mkdir(parents=True, exist_ok=False)

    try:
        pairs: list[tuple[str, Path]] = []
        for rel, finfo in sorted(listing.files.items()):
            posix = _validate_rel_posix(rel)
            dest = stage_dir.joinpath(*posix.parts)
            resolved_parent = dest.parent.resolve()
            if not resolved_parent.is_relative_to(stage_dir.resolve()):
                raise SyncSecurityError(f"Staged target escapes staging_dir: {rel}")
            pairs.append((finfo.remote_key, dest))

        _with_retry(
            lambda: transport.download_files(cfg.bucket, pairs, timeout_s=cfg.timeout_seconds),
            max_retries=cfg.max_retries,
            backoff_s=cfg.retry_backoff_seconds,
            timeout_s=cfg.timeout_seconds,
            label=f"package-download:{run_id}",
        )

        # Strict post-download completeness, symlink, and byte-size checks
        stage_resolved = stage_dir.resolve()
        actual_files: dict[str, Path] = {}
        total_downloaded = 0
        for item in sorted(stage_dir.rglob("*")):
            if item.is_symlink():
                raise SyncSecurityError(f"Symlink detected in downloaded staging: {item}")
            if item.is_file():
                rel = item.relative_to(stage_dir).as_posix()
                if not item.resolve().is_relative_to(stage_resolved):
                    raise SyncSecurityError(f"Downloaded file escapes staging root: {rel}")
                actual_files[rel] = item
                total_downloaded += item.stat().st_size

        if set(actual_files.keys()) != set(listing.files.keys()):
            raise ValueError(
                f"Partial download detected for {run_id}: expected {len(listing.files)} files, got {len(actual_files)}"
            )
        for rel, fpath in actual_files.items():
            if fpath.stat().st_size != listing.files[rel].size:
                raise ValueError(
                    f"Partial/corrupt file size for {run_id}/{rel}: "
                    f"expected {listing.files[rel].size}, got {fpath.stat().st_size}"
                )
        if total_downloaded > cfg.limits.max_bytes_per_package:
            raise ValueError(f"Downloaded package exceeds byte cap: {total_downloaded}")

        # Run official SHA256SUMS validator and technical QC publish gate
        validate_hf_package(stage_dir)
        check_hf_publish_gate(stage_dir)
        if sha(stage_dir / "SHA256SUMS.txt") != pkg_digest:
            raise ValueError(f"Package SHA256SUMS.txt mutated between metadata check and download: {run_id}")

        # Atomic promotion into verified directory
        try:
            stage_dir.rename(verified_target)
        except FileExistsError:
            # Another check already verified identical digest
            validate_hf_package(verified_target)
            check_hf_publish_gate(verified_target)
        return verified_target, time.perf_counter() - t0
    finally:
        if stage_dir.exists():
            shutil.rmtree(stage_dir, ignore_errors=True)


def _refresh_state_from_disk(ns: NamespaceSpec, state: dict[str, Any], transport_name: str) -> None:
    """Populate active_rolling_events, archived_batch_history, and source_provenance from authoritative files."""
    ledger_path = ns.adapter_state_dir / "ledger.json"
    ledger = read_json(ledger_path) if ledger_path.is_file() else None
    ckpt_path = ns.events_dir / "checkpoint.json"
    ckpt = read_json(ckpt_path) if ckpt_path.is_file() else None
    events_path = ns.events_dir / "events.json"

    events_sha = sha(events_path) if events_path.is_file() else None
    event_count = 0
    if ckpt and isinstance(ckpt.get("event_count"), int):
        event_count = ckpt["event_count"]
    elif events_path.is_file():
        loaded = read_json(events_path)
        event_count = len(loaded) if isinstance(loaded, list) else 0

    active_days = list(ledger.get("active_window", [])) if ledger else []
    pkgs_active = []
    if ledger and isinstance(ledger.get("days"), dict):
        for d in active_days:
            rec = ledger["days"].get(d)
            if rec:
                pkgs_active.append(
                    {
                        "day_utc": d,
                        "run_id": rec.get("run_id"),
                        "package_digest": rec.get("package_digest"),
                        "git_commit": rec.get("git_commit"),
                        "era5_region": rec.get("era5_region"),
                        "firms_preferred_product": rec.get("firms_preferred_product"),
                    }
                )

    history_dir = ns.events_dir / "history"
    archived_batches = sorted(p.name for p in history_dir.iterdir() if p.is_dir()) if history_dir.is_dir() else []

    state["active_rolling_events"] = {
        "events_path": str(events_path),
        "event_count": event_count,
        "events_sha256": events_sha,
        "active_window_days": active_days,
        "window_days": ns.window_days,
        "batch_id": ckpt.get("batch_id") if ckpt else None,
        "sequence": ckpt.get("sequence", 0) if ckpt else 0,
        "is_bounded_rolling_window": True,
        "note": "Bounded rolling window snapshot, not a full longitudinal archive.",
    }
    state["archived_batch_history"] = {
        "history_dir": str(history_dir),
        "published_batch_count": len(archived_batches),
        "latest_archived_batch_id": archived_batches[-1] if archived_batches else None,
    }
    state["source_provenance"]["transport_mode"] = transport_name
    state["source_provenance"]["packages_in_active_window"] = pkgs_active


def _reconcile_namespace_boundaries(
    ns: NamespaceSpec,
    state: dict[str, Any],
    project_cfg: dict,
    *,
    engine: str,
    transport_name: str,
) -> dict[str, Any]:
    """Recover cleanly from crashes at all three transaction boundaries.

    Boundary 1: Crash after hf_adapter published batch, before ledger commit.
    Boundary 2: Crash after hf_adapter committed ledger, before Event Pipeline ran.
    Boundary 3: Crash after Event Pipeline committed events.json + checkpoint.json,
                before sync_state.json cursor committed.
    """
    recovered_adapter = False
    recovered_events = 0
    recovered_cursor = False

    # Boundary 1: Reconcile hf_adapter pending_publish if adapter_state exists
    if (ns.adapter_state_dir / "ledger.json").is_file() or discover_batches(ns.batches_dir):
        rec = ingest_and_publish(
            package_dirs=[],
            state_dir=ns.adapter_state_dir,
            batches_dir=ns.batches_dir,
            config_path=ns.project_config,
            window_days=ns.window_days,
            min_window_days=ns.min_window_days,
            batch_prefix=ns.batch_prefix,
            engine=engine,
            repo_root=ROOT,
        )
        recovered_adapter = bool(rec.get("recovered"))

    # Boundary 2: Run pending Event Pipeline batches if batches_dir is ahead of checkpoint.json
    batches = discover_batches(ns.batches_dir)
    ckpt_path = ns.events_dir / "checkpoint.json"
    ckpt = read_json(ckpt_path) if ckpt_path.is_file() else None
    ckpt_seq = ckpt.get("sequence", 0) if isinstance(ckpt, dict) else 0
    max_batch_seq = max((m["sequence"] for m, _ in batches), default=0)
    if max_batch_seq > ckpt_seq:
        loader = load_parquet_spark if engine == "spark" else load_parquet_pyarrow
        recovered_events = run_pending(ns.batches_dir, ns.events_dir, project_cfg, loader=loader)

    # Boundary 3: Finalize sync_state.json if in_flight already committed to ledger + checkpoint + events.json
    in_flight = state.get("in_flight")
    if isinstance(in_flight, dict):
        ledger_path = ns.adapter_state_dir / "ledger.json"
        ledger = read_json(ledger_path) if ledger_path.is_file() else None
        ckpt = read_json(ckpt_path) if ckpt_path.is_file() else None
        events_path = ns.events_dir / "events.json"
        if (
            ledger
            and ckpt
            and events_path.is_file()
            and sha(events_path) == ckpt.get("events_sha256")
            and ledger.get("last_sequence") == ckpt.get("sequence")
        ):
            day_rec = (ledger.get("days") or {}).get(in_flight.get("day_utc"))
            if day_rec and day_rec.get("package_digest") == in_flight.get("package_digest"):
                run_id = in_flight["run_id"]
                state["processed_packages"][run_id] = {
                    "run_id": run_id,
                    "day_utc": in_flight["day_utc"],
                    "package_digest": in_flight["package_digest"],
                    "batch_id": ckpt["batch_id"],
                    "sequence": ckpt["sequence"],
                    "events_sha256": ckpt["events_sha256"],
                    "event_count": ckpt["event_count"],
                    "completed_at_utc": now(),
                    "recovered_from_in_flight": True,
                }
                state["freshness"]["last_successful_sync_utc"] = now()
                state["freshness"]["last_sync_error"] = None
                state["in_flight"] = None
                recovered_cursor = True
        if not recovered_cursor:
            # Crash happened before ledger/checkpoint committed; clear stale in_flight so next cycle retries safely.
            state["in_flight"] = None

    _refresh_state_from_disk(ns, state, transport_name)
    if recovered_adapter or recovered_events or recovered_cursor or in_flight is not None:
        _save_sync_state(ns, state)

    return {
        "recovered_adapter": recovered_adapter,
        "recovered_events": recovered_events,
        "recovered_cursor": recovered_cursor,
    }


def _classify_namespace_candidates(
    ns: NamespaceSpec,
    candidates: list[dict[str, Any]],
    state: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Order by (day_utc, package_digest, run_id), filter replays, block conflicts."""
    ledger_path = ns.adapter_state_dir / "ledger.json"
    ledger = read_json(ledger_path) if ledger_path.is_file() else None
    committed_days = (ledger.get("days") or {}) if isinstance(ledger, dict) else {}

    matching = [c for c in candidates if ns.matches(c["day_utc"], c["era5_region"])]
    matching.sort(key=lambda c: (c["day_utc"], c["package_digest"], c["run_id"]))

    # Group by day_utc to detect identical duplicates vs unapproved conflicts
    by_day: dict[str, list[dict[str, Any]]] = {}
    for item in matching:
        by_day.setdefault(item["day_utc"], []).append(item)

    actionable: list[dict[str, Any]] = []
    skipped_or_blocked: list[dict[str, Any]] = []

    for day_utc in sorted(by_day.keys()):
        day_items = by_day[day_utc]
        unique_digests = sorted({c["package_digest"] for c in day_items})
        if len(unique_digests) > 1:
            for c in day_items:
                skipped_or_blocked.append(
                    {
                        "run_id": c["run_id"],
                        "day_utc": day_utc,
                        "package_digest": c["package_digest"],
                        "action": "BLOCKED",
                        "reason": "CONFLICTING_REMOTE_PACKAGES_SAME_DAY",
                    }
                )
            continue

        chosen = day_items[0]
        for dup in day_items[1:]:
            skipped_or_blocked.append(
                {
                    "run_id": dup["run_id"],
                    "day_utc": day_utc,
                    "package_digest": dup["package_digest"],
                    "action": "SKIPPED_IDENTICAL_DUPLICATE",
                    "reason": f"DUPLICATE_OF:{chosen['run_id']}",
                }
            )

        existing = committed_days.get(day_utc)
        if existing is not None:
            if existing.get("package_digest") == chosen["package_digest"]:
                skipped_or_blocked.append(
                    {
                        "run_id": chosen["run_id"],
                        "day_utc": day_utc,
                        "package_digest": chosen["package_digest"],
                        "action": "SKIPPED_ALREADY_PROCESSED",
                        "reason": "IDENTICAL_REPLAY",
                    }
                )
            else:
                skipped_or_blocked.append(
                    {
                        "run_id": chosen["run_id"],
                        "day_utc": day_utc,
                        "package_digest": chosen["package_digest"],
                        "action": "BLOCKED",
                        "reason": "UNAPPROVED_SOURCE_REVISION",
                    }
                )
            continue

        # Already marked completed in sync_state with identical digest (defensive double-check)
        prev_proc = state.get("processed_packages", {}).get(chosen["run_id"])
        if prev_proc and prev_proc.get("package_digest") == chosen["package_digest"]:
            skipped_or_blocked.append(
                {
                    "run_id": chosen["run_id"],
                    "day_utc": day_utc,
                    "package_digest": chosen["package_digest"],
                    "action": "SKIPPED_ALREADY_PROCESSED",
                    "reason": "CURSOR_ALREADY_COMMITTED",
                }
            )
            continue

        actionable.append(chosen)

    return actionable, skipped_or_blocked


def run_sync_cycle(
    cfg: SyncConfig,
    transport: RemoteTransport,
    *,
    mode: str = "once",
    engine: str = "auto",
    namespace_filter: str | None = None,
    fault_hook: Callable[[str, dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Execute one discovery/plan or full sync cycle across configured namespaces."""
    if mode not in ("plan", "once"):
        raise ValueError(f"Unsupported cycle mode: {mode!r}")
    resolved_engine = _resolve_execution_engine(engine)
    cycle_start = time.perf_counter()

    # 1. Discover remote packages & inspect metadata first
    t_disc0 = time.perf_counter()
    listings = _with_retry(
        lambda: transport.list_packages(cfg.bucket, cfg.prefix, timeout_s=cfg.timeout_seconds),
        max_retries=cfg.max_retries,
        backoff_s=cfg.retry_backoff_seconds,
        timeout_s=cfg.timeout_seconds,
        label="remote-discovery",
    )
    inspected = [inspect_remote_package_metadata(item, transport, cfg) for item in listings]
    discovery_s = time.perf_counter() - t_disc0

    candidates = [x for x in inspected if x["decision"] == "CANDIDATE"]
    rejected_or_ignored = [x for x in inspected if x["decision"] != "CANDIDATE"]

    ns_results: dict[str, Any] = {}
    selected_namespaces = [
        ns for ns in cfg.namespaces if ns.enabled and (namespace_filter is None or ns.name == namespace_filter)
    ]

    for ns in selected_namespaces:
        conn = _acquire_namespace_lock(ns)
        try:
            project_cfg = validate_config(ns.project_config)
            state = _load_sync_state(ns, cfg, transport.transport_name)
            recovery = _reconcile_namespace_boundaries(
                ns, state, project_cfg, engine=resolved_engine, transport_name=transport.transport_name
            )

            ns_matching_all = sorted(
                [c for c in candidates if ns.matches(c["day_utc"], c["era5_region"])],
                key=lambda c: (c["day_utc"], c["package_digest"], c["run_id"]),
            )
            state["freshness"]["last_poll_utc"] = now()
            if ns_matching_all:
                latest_obs = ns_matching_all[-1]
                state["freshness"]["last_observed_remote_package"] = latest_obs["run_id"]
                state["freshness"]["last_observed_remote_day_utc"] = latest_obs["day_utc"]

            # Record rejected packages visible globally if they are invalid (never overwrites good events)
            for rej in rejected_or_ignored:
                if rej["decision"] == "REJECTED":
                    state["rejected_packages"][rej["run_id"]] = {
                        "reason": rej["reason"],
                        "observed_at_utc": now(),
                    }

            actionable, skipped_or_blocked = _classify_namespace_candidates(ns, candidates, state)
            blocked_items = [x for x in skipped_or_blocked if x["action"] == "BLOCKED"]

            if mode == "plan":
                state["freshness"]["last_cycle_status"] = (
                    "PLAN_READY" if actionable else ("PLAN_BLOCKED" if blocked_items else "PLAN_UP_TO_DATE")
                )
                _save_sync_state(ns, state)
                ns_results[ns.name] = {
                    "namespace": ns.name,
                    "mode": "plan",
                    "recovery": recovery,
                    "actionable": [
                        {
                            "run_id": c["run_id"],
                            "day_utc": c["day_utc"],
                            "era5_region": c["era5_region"],
                            "package_digest": c["package_digest"],
                            "total_bytes": c["total_bytes"],
                        }
                        for c in actionable[: cfg.limits.max_packages_per_cycle]
                    ],
                    "skipped_or_blocked": skipped_or_blocked,
                    "rejected_or_ignored_remote": [
                        {"run_id": r["run_id"], "decision": r["decision"], "reason": r["reason"]}
                        for r in rejected_or_ignored
                    ],
                }
                continue

            # mode == "once": bounded download + adapter + Event Pipeline per actionable package
            processed_this_cycle: list[dict[str, Any]] = []
            errors_this_cycle: list[dict[str, Any]] = []
            bytes_used_cycle = 0

            for cand in actionable[: cfg.limits.max_packages_per_cycle]:
                run_id = cand["run_id"]
                day_utc = cand["day_utc"]
                pkg_digest = cand["package_digest"]
                if bytes_used_cycle + cand["total_bytes"] > cfg.limits.max_total_bytes_per_cycle:
                    skipped_or_blocked.append(
                        {
                            "run_id": run_id,
                            "day_utc": day_utc,
                            "action": "DEFERRED_BYTE_BUDGET",
                            "reason": "CYCLE_TOTAL_BYTE_LIMIT",
                        }
                    )
                    break

                try:
                    verified_dir, dl_val_s = download_and_verify_package(cand, ns, transport, cfg)
                    bytes_used_cycle += cand["total_bytes"]

                    # Record in-flight cursor intent BEFORE adapter/event execution
                    state["in_flight"] = {
                        "run_id": run_id,
                        "day_utc": day_utc,
                        "package_digest": pkg_digest,
                        "verified_dir": str(verified_dir),
                        "started_at_utc": now(),
                    }
                    _save_sync_state(ns, state)

                    t_ad0 = time.perf_counter()
                    adapter_res = ingest_and_publish(
                        package_dirs=[verified_dir],
                        state_dir=ns.adapter_state_dir,
                        batches_dir=ns.batches_dir,
                        config_path=ns.project_config,
                        window_days=ns.window_days,
                        min_window_days=ns.min_window_days,
                        batch_prefix=ns.batch_prefix,
                        allow_revision=False,
                        engine=resolved_engine,
                        max_package_bytes=cfg.limits.max_bytes_per_package,
                        max_package_files=cfg.limits.max_files_per_package,
                        repo_root=ROOT,
                    )
                    adapter_s = time.perf_counter() - t_ad0

                    if fault_hook is not None:
                        fault_hook("after_adapter", {"run_id": run_id, "adapter": adapter_res})

                    t_ev0 = time.perf_counter()
                    loader = load_parquet_spark if resolved_engine == "spark" else load_parquet_pyarrow
                    new_batches = run_pending(ns.batches_dir, ns.events_dir, project_cfg, loader=loader)
                    event_s = time.perf_counter() - t_ev0

                    if fault_hook is not None:
                        fault_hook("after_events", {"run_id": run_id, "new_batches": new_batches})

                    # Verify Event Pipeline checkpoint & output before committing sync cursor!
                    ckpt_path = ns.events_dir / "checkpoint.json"
                    events_path = ns.events_dir / "events.json"
                    if not ckpt_path.is_file() or not events_path.is_file():
                        raise RuntimeError("Event Pipeline completed without checkpoint.json or events.json")
                    ckpt = read_json(ckpt_path)
                    actual_sha = sha(events_path)
                    if actual_sha != ckpt.get("events_sha256"):
                        raise RuntimeError("events.json SHA-256 disagrees with checkpoint.json")
                    if adapter_res.get("published") and ckpt.get("sequence") != adapter_res.get("sequence"):
                        raise RuntimeError(
                            f"Checkpoint sequence ({ckpt.get('sequence')}) != adapter sequence ({adapter_res.get('sequence')})"
                        )
                    validate_events(read_json(events_path))

                    state["processed_packages"][run_id] = {
                        "run_id": run_id,
                        "day_utc": day_utc,
                        "package_digest": pkg_digest,
                        "batch_id": ckpt["batch_id"],
                        "sequence": ckpt["sequence"],
                        "events_sha256": actual_sha,
                        "event_count": ckpt["event_count"],
                        "completed_at_utc": now(),
                        "recovered_from_in_flight": False,
                    }
                    state["in_flight"] = None
                    state["freshness"]["last_successful_sync_utc"] = now()
                    state["freshness"]["last_sync_error"] = None
                    _refresh_state_from_disk(ns, state, transport.transport_name)
                    _save_sync_state(ns, state)

                    processed_this_cycle.append(
                        {
                            "run_id": run_id,
                            "day_utc": day_utc,
                            "package_digest": pkg_digest,
                            "adapter_status": adapter_res.get("status"),
                            "batch_id": ckpt["batch_id"],
                            "sequence": ckpt["sequence"],
                            "event_count": ckpt["event_count"],
                            "events_sha256": actual_sha,
                            "download_validate_s": round(dl_val_s, 4),
                            "adapter_s": round(adapter_s, 4),
                            "event_pipeline_s": round(event_s, 4),
                        }
                    )
                except Exception as exc:
                    err_msg = f"{type(exc).__name__}: {str(exc)[:300]}"
                    state["freshness"]["last_sync_error"] = {
                        "run_id": run_id,
                        "day_utc": day_utc,
                        "error": err_msg,
                        "at_utc": now(),
                    }
                    state["rejected_packages"][run_id] = {
                        "day_utc": day_utc,
                        "reason": err_msg,
                        "observed_at_utc": now(),
                    }
                    if "FAULT_INJECTED" not in str(exc):
                        # Only clear in_flight for handled validation/runtime errors, not abrupt simulated crash
                        state["in_flight"] = None
                    _refresh_state_from_disk(ns, state, transport.transport_name)
                    _save_sync_state(ns, state)
                    errors_this_cycle.append({"run_id": run_id, "day_utc": day_utc, "error": err_msg})
                    if fault_hook is not None and "FAULT_INJECTED" in str(exc):
                        raise
                    # Stop advancing this namespace on a contiguity/gap or validation failure (never silently skip days!)
                    break

            if blocked_items and not processed_this_cycle and not errors_this_cycle:
                state["freshness"]["last_sync_error"] = {
                    "run_id": blocked_items[0]["run_id"],
                    "day_utc": blocked_items[0]["day_utc"],
                    "error": blocked_items[0]["reason"],
                    "at_utc": now(),
                }
            state["freshness"]["last_cycle_status"] = (
                "SYNCED"
                if processed_this_cycle
                else ("ERROR" if errors_this_cycle else ("BLOCKED" if blocked_items else "NOOP_UP_TO_DATE"))
            )
            _refresh_state_from_disk(ns, state, transport.transport_name)
            _save_sync_state(ns, state)

            ns_results[ns.name] = {
                "namespace": ns.name,
                "mode": "once",
                "status": state["freshness"]["last_cycle_status"],
                "recovery": recovery,
                "processed": processed_this_cycle,
                "skipped_or_blocked": skipped_or_blocked,
                "errors": errors_this_cycle,
                "active_rolling_events": state["active_rolling_events"],
            }
        finally:
            conn.close()

    return {
        "schema_version": "cloud_sync_cycle_v1",
        "mode": mode,
        "engine": resolved_engine,
        "transport": transport.transport_name,
        "discovery_s": round(discovery_s, 4),
        "total_cycle_s": round(time.perf_counter() - cycle_start, 4),
        "remote_listings_count": len(listings),
        "remote_candidates_count": len(candidates),
        "remote_rejected_or_ignored": [
            {"run_id": r["run_id"], "decision": r["decision"], "reason": r["reason"]}
            for r in rejected_or_ignored
        ],
        "namespaces": ns_results,
    }


def collect_status(cfg: SyncConfig, *, namespace_filter: str | None = None) -> dict[str, Any]:
    """Read-only status summary across configured namespaces (for CLI & TASK 10F.5D freshness UI)."""
    out: dict[str, Any] = {
        "schema_version": "cloud_sync_status_v1",
        "generated_at_utc": now(),
        "bucket": cfg.bucket,
        "prefix": cfg.prefix,
        "namespaces": {},
    }
    for ns in cfg.namespaces:
        if namespace_filter is not None and ns.name != namespace_filter:
            continue
        state = _load_sync_state(ns, cfg, "readonly_status")
        _refresh_state_from_disk(ns, state, state["source_provenance"].get("transport_mode", "unknown"))
        out["namespaces"][ns.name] = {
            "enabled": ns.enabled,
            "era5_region": ns.era5_region,
            "timeline_bounds": {"min_day_utc": ns.min_day_utc, "max_day_utc": ns.max_day_utc},
            "active_rolling_events": state["active_rolling_events"],
            "archived_batch_history": state["archived_batch_history"],
            "source_provenance": state["source_provenance"],
            "freshness": state["freshness"],
            "processed_package_count": len(state.get("processed_packages", {})),
            "rejected_package_count": len(state.get("rejected_packages", {})),
            "in_flight": state.get("in_flight"),
        }
    return out


def _write_watch_heartbeat(
    cfg: SyncConfig,
    *,
    namespace_filter: str | None,
    transport_name: str,
    interval_s: float,
    running: bool,
    phase: str,
    started_at_utc: str,
    last_error: str | None = None,
) -> None:
    """Write atomic process heartbeat for honest Dashboard liveness checks."""
    pid = os.getpid()
    ts = now()
    for ns in cfg.namespaces:
        if not ns.enabled or (namespace_filter is not None and ns.name != namespace_filter):
            continue
        payload = {
            "schema_version": "cloud_sync_heartbeat_v1",
            "namespace": ns.name,
            "pid": pid,
            "running": bool(running),
            "phase": phase,
            "interval_seconds": interval_s,
            "started_at_utc": started_at_utc,
            "heartbeat_utc": ts,
            "stopped_at_utc": None if running else ts,
            "transport_mode": transport_name,
            "last_error": last_error,
        }
        try:
            atomic_json(ns.sync_state_dir / "heartbeat.json", payload)
        except OSError:
            pass


def watch_loop(
    cfg: SyncConfig,
    transport: RemoteTransport,
    *,
    interval_s: float | None = None,
    engine: str = "auto",
    namespace_filter: str | None = None,
    stop_event: threading.Event | None = None,
    stop_file: Path | None = None,
    max_cycles: int | None = None,
    on_cycle: Callable[[dict[str, Any]], None] | None = None,
) -> list[dict[str, Any]]:
    """Gracefully poll on interval until SIGINT/SIGTERM, stop_event, stop_file, or max_cycles."""
    interval = cfg.watch_interval_seconds if interval_s is None else float(interval_s)
    if not math.isfinite(interval) or interval <= 0:
        raise ValueError("interval must be finite and > 0")

    stopper = stop_event or threading.Event()
    installed_handlers: dict[int, Any] = {}
    started_utc = now()

    if threading.current_thread() is threading.main_thread():
        def _handle_stop(signum, frame):
            LOG.info("Received signal %s; shutting down Cloud Sync watch cleanly", signum)
            stopper.set()

        for sig_name in ("SIGINT", "SIGTERM"):
            sig = getattr(signal, sig_name, None)
            if sig is not None:
                try:
                    installed_handlers[sig] = signal.getsignal(sig)
                    signal.signal(sig, _handle_stop)
                except (OSError, ValueError):
                    pass

    history: list[dict[str, Any]] = []
    cycles = 0
    _write_watch_heartbeat(
        cfg, namespace_filter=namespace_filter, transport_name=transport.transport_name,
        interval_s=interval, running=True, phase="STARTING", started_at_utc=started_utc,
    )
    try:
        while not stopper.is_set():
            if stop_file is not None and stop_file.exists():
                LOG.info("Stop file detected (%s); exiting watch loop cleanly", stop_file)
                break
            _write_watch_heartbeat(
                cfg, namespace_filter=namespace_filter, transport_name=transport.transport_name,
                interval_s=interval, running=True, phase="SYNCING", started_at_utc=started_utc,
            )
            cycle_phase = "IDLE"
            cycle_err: str | None = None
            try:
                res = run_sync_cycle(cfg, transport, mode="once", engine=engine, namespace_filter=namespace_filter)
                history.append(res)
                statuses = [v.get("status", "") for v in res.get("namespaces", {}).values()]
                if any(s in ("ERROR", "BLOCKED") for s in statuses):
                    cycle_phase = "BLOCKED_ERROR"
                elif any(s == "SYNCED" for s in statuses):
                    cycle_phase = "IDLE"
                else:
                    cycle_phase = "IDLE"
                if on_cycle is not None:
                    on_cycle(res)
            except ConcurrentWriterError as exc:
                cycle_phase = "LOCKED"
                cycle_err = str(exc)[:200]
                LOG.warning("Cycle skipped due to concurrent writer lock: %s", exc)
            except Exception as exc:
                cycle_phase = "ERROR"
                cycle_err = f"{type(exc).__name__}: {str(exc)[:200]}"
                LOG.exception("Sync cycle failed (%s); will retry on next poll", type(exc).__name__)
            _write_watch_heartbeat(
                cfg, namespace_filter=namespace_filter, transport_name=transport.transport_name,
                interval_s=interval, running=True, phase=cycle_phase, started_at_utc=started_utc,
                last_error=cycle_err,
            )
            cycles += 1
            if max_cycles is not None and cycles >= max_cycles:
                break
            if stop_file is not None and stop_file.exists():
                break
            stopper.wait(timeout=interval)
    finally:
        _write_watch_heartbeat(
            cfg, namespace_filter=namespace_filter, transport_name=transport.transport_name,
            interval_s=interval, running=False, phase="STOPPED", started_at_utc=started_utc,
        )
        for sig, prev in installed_handlers.items():
            try:
                signal.signal(sig, prev)
            except (OSError, ValueError):
                pass
    return history


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("status", "plan", "once", "watch"))
    parser.add_argument("--sync-config", default="configs/cloud_sync.yaml", help="Path to cloud_sync.yaml")
    parser.add_argument("--namespace", default=None, help="Optional single namespace filter")
    parser.add_argument("--engine", choices=("auto", "spark", "pyarrow"), default="auto")
    parser.add_argument("--interval", type=float, default=None, help="Watch poll interval in seconds")
    parser.add_argument("--max-cycles", type=int, default=None, help="Optional max watch cycles")
    parser.add_argument("--stop-file", type=Path, default=None, help="Optional sentinel file to stop watch gracefully")
    parser.add_argument("--mock-remote-dir", type=Path, default=None, help="Offline local directory transport")
    parser.add_argument("--mock-allowed-file", type=Path, default=None, help="Optional JSON allowlist of run_ids for controlled arrival")
    parser.add_argument("--pid-file", type=Path, default=None, help="Optional PID file written during watch")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = load_sync_config(Path(args.sync_config))

    if args.command == "status":
        print(json.dumps(collect_status(cfg, namespace_filter=args.namespace), indent=2, sort_keys=True))
        return 0

    transport: RemoteTransport
    if args.mock_remote_dir is not None:
        transport = LocalDirectoryTransport(args.mock_remote_dir, allowed_run_ids_file=args.mock_allowed_file)
    else:
        transport = HuggingFaceReadOnlyTransport()

    if args.command in ("plan", "once"):
        res = run_sync_cycle(cfg, transport, mode=args.command, engine=args.engine, namespace_filter=args.namespace)
        print(json.dumps(res, indent=2, sort_keys=True))
        return 0

    if args.pid_file is not None:
        args.pid_file.parent.mkdir(parents=True, exist_ok=True)
        args.pid_file.write_text(str(os.getpid()) + "\n", encoding="utf-8")
    try:
        watch_loop(
            cfg,
            transport,
            interval_s=args.interval,
            engine=args.engine,
            namespace_filter=args.namespace,
            stop_file=args.stop_file,
            max_cycles=args.max_cycles,
        )
    finally:
        if args.pid_file is not None and args.pid_file.exists():
            try:
                args.pid_file.unlink()
            except OSError:
                pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
