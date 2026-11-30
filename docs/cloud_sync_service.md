# Automatic HF Cloud Sync Service (`src.events.cloud_sync`)

## 1. Architecture & Responsibility

`src.events.cloud_sync` bridges published Hugging Face Curated processing packages (`hf://buckets/CourseworkBigData/env-event-lake/processing/automated/manual/<run_id>`) to the local Event Detection pipeline and Streamlit Dashboard **without modifying any Event Detection algorithm, QC threshold, or remote HF object**.

End-to-end flow per operational namespace:
1. **Read-Only Remote Discovery (`status` / `plan` / `once` / `watch`):** Lists `processing/automated/manual/` using read-only HF auth (never reads or prints token values, never uses `HF_WRITE_TOKEN`, verifies bucket is private).
2. **Metadata-First Preflight:** Rejects unsafe `run_id`/paths, skips legacy packages missing required metadata (`SELECTION.json`, `PROVENANCE.json`, `SCOPE_REPORT.json`, `SHA256SUMS.txt`, `INVENTORY.csv`), enforces file count & byte caps before downloading Parquet, and confirms exact remote inventory parity against `SHA256SUMS.txt` (never treats `SHA256SUMS.txt` existence alone as package completeness).
3. **Config-Driven Namespace Routing (`configs/cloud_sync.yaml`):** Routes each candidate strictly by verified `(day_utc, era5_region)` and `[min_day_utc, max_day_utc]`. Never mixes historical `2024 / VN_BBOX` with recent `2026 / HANOI`. Orders strictly by `(day_utc, package_digest, run_id)` rather than `run_gha` name or upload time.
4. **Safe Staged Download & Validation:** Downloads into an isolated staging folder, blocks path traversal/symlinks/partial downloads, validates every file's SHA-256 via `scripts.processing_hf_package.validate()`, and runs `scripts.processing_hf_publish_gate.check()` before atomically promoting to `verified/`.
5. **Single-Writer Lock & Crash-Safe Orchestration:** Acquires a per-namespace SQLite exclusive lock (`.sync_writer.sqlite3`), reconciles all 3 transaction boundaries on startup (post-adapter publish crash, post-ledger / pre-Event-Pipeline crash, post-Event-JSON / pre-cursor commit crash), calls `src.events.hf_adapter.ingest_and_publish()` + `src.events.pipeline.run_pending()`, verifies `checkpoint.json` + `events.json` SHA-256 + `validate_events()`, and commits durable `sync_state.json`.

---

## 2. Config-Driven Namespace Separation (`configs/cloud_sync.yaml`)

| Namespace | ERA5 Region | Timeline Bounds | Rolling Window | Active Output |
|---|---|---|---|---|
| `historical_2024` | `VN_BBOX` | `2024-01-01 .. 2024-12-31` | `window_days=1` | `data/events/events.json` |
| `recent_2026` | `HANOI` | `2026-01-01 .. 2026-12-31` | `window_days=2` | `data/operational_recent_2026/events/events.json` |

> [!IMPORTANT]
> `events.json` in a rolling namespace is a **bounded rolling window** (`window_days` days), NOT a full longitudinal historical warehouse. Archived per-batch snapshots live separately under `events/history/<batch_id>/events.json`.

---

## 3. Startup, Parallel Dashboard Operation & Graceful Shutdown Runbook

All commands are portable (resolved relative to repo root; zero hardcoded user paths). Never installs Windows services or scheduled tasks automatically.

### Check Current Sync Status (Read-Only)
```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\launch_cloud_sync.ps1 -Action Status
```

### Plan Next Remote Sync (Metadata-Only, Zero Local Writes to Events)
```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\launch_cloud_sync.ps1 -Action Plan -Namespace recent_2026
```

### Run One Bounded Sync Cycle
```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\launch_cloud_sync.ps1 -Action Once -Namespace recent_2026
```

### Run Cloud Sync Watch in Parallel with Streamlit Dashboard
Open **Terminal 1** (Streamlit Dashboard with built-in 15s auto-refresh):
```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\launch_dashboard.ps1 -ConfigPath data\operational_recent_2026\config\project.yaml -Port 8501
```
Open **Terminal 2** (Cloud Sync Watcher polling HF read-only every 60s):
```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\launch_cloud_sync.ps1 -Action Start -Namespace recent_2026 -Interval 60
```

### Graceful Shutdown
- Foreground terminal: press **`Ctrl+C`** (`SIGINT` stops cleanly after any active cycle completes, releasing `.sync_writer.sqlite3` and removing `cloud_sync.pid`).
- From another terminal (or when started with `-Background`):
```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\launch_cloud_sync.ps1 -Action Stop -RuntimeDir data\cloud_sync_runtime
```

---

## 4. Status & Provenance Interface for TASK 10F.5D (Dashboard Freshness)

Each namespace writes `<sync_state_dir>/sync_state.json` atomically (`schema_version: "cloud_sync_state_v1"`), separating:

- `active_rolling_events`: `events_path`, `event_count`, `events_sha256`, `active_window_days`, `window_days`, `batch_id`, `sequence`, `is_bounded_rolling_window: true`
- `archived_batch_history`: `history_dir`, `published_batch_count`, `latest_archived_batch_id`
- `source_provenance`: `bucket`, `remote_prefix`, `transport_mode`, `packages_in_active_window` (`day_utc`, `run_id`, `package_digest`, `git_commit`, `era5_region`, `firms_preferred_product`)
- `freshness`: `last_poll_utc`, `last_successful_sync_utc`, `last_observed_remote_package`, `last_observed_remote_day_utc`, `last_sync_error`, `last_cycle_status`

TASK 10F.5D reads `sync_state.json` (plus `heartbeat.json`) or calls `src.dashboard.services.operational_status` read-only to render operational freshness, active rolling window provenance, and live sync status without coupling UI logic to HF network calls.

---

## 5. Hugging Face Read-Only Authentication & Streamlit Secrets

`src.events.cloud_sync.resolve_hf_read_token()` resolves credentials **strictly read-only** (it never reads `HF_WRITE_TOKEN`, never passes tokens as CLI arguments, and never prints tokens to logs or status output) in this exact precedence order:

1. Explicit `token` argument (programmatic / offline unit test injection).
2. Environment variable `HF_READ_TOKEN` (least-privilege read-only token).
3. Environment variable `HF_TOKEN` (standard Hugging Face env var).
4. Gitignored `.streamlit/secrets.toml` (`HF_READ_TOKEN`, then `HF_TOKEN`), parsed safely via Python stdlib `tomllib` by the external `cloud_sync` worker **without** moving HF bucket downloads or Event Detection into the Streamlit UI.
5. Cached Hugging Face CLI login (`~/.cache/huggingface/token`, created via `hf auth login` when `token=None`).

### Simplest Local Team Setup (After Cloning)
- **Recommended:** Run `.\.venv\Scripts\python.exe -m huggingface_hub.commands.huggingface_cli login` (or `hf auth login`) once with a read-only HF account/token, OR place `HF_READ_TOKEN = "..."` inside the gitignored `.streamlit/secrets.toml` alongside optional LLM keys (see `.streamlit/secrets.toml.example`), OR export `$env:HF_READ_TOKEN` in the shell.
- **Streamlit Community Cloud note:** On Streamlit Community Cloud, `.streamlit/secrets.toml` is injected into `st.secrets` inside an ephemeral single-container app (`streamlit run`), without long-running OS background daemons (`launch_system.ps1` / SQLite multi-writer locks). Direct cloud sync on Community Cloud would require a pre-start read-only sync step or read-only storage adapter; HF download + Event Detection remain outside interactive UI reruns.
