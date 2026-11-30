# Local End-to-End Runbook (`scripts/run_e2e_local.ps1`)

> **Fresh Clone Notice:** Raw datasets (`data/raw/`), private Hugging Face credentials/tokens, LLM API keys, verification `reports/`, and built Docker images are **NOT** distributed in Git. Cloning this repository alone provides source code, contracts, and test fixtures—authorized Raw inputs, a local pilot config, Python `.venv`, and the Docker Linux Spark image must be prepared before running real-data E2E.

---

## 1. Prerequisites (New Clone Setup)

1. **Windows PowerShell (`5.1+` or PowerShell `7+`):** Standard Windows host terminal; **do not** weaken system-wide `Set-ExecutionPolicy` (invoke with `-ExecutionPolicy Bypass`).
2. **Docker Desktop (Linux container mode):** Running with sufficient resources (`>= 2 CPU`, `>= 3 GiB` container memory, plus host free RAM above `-MinFreeRamGb`, default `1.5 GiB`).
3. **Build the Processing Docker Image** (only if `environmental-bigdata-processing:baseline-3b20d5c` is not already loaded locally):
   ```powershell
   docker build -f docker/processing/Dockerfile -t environmental-bigdata-processing:baseline-3b20d5c .
   ```
   *(The image packages Python 3.11, OpenJDK 17, `pyspark==3.5.8`, `PyYAML==6.0.3`, and `eccodes==2.50.0`.)*
4. **Create Host Python `.venv` for Dashboard / Offline Tests:**
   ```powershell
   py -3.12 -m venv .venv
   .\.venv\Scripts\python.exe -m pip install -e ".[dashboard,test]"
   ```
   *(Optional LLM dependencies `.[llm]` are only needed if running user-consented live LLM explanations.)*

---

## 2. Supply Authorized Inputs & Pilot Config

1. Stage verified `manifest-v1` Raw files under a local directory (for example `<repo>/data/pilots/<pilot_id>/data/raw/`):
   - Manifest `"file"` entries must match relative `data/raw/...` paths under the root layout.
   - Include sufficient historical OpenAQ coverage (30 UTC days lookback before target day) plus ERA5 boundary coverage (`target_day + 1` at `00:00Z` for 1h rain lag context).
2. Create an untracked pilot config `<repo>/data/pilots/<pilot_id>/configs/project.pilot.yaml` copied from `configs/project.yaml` with:
   - `project.data_root: data`
   - `project.fixture_mode: false`
   - `processing.spark_master: local[2]` and `processing.spark_driver_memory: 1g`
   - `integration.start_utc` and `integration.end_utc` set to the exact `[start, end)` UTC target window (or supply `-TargetStartUtc` and `-TargetEndUtc` on the CLI).

---

## 3. Supported Runner Parameters

`scripts/run_e2e_local.ps1` orchestrates the validated single-window local replay flow:
`Raw Validation` → `6 Spark Modules (full history)` → `Curated Scoping [TargetStartUtc, TargetEndUtc)` → `src.events.cli publish` → `src.events.cli run` → `Dashboard Config & AppTest`.

| Parameter | Default | Description & Supported Semantics |
|---|---|---|
| `-RunDir` *(required)* | — | New non-existent directory strictly inside `<RepoRoot>/data/`. Refuses overwrite (exit `2`) and overlaps with Raw or reserved repo folders (exit `3`). |
| `-RepoRoot` | Parent of `scripts/` | Repository root containing `src/`, `contracts/`, `configs/`. |
| `-RawDir` | `<RepoRoot>/data/raw` | Verified `manifest-v1` Raw directory, mounted `:ro` into Docker. |
| `-PilotConfig` | `<RepoRoot>/configs/project.yaml` | Pilot YAML validated by `src.common.validation.validate_config`. |
| `-TargetStartUtc`, `-TargetEndUtc` | Read from `PilotConfig` | Explicit ISO-8601 UTC half-open target window `[start, end)` after baseline calculation. Note: does not override source selection inside `RawDir` and is verified primarily on `[2024-11-01T00:00:00Z, 2024-11-02T00:00:00Z)` / `VN_BBOX` + `HANOI`. |
| `-BatchId` | `local-e2e-b01` | Immutable batch ID (`[A-Za-z0-9][A-Za-z0-9_-]{0,79}`). |
| `-Sequence` | `1` | Strictly increasing integer sequence (`>= 1`) for fresh event state. |
| `-DockerImage` | `environmental-bigdata-processing:baseline-3b20d5c` | Docker Linux Spark image tag. |
| `-DockerCpus` / `-DockerMemory` | `2` / `3g` | Container resource caps (always runs `--network none`). |
| `-SparkMaster` / `-SparkDriverMemory` | `local[2]` / `1g` | Passed into run config for all Spark stages. |
| `-VenvPython` | `<RepoRoot>/.venv/Scripts/python.exe` | Python interpreter used for Stage 11 (`AppTest`). |
| `-StageTimeoutSec` | `300` | Per-stage timeout (exit `124` on timeout). |
| `-MinFreeRamGb` | `1.5` | Host free RAM floor checked before each Docker stage (exit `137` if below). |
| `-SkipDashboardCheck` | `$false` | Still writes `configs/project.dashboard.yaml`, skips headless `AppTest`. |

**Why `src.processing.cli run-curated` is NOT called:** That CLI publishes unscoped Curated history. To prevent 30-day AQ baseline lookback rows from leaking into single-window Event Detection, this runner preserves `full/curated/` separately and scopes `[TargetStartUtc, TargetEndUtc)` into `scoped_target/curated/` before publishing.

**Provenance behavior:** When run from a clean Git checkout, containers execute `git archive HEAD` (`source_mode=git_archive_head`). When run from an uncommitted working tree or a `.git`-less copy, containers execute a clean subset tar of `src/`, `contracts/`, `configs/`, `scripts/`, `pyproject.toml` and honestly label `source_mode` as `working_tree_clean_subset` or `filesystem_source_snapshot` without fabricating a commit SHA.

---

## 4. Example Invocation (Generic New Clone)

```powershell
$ts = (Get-Date).ToUniversalTime().ToString('yyyyMMdd_HHmmss') + 'Z'
powershell -NoProfile -ExecutionPolicy Bypass `
  -File .\scripts\run_e2e_local.ps1 `
  -RawDir .\data\pilots\<pilot_id>\data\raw `
  -PilotConfig .\data\pilots\<pilot_id>\configs\project.pilot.yaml `
  -RunDir .\data\pilots\<pilot_id>\runs\e2e_${ts} `
  -BatchId "pilot-${ts}-b01" `
  -Sequence 1
```

### Current-Machine Prepared Pilot Command (`real_20241101`)

```powershell
$ts = (Get-Date).ToUniversalTime().ToString('yyyyMMdd_HHmmss') + 'Z'
powershell -NoProfile -ExecutionPolicy Bypass `
  -File ".\scripts\run_e2e_local.ps1" `
  -RawDir ".\data\pilots\real_20241101\data\raw" `
  -PilotConfig ".\data\pilots\real_20241101\configs\project.pilot.yaml" `
  -RunDir ".\data\pilots\real_20241101\runs\e2e08b_${ts}" `
  -BatchId "e2e08b-20241101-b01" `
  -Sequence 1
```

---

## 5. Output Layout, Verification & Interactive Dashboard

Every successful run creates an isolated tree under `<RunDir>`:

```text
<RunDir>/
  configs/
    project.pilot.yaml         # Normalized config used by Spark/Events
    project.dashboard.yaml     # Bound via storage.events -> event_output/events
  full/
    silver/                    # 3 full-history Silver Parquet tables + _SUCCESS
    curated/                   # 3 full-history Curated Parquet tables + _SUCCESS
    reports/                   # Processing quarantine reports (if any)
  scoped_target/curated/       # 3 Curated tables filtered to [TargetStartUtc, TargetEndUtc)
  event_output/
    batches/<BatchId>/ready.json
    events/events.json         # Latest event_v1 snapshot array
    events/checkpoint.json     # Event Watcher checkpoint
    events/history/<BatchId>/events.json
  metrics/
    stage_metrics.csv          # Per-stage status, exit code, wall time, host free RAM
    run_summary.json           # Source SHA, Docker image ID, config SHA, run status
    raw_inventory.json
    config_provenance.json
    table_*.json, scope_validation.json, publish_validation.json, event_validation.json, dashboard_apptest.json
  logs/                        # Per-stage sanitized logs
  runner_snapshot/run_e2e_local.ps1
```

### Launch & Stop Interactive Dashboard (Real Mode, No LLM Keys)

```powershell
$env:EVENT_PROJECT_CONFIG = "<RunDir>\configs\project.dashboard.yaml"
Remove-Item Env:EVENT_DASHBOARD_FIXTURE -ErrorAction SilentlyContinue
.\.venv\Scripts\python.exe -m streamlit run src/dashboard/app.py `
  --server.address 127.0.0.1 --server.port 8501 --server.headless true
```

- Verify `DỮ LIỆU LỊCH SỬ` badge (and absence of `SYNTHETIC TEST ONLY`), event counts, filters, and detail evidence IDs.
- Press `Ctrl+C` in the terminal (or stop only the Streamlit PID listening on `127.0.0.1:8501`) when finished.

---

## 6. Offline Cloud Handoff Adapter (Separate Daily-Package Multi-Day Flow)

For ingesting validated daily HF Processing packages (`scripts/processing_hf_package.py` + `scripts/processing_hf_publish_gate.py`) into a bounded contiguous rolling snapshot (`curated_snapshot_v1`), use `src.events.hf_adapter` separately (see `docs/cloud_handoff_adapter.md`):

```powershell
# Ingest & verify daily package(s) into rolling snapshot (PyArrow on Windows .venv, Spark inside Docker)
.\.venv\Scripts\python.exe -m src.events.hf_adapter publish `
  --package <path\to\verified_daily_package> `
  --state-dir <path\to\adapter_state> `
  --batches-dir <path\to\curated_batches> `
  --config <path\to\project.yaml> `
  --window-days 2

# Consume committed rolling snapshot(s) with Member 3 Event CLI
.\.venv\Scripts\python.exe -m src.events.cli run `
  --config <path\to\project.yaml> `
  --batches-dir <path\to\curated_batches>
```

- **Key adapter rules:** Active rolling view (`events.json`) vs immutable `history/<batch_id>/events.json` archive; non-contiguous day gaps and out-of-window late arrivals fail closed; conflicting same-day digests fail closed unless `--allow-revision --revision-reason "..."` is explicitly passed; interrupted publishes recover via `python -m src.events.hf_adapter reconcile`; `max_rows_per_table` (`100000`) and `max_fire_candidates` (`5000`) are enforced before publishing.
- **UI Deprecation Cleanup:** All `use_container_width=True` calls in `src/dashboard/app.py` were replaced with `width="stretch"`.

---

## 7. One-Command Operational Startup & Shutdown (`scripts/launch_system.ps1`)

For day-to-day operational use (switching between Recent `2026` rolling data and Historical `2024` data directly in the UI without restarting Streamlit):

```powershell
# Offline startup (opens saved datasets immediately, zero network required)
.\scripts\launch_system.ps1

# Unified startup with opt-in read-only Cloud Sync watcher (one command for both)
.\scripts\launch_system.ps1 -Sync

# Preflight validation or live process + freshness status
.\scripts\launch_system.ps1 -ValidateOnly
.\scripts\launch_system.ps1 -Action Status

# Graceful shutdown (Ctrl+C in foreground terminal, or Stop from another terminal)
.\scripts\launch_system.ps1 -Action Stop
```

- **Engine requirements (honest distinction):** Local Windows `.venv` execution of `cloud_sync` (`-Engine pyarrow` / `auto`) uses `pyarrow` for Parquet I/O plus identical pure-Python Event Detection (`no Docker required` for reading verified HF Curated packages). Full Spark Raw-to-Curated processing (`run_e2e_local.ps1`) or Linux byte-for-byte PySpark verification (`-Engine spark`) **still requires Docker Desktop** (`environmental-bigdata-processing:baseline-3b20d5c`).
- **Fresh Clone Bootstrap:** A fresh clone contains no `data/` files or secrets. Either run `.\scripts\launch_system.ps1 -Sync` with read-only Hugging Face auth to sync published Curated packages into `data/operational_recent_2026/` and `data/operational_historical_2024/`, or run `scripts/run_e2e_local.ps1` on authorized Raw inputs.
- **Safety Guarantees:** Binds `127.0.0.1` only by default, never installs Windows services or scheduled tasks, never calls LLM APIs automatically, never writes to HF or dispatches GitHub Actions, prevents duplicate Cloud Sync writers in the same `-RuntimeDir`, and terminates only PIDs spawned by the launcher (verified by PID + process start time).
