# Offline Cloud Handoff Adapter (`src.events.hf_adapter`)

## Purpose

`src/events/hf_adapter.py` adapts validated daily Hugging Face Processing packages (`scripts/processing_hf_package.py` + `scripts/processing_hf_publish_gate.py`) into bounded contiguous rolling Curated snapshots compatible with Member 3's `curated_snapshot_v1` protocol (`src/events/handoff.py`).

This solves the single-day replacement limitation where publishing a daily scoped package directly as `mode="full_snapshot"` would drop previous days' events and break cross-midnight AQ (`min_consecutive_hours=2`) and FIRMS (`temporal_radius_hours=24`) continuity.

## Reused Contracts & Gates (Unchanged)

- **Package integrity:** `scripts.processing_hf_package.validate()` (strict `SHA256SUMS.txt`, no symlinks, no path traversal, exact file inventory).
- **Technical publish gate:** `scripts.processing_hf_publish_gate.check()` (non-empty six tables, `weather_matched_rows >= 1`, target-day agreement with `SELECTION.json`).
- **Data Contract:** `contracts/schemas/table_contracts.json` (exact columns, data types, non-null enforcement, primary-key uniqueness, AQ context ↔ baseline key parity).
- **Snapshot handoff:** `src.events.handoff.publish_snapshot()` (`curated_snapshot_v1`, immutable `ready.json`, strictly increasing `sequence`).
- **Runtime caps:** `event_runtime.max_rows_per_table` (`100000`) and `event_runtime.max_fire_candidates` (`5000`, checked via `src.events.fire_detection.filter_fire_candidates`) enforced **before** publishing.

## Semantics & Boundaries

1. **No baseline recomputation:** Scoped daily packages preserve upstream 30-day baselines calculated from full Raw history; the adapter never recomputes baselines from scoped slices.
2. **Bounded contiguous rolling window:** Configurable `--window-days` (default `2`; `--min-window-days` default `1`). Non-contiguous day gaps and out-of-window late arrivals fail closed; gaps are never silently filled.
3. **Immutable slices & idempotent replay:** Accepted packages are archived under `<state_dir>/slices/<YYYY-MM-DD>/<package_digest[:16]>/`. Replaying an identical `SHA256SUMS.txt` digest is a strict no-op (no new sequence).
4. **Explicit revision policy:** A different digest for an already-committed UTC day fails closed by default. Replacement requires explicit `--allow-revision --revision-reason "<reason>"`, rebuilds the active rolling window from scratch (removing stale rows), and publishes a new monotonic sequence.
5. **Separate state & crash recovery:** Adapter state (`<state_dir>/ledger.json`, `.adapter.sqlite3`, `provenance/<batch_id>.provenance.json`) is completely separate from Member 3's Event Watcher `checkpoint.json`. If a process crashes after `publish_snapshot()` commits to `batches_dir` but before `ledger.json` finalizes, startup reconciliation recovers `pending_publish` without duplicating the snapshot or reusing a sequence.
6. **Window-boundary limitations:**
   - Events whose evidence spans the rolling eviction boundary may change `event_id`, split, or drop once the oldest day ages out.
   - Transitive ST-DBSCAN chains extending longer than `window_days` cannot be guaranteed globally outside the retained window.
   - `events.json` represents the active rolling window view; `history/<batch_id>/events.json` is a per-batch archive, not a deduplicated longitudinal warehouse.
   - Upstream `processing_hf_publish_gate.py` blocks empty target-day tables (`rows == 0`); representing genuinely zero-hotspot days requires a separate upstream contract revision (out of TASK 08A scope).

## CLI Usage (Offline)

```bash
python -m src.events.hf_adapter publish \
  --package <path/to/verified_daily_package> \
  --state-dir <path/to/adapter_state> \
  --batches-dir <path/to/curated_batches> \
  --config configs/project.yaml \
  --window-days 2
```

Reconcile after an interrupted run without ingesting new packages:

```bash
python -m src.events.hf_adapter reconcile \
  --state-dir <path/to/adapter_state> \
  --batches-dir <path/to/curated_batches> \
  --config configs/project.yaml
```
