"""Synthetic-only tests. Stub loader tests orchestration, not Spark/Parquet decoding."""
import copy
import json
from pathlib import Path

import pytest

from src.common.validation import read_json, validate_config, validate_events
from src.events.handoff import TABLES, discover, publish_snapshot
from src.events.pipeline import detect_events, fixture_events, run_pending, weather_context

ROOT = Path(__file__).resolve().parents[1]

@pytest.fixture
def cfg():
    return validate_config(ROOT / 'configs/project.yaml')

@pytest.fixture
def tables():
    data = {t: read_json(ROOT / 'fixtures' / 'curated' / f'{t}.json') for t in TABLES}
    # Add a second consecutive eligible AQ hour (synthetic).
    obs = copy.deepcopy(data[TABLES[0]][-1]); obs.update(timestamp_utc='2024-11-01T12:00:00Z', period_end_utc='2024-11-01T13:00:00Z', temperature_c=30.0)
    base = copy.deepcopy(data[TABLES[1]][-1]); base['timestamp_utc'] = obs['timestamp_utc']
    data[TABLES[0]].append(obs); data[TABLES[1]].append(base)
    return data

@pytest.fixture
def dirs(tmp_path):
    src, queue, out = (tmp_path / name for name in ('curated', 'batches', 'events'))
    for t in TABLES:
        (src / t).mkdir(parents=True)
        (src / t / '_SUCCESS').touch()
        # Deliberately not real parquet: orchestration tests use a stub loader.
        (src / t / 'part-000.parquet').write_bytes(t.encode())
    return src, queue, out


def publish(dirs, number=1):
    src, queue, _ = dirs
    return publish_snapshot(src, queue, f'batch-{number}', number)


def test_both_detectors_and_weather(cfg, tables):
    events = detect_events(tables, cfg)
    assert validate_events(events) == 2
    aq = next(e for e in events if e['event_type'] == 'AIR_QUALITY_ANOMALY')
    fire = next(e for e in events if e['event_type'] == 'FIRE_HOTSPOT_CLUSTER')
    assert aq['metrics']['duration_hours'] == 2
    assert aq['weather_context']['temperature_c'] == 29
    assert aq['weather_context']['precipitation_mm_1h'] is None
    assert fire['weather_context'] is None


def test_weather_missing_or_partial():
    assert weather_context([{}, {'temperature_c': float('nan')}]) is None
    assert weather_context([{'wind_u_ms': 0}, {}])['wind_u_ms'] == 0


def test_original_fixture(cfg):
    assert [e['event_type'] for e in fixture_events(ROOT, cfg)] == ['FIRE_HOTSPOT_CLUSTER']


def test_incomplete_batch_not_visible(dirs, cfg):
    src, queue, out = dirs
    (queue / '.staging-123').mkdir(parents=True)
    (queue / 'not-ready').mkdir()
    assert run_pending(queue, out, cfg, loader=lambda *_: pytest.fail('Must not load')) == 0
    assert not (out / 'events.json').exists()
    (src / TABLES[0] / 'part-000.parquet').unlink()
    with pytest.raises(ValueError, match='Missing Parquet'):
        publish(dirs)
    assert not discover(queue)


def test_publish_is_immutable_and_sequence_strict(dirs):
    src, queue, out = dirs
    publish(dirs)
    (src / TABLES[0] / 'part-000.parquet').write_bytes(b'new')
    assert (queue / 'batch-1' / TABLES[0] / 'part-000.parquet').read_bytes() != b'new'
    with pytest.raises(ValueError):
        publish(dirs)
    with pytest.raises(ValueError):
        publish_snapshot(src, queue, '../bad', 2)
    assert publish(dirs, 2)['sequence'] == 2


def test_batch_skip_and_history(dirs, cfg, tables):
    _, queue, out = dirs
    publish(dirs)
    assert run_pending(queue, out, cfg, lambda *_: tables) == 1
    before = read_json(out / 'events.json')
    assert len(before) == 2
    assert run_pending(queue, out, cfg, lambda *_: pytest.fail('Old batch reprocessed')) == 0
    publish(dirs, 2)
    updated = copy.deepcopy(tables)
    updated[TABLES[2]].append(dict(updated[TABLES[2]][-1], hotspot_id='new-point'))
    assert run_pending(queue, out, cfg, lambda *_: updated) == 1
    after = read_json(out / 'events.json')
    assert len(after) == 2  # expanded fire cluster replaces old cluster, no stale duplicate
    fire = next(e for e in after if e['event_type'] == 'FIRE_HOTSPOT_CLUSTER')
    assert fire['metrics']['hotspot_count'] == 3
    assert read_json(out / 'history' / 'batch-1' / 'events.json') == before
    assert read_json(out / 'checkpoint.json')['sequence'] == 2


def test_retry_on_failure(dirs, cfg, tables):
    _, queue, out = dirs
    publish(dirs)
    run_pending(queue, out, cfg, lambda *_: tables)
    before = (out / 'events.json').read_bytes()
    publish(dirs, 2)
    def fail(*_):
        raise RuntimeError('simulated load error')
    with pytest.raises(RuntimeError):
        run_pending(queue, out, cfg, fail)
    assert (out / 'events.json').read_bytes() == before
    assert read_json(out / 'checkpoint.json')['sequence'] == 1
    assert run_pending(queue, out, cfg, lambda *_: tables) == 1


def test_checksum_mismatch_blocks_publish(dirs, cfg):
    _, queue, out = dirs
    publish(dirs)
    (queue / 'batch-1' / TABLES[0] / 'part-000.parquet').write_bytes(b'corrupt')
    with pytest.raises(ValueError, match='checksum'):
        run_pending(queue, out, cfg, lambda *_: pytest.fail('Must not load'))
    assert not (out / 'checkpoint.json').exists()


def test_empty_events_is_success(dirs, cfg):
    _, queue, out = dirs
    publish(dirs)
    assert run_pending(queue, out, cfg, lambda *_: {t: [] for t in TABLES}) == 1
    assert read_json(out / 'events.json') == []
    assert read_json(out / 'checkpoint.json')['event_count'] == 0


def test_multiple_ready_processed_in_order(dirs, cfg, tables):
    _, queue, out = dirs
    publish(dirs); publish(dirs, 2)
    seen = []
    def loader(snapshot, config):
        seen.append(snapshot.name)
        return tables
    assert run_pending(queue, out, cfg, loader) == 2
    assert seen == ['batch-1', 'batch-2']


def test_restore_current_file(dirs, cfg, tables):
    _, queue, out = dirs
    publish(dirs)
    run_pending(queue, out, cfg, lambda *_: tables)
    (out / 'events.json').unlink()
    assert run_pending(queue, out, cfg, lambda *_: pytest.fail('No new batch')) == 0
    assert validate_events(read_json(out / 'events.json')) == 2


def test_duplicate_input_blocks_checkpoint(dirs, cfg, tables):
    _, queue, out = dirs
    publish(dirs)
    tables[TABLES[0]].append(tables[TABLES[0]][0])
    with pytest.raises(ValueError, match='Duplicate observation'):
        run_pending(queue, out, cfg, lambda *_: tables)
    assert not (out / 'checkpoint.json').exists()


def test_missing_success_marker_blocks_publish(dirs):
    src, queue, _ = dirs
    (src / TABLES[0] / '_SUCCESS').unlink()
    with pytest.raises(ValueError, match='_SUCCESS'):
        publish(dirs)
    assert not discover(queue)


def test_fire_size_guard(cfg, tables):
    cfg['event_runtime'] = {'max_fire_candidates': 1}
    with pytest.raises(ValueError, match='quadratic'):
        detect_events(tables, cfg)


def test_watcher_retries_after_exception(monkeypatch, dirs, cfg):
    from src.events import pipeline
    _, queue, out = dirs
    calls = []
    def run(*args):
        calls.append(args)
        if len(calls) == 1:
            raise RuntimeError('temporary failure')
    def sleep(interval):
        assert interval == 0.1
        if len(calls) == 2:
            raise KeyboardInterrupt
    monkeypatch.setattr(pipeline, 'run_pending', run)
    monkeypatch.setattr(pipeline.time, 'sleep', sleep)
    with pytest.raises(KeyboardInterrupt):
        pipeline.watch(queue, out, cfg, 0.1)
    assert len(calls) == 2
