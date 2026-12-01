"""Member 3 automated batch pipeline. Full snapshots, atomic output, safe retry."""
import logging
import math
import sqlite3
import time
from pathlib import Path
from statistics import mean

from src.common.validation import read_json, validate_events
from src.events.aq_detection import detect_aq_candidates, group_consecutive_candidates
from src.events.aq_event_builder import build_aq_events
from src.events.fire_detection import filter_fire_candidates, cluster_fire_candidates
from src.events.fire_event_builder import build_fire_events
from src.events.handoff import BATCH_ID, TABLES, atomic_json, discover, inventory, now, sha

LOG = logging.getLogger(__name__)
WEATHER = ('temperature_c', 'wind_u_ms', 'wind_v_ms', 'precipitation_mm_1h')
COLUMNS = {
    TABLES[0]: ('sensor_id', 'parameter', 'timestamp_utc', 'period_end_utc', 'value_ugm3',
                'has_flags', 'latitude', 'longitude', *WEATHER),
    TABLES[1]: ('sensor_id', 'parameter', 'timestamp_utc', 'baseline_ugm3', 'sample_count',
                'method', 'is_usable'),
    TABLES[2]: ('hotspot_id', 'timestamp_utc', 'latitude', 'longitude', 'confidence_raw',
                'frp_mw', 'satellite', *WEATHER),
}


def weather_context(rows):
    """Mean of available matched evidence rows, per variable; rain is NOT summed."""
    context = {}
    for field in WEATHER:
        values = [r.get(field) for r in rows]
        valid = [v for v in values if type(v) in (int, float) and math.isfinite(v)]
        context[field] = mean(valid) if valid else None
    if all(v is None for v in context.values()):
        return None
    return dict(context, context_method='mean_available_evidence_rows_v1')


def detect_events(tables, config):
    observations, baselines, hotspots = (tables[t] for t in TABLES)
    region = config['integration']['region_id']
    candidates = detect_aq_candidates(observations, baselines, config)
    groups = group_consecutive_candidates(candidates, config)
    aq = build_aq_events(groups, region)
    for event, group in zip(aq, groups, strict=True):
        event['weather_context'] = weather_context([r['observation'] for r in group])
    fire_candidates, counts = filter_fire_candidates(hotspots, config)
    cap = config.get('event_runtime', {}).get('max_fire_candidates', 5000)
    if type(cap) is not int or cap < 1:
        raise ValueError('max_fire_candidates must be positive integer')
    if len(fire_candidates) > cap:
        raise ValueError(f'Fire candidate count exceeds {cap}; current ST-DBSCAN is quadratic')
    clusters = cluster_fire_candidates(fire_candidates, config)
    fire = build_fire_events(clusters, region)
    # Fire builder may reorder events; match by evidence rather than list index.
    lookup = {r['hotspot_id']: r for r in fire_candidates}
    for event in fire:
        event['weather_context'] = weather_context([lookup[i] for i in event['evidence_ids']])
    events = sorted(aq + fire, key=lambda e: (e['start_time_utc'], e['event_type'], e['event_id']))
    validate_events(events)
    LOG.info('AQ candidates=%d events=%d; fire accepted=%d events=%d',
             len(candidates), len(aq), counts['accepted'], len(fire))
    return events


def load_parquet(snapshot, config):
    from pyspark.sql import SparkSession, functions as F
    spark = (SparkSession.builder.appName('Member3-EventPipeline')
             .master(config['processing']['spark_master'])
             .config('spark.driver.memory', config['processing']['spark_driver_memory'])
             .config('spark.sql.session.timeZone', 'UTC').getOrCreate())
    try:
        spark.sparkContext.setLogLevel('WARN')
        tables = {}
        registry = read_json(Path(__file__).resolve().parents[2] / 'contracts/schemas/table_contracts.json')['tables']
        for table, cols in COLUMNS.items():
            path = snapshot / table
            df = spark.read.parquet(str(path))
            expected = registry[table]['fields']
            if set(df.columns) != set(expected):
                raise ValueError(f'{table}: Parquet columns differ from Data Contract')
            for col, kind in expected.items():
                if df.schema[col].dataType.simpleString() != kind.removesuffix('?').replace('utc', 'timestamp'):
                    raise ValueError(f'{table}.{col}: Parquet type differs from Data Contract')
            df = df.select(*cols)
            for col in ('timestamp_utc', 'period_end_utc'):
                if col in cols:
                    df = df.withColumn(col, F.date_format(F.col(col), "yyyy-MM-dd'T'HH:mm:ss'Z'"))
            # Current algorithms run in Python. Explicit guard, not unlimited collect().
            max_rows = config.get('event_runtime', {}).get('max_rows_per_table', 100000)
            if type(max_rows) is not int or max_rows < 1:
                raise ValueError('max_rows_per_table must be positive integer')
            rows = df.limit(max_rows + 1).collect()
            if len(rows) > max_rows:
                raise ValueError(f'{table}: exceeds max_rows_per_table={max_rows}; no partial output published')
            tables[table] = [r.asDict(recursive=True) for r in rows]
            LOG.info('%s: %d rows', table, len(rows))
        return tables
    finally:
        spark.stop()


def fixture_events(root, config):
    return detect_events({t: read_json(Path(root) / 'fixtures' / 'curated' / f'{t}.json')
                          for t in TABLES}, config)


def run_pending(batches_dir, output_dir, config, loader=load_parquet):
    """One writer per output directory via SQLite lock; checkpoint after publish.

    Full snapshot recomputation preserves cluster merges, late data and removals.
    Archive every published batch; dashboard reads only the latest event array.
    """
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    checkpoint = output_dir / 'checkpoint.json'
    events_path = output_dir / 'events.json'
    connection = sqlite3.connect(output_dir / '.writer.sqlite3', timeout=1)
    processed = 0
    try:
        connection.execute('BEGIN IMMEDIATE')
        state = read_json(checkpoint) if checkpoint.exists() else None
        if state is not None and (not isinstance(state, dict) or type(state.get('sequence')) is not int
                                  or state['sequence'] < 1 or not isinstance(state.get('batch_id'), str)
                                  or not BATCH_ID.fullmatch(state['batch_id'])
                                  or not isinstance(state.get('events_sha256'), str)):
            raise ValueError('Invalid checkpoint; investigate before retrying')
        # Recover a deleted/corrupt current file from committed archive only when no newer batch exists.
        batches = discover(batches_dir)
        if state is not None:
            same = [m for m, _ in batches if m['sequence'] == state['sequence']]
            if same and same[0]['batch_id'] != state['batch_id']:
                raise ValueError('Checkpoint sequence conflicts with manifest')
        for manifest, snapshot in batches:
            if state is not None and manifest['sequence'] <= state['sequence']:
                continue
            batch_id = manifest['batch_id']
            LOG.info('Processing batch %s (sequence %d)', batch_id, manifest['sequence'])
            if inventory(snapshot) != manifest['files']:
                raise ValueError(f'{batch_id}: snapshot checksum mismatch')
            events = detect_events(loader(snapshot, config), config)
            if inventory(snapshot) != manifest['files']:
                raise ValueError(f'{batch_id}: snapshot changed during processing')
            archive = output_dir / 'history' / batch_id / 'events.json'
            atomic_json(archive, events)
            atomic_json(events_path, events)
            state = dict(batch_id=batch_id, sequence=manifest['sequence'],
                         completed_at_utc=now(), source_published_at_utc=manifest['completed_at_utc'],
                         event_count=len(events), events_sha256=sha(events_path))
            atomic_json(checkpoint, state)
            processed += 1
            LOG.info('Published batch %s: %d events', batch_id, len(events))
        if state is not None and (not events_path.exists() or sha(events_path) != state['events_sha256']):
            archive = output_dir / 'history' / state['batch_id'] / 'events.json'
            if sha(archive) != state['events_sha256']:
                raise ValueError('Archive does not match checkpoint')
            restored = read_json(archive)
            validate_events(restored)
            atomic_json(events_path, restored)
        return processed
    finally:
        connection.close()  # releases the lock even after failure/process exit


def watch(batches_dir, output_dir, config, interval=30):
    if interval <= 0 or not math.isfinite(interval):
        raise ValueError('interval must be positive and finite')
    LOG.info('Watching %s every %s seconds', batches_dir, interval)
    while True:
        try:
            run_pending(batches_dir, output_dir, config)
        except Exception:
            LOG.exception('Batch failed; checkpoint not advanced for failed batch; retry next poll')
        time.sleep(interval)
