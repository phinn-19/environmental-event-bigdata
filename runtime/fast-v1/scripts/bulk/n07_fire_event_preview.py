"""Isolated, single UTC day FIRMS event preview; never a production snapshot."""
import hashlib
import json
from pathlib import Path

from src.common.validation import read_json, timestamp, validate_config, validate_events, validate_table_rows
from src.events.fire_detection import filter_fire_candidates, cluster_fire_candidates
from src.events.fire_event_builder import build_fire_events
from src.events.pipeline import weather_context
from src.events.handoff import sha

ROOT = Path(__file__).resolve().parents[2]
TABLE = 'fire_hotspots_context'


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'),
                                     allow_nan=False).encode('utf-8')).hexdigest()


def detect(rows, cfg, day, registry):
    """Use production fire algorithms only; AQ is not evaluated in this preview."""
    if cfg['integration']['region_id'] != 'VN_BBOX':
        raise ValueError('Pilot requires VN_BBOX processing region')
    cap = cfg['event_runtime']['max_rows_per_table']
    fire_cap = cfg['event_runtime']['max_fire_candidates']
    if type(cap) is not int or cap < 1 or type(fire_cap) is not int or fire_cap < 1:
        raise ValueError('Invalid runtime caps')
    if len(rows) > cap:
        raise ValueError('Curated row limit exceeded')
    validate_table_rows(TABLE, rows, registry)
    if any(timestamp(r['timestamp_utc']).date() != day for r in rows):
        raise ValueError('Curated rows outside pilot UTC day')
    if any(r['source_product'] != cfg['algorithms']['fire']['historical_preference'] for r in rows):
        raise ValueError('Unexpected historical product')
    candidates, counts = filter_fire_candidates(rows, cfg)
    if len(candidates) > fire_cap:
        raise ValueError('Fire candidate limit exceeded')
    clusters = cluster_fire_candidates(candidates, cfg)
    events = build_fire_events(clusters, cfg['integration']['region_id'])
    lookup = {r['hotspot_id']: r for r in candidates}
    ids = set()
    for event in events:
        evidence = event['evidence_ids']
        if len(evidence) != event['metrics']['hotspot_count'] or len(set(evidence)) != len(evidence) or ids.intersection(evidence):
            raise ValueError('Invalid or overlapping cluster evidence')
        ids.update(evidence)
        event['weather_context'] = weather_context([lookup[i] for i in evidence])
    validate_events(events)
    if not ids <= set(lookup) or counts['accepted'] != len(candidates):
        raise ValueError('Evidence accounting mismatch')
    counts.update(clustered_hotspots=len(ids), noise_hotspots=len(candidates)-len(ids), event_count=len(events))
    return events, counts


def build_preview(rows, cfg, day, registry, provenance):
    events, counts = detect(rows, cfg, day, registry)
    replay, replay_counts = detect(list(reversed(rows)), cfg, day, registry)
    if digest(events) != digest(replay) or counts != replay_counts:
        raise ValueError('Event replay mismatch')
    ordered = sorted(rows, key=lambda r: r['hotspot_id'])
    return {'schema':'n07_isolated_fire_events_v1', 'day_utc':day.isoformat(),
            'semantics':'INDEPENDENT_UTC_DAY_NO_CROSS_DAY_RECONCILIATION',
            'aq_status':'NOT_EVALUATED', 'counts':counts, 'replay':'IDENTICAL_REORDERED_INPUT',
            'events_sha256_canonical_json':digest(events),
            'curated_rows_sha256_canonical_json':digest(ordered),
            'provenance':provenance, 'events':events, 'curated_evidence_rows':ordered}


def from_spark(spark, work, report, day):
    from pyspark.sql import functions as F
    from src.processing.fire_hotspots_context import validate_contract
    config_path = ROOT/'configs/project.yaml'
    cfg = validate_config(config_path)
    registry_path = work/'contracts/schemas/table_contracts.json'
    registry = read_json(registry_path)
    df = spark.read.parquet(str(work/'preview/curated'/TABLE))
    validate_contract(df, work)
    cap = cfg['event_runtime']['max_rows_per_table']
    if type(cap) is not int or cap < 1:
        raise ValueError('Invalid row cap')
    for col in ('timestamp_utc', 'weather_timestamp_utc'):
        df = df.withColumn(col, F.date_format(F.col(col), "yyyy-MM-dd'T'HH:mm:ss'Z'"))
    rows = [r.asDict(recursive=True) for r in df.limit(cap+1).collect()]
    if len(rows) > cap or len(rows) != report['fire_context_curated']['context_rows']:
        raise ValueError('Curated preview row count mismatch')
    paths = ('src/events/fire_detection.py','src/events/fire_event_builder.py','src/events/pipeline.py',
             'scripts/bulk/n07_fire_event_preview.py','scripts/bulk/n07_bulk_silver_preview.py',
             'scripts/bulk/n07_bulk_pilot.py','src/processing/firms.py','src/processing/era5.py',
             'src/processing/fire_hotspots_context.py')
    provenance = {'raw_sha256':report['raw_sha256'], 'slice_sha256':report['slice_sha256'],
                  'config_sha256':sha(config_path), 'table_contract_sha256':sha(registry_path),
                  'code_sha256':{name:sha(ROOT/name) for name in paths},
                  'spark_version':spark.version, 'region_id':cfg['integration']['region_id'],
                  'fire_rules':cfg['algorithms']['fire'], 'runtime_caps':cfg['event_runtime'],
                  'raw_provenance':'RETROSPECTIVE_LOCAL_ONLY_NOT_PROVIDER_ATTESTED'}
    return build_preview(rows, cfg, day, registry, provenance)
