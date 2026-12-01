"""Optional Spark integration test: real Parquet, synthetic records only."""
import copy
from pathlib import Path

import pytest

pytest.importorskip('pyspark')
from pyspark.sql import SparkSession, types as T
from src.common.validation import read_json, timestamp, validate_config
from src.events.handoff import TABLES, publish_snapshot
from src.events.pipeline import run_pending

ROOT = Path(__file__).resolve().parents[1]


def test_synthetic_parquet_to_event_json(tmp_path):
    cfg = validate_config(ROOT / 'configs/project.yaml')
    tables = {name: read_json(ROOT / 'fixtures' / 'curated' / f'{name}.json') for name in TABLES}
    obs = copy.deepcopy(tables[TABLES[0]][-1])
    obs.update(timestamp_utc='2024-11-01T12:00:00Z', period_end_utc='2024-11-01T13:00:00Z')
    base = copy.deepcopy(tables[TABLES[1]][-1]); base['timestamp_utc'] = obs['timestamp_utc']
    tables[TABLES[0]].append(obs); tables[TABLES[1]].append(base)
    registry = read_json(ROOT / 'contracts/schemas/table_contracts.json')['tables']
    mapping = {'string': T.StringType, 'utc': T.TimestampType, 'double': T.DoubleType,
               'int': T.IntegerType, 'boolean': T.BooleanType}
    curated, queue, out = (tmp_path / n for n in ('curated', 'batches', 'events'))
    spark = (SparkSession.builder.master('local[2]').appName('SyntheticEventPipelineTest')
             .config('spark.sql.session.timeZone', 'UTC').getOrCreate())
    try:
        for table in TABLES:
            fields = registry[table]['fields']
            schema = T.StructType([T.StructField(k, mapping[v.removesuffix('?')](), True)
                                   for k, v in fields.items()])
            rows = []
            for row in tables[table]:
                rows.append(tuple(timestamp(row[k]) if v.removesuffix('?') == 'utc' and row[k] is not None
                                  else row[k] for k, v in fields.items()))
            spark.createDataFrame(rows, schema).write.parquet(str(curated / table))
    finally:
        spark.stop()
    publish_snapshot(curated, queue, 'synthetic-1', 1)
    assert run_pending(queue, out, cfg) == 1
    assert {e['event_type'] for e in read_json(out / 'events.json')} == {'AIR_QUALITY_ANOMALY', 'FIRE_HOTSPOT_CLUSTER'}
    assert run_pending(queue, out, cfg) == 0
