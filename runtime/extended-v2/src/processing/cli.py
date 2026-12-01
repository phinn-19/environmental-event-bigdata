"""Optional Member 2 bridge: build all curated tables then publish a ready snapshot."""
import argparse
import copy
import json
import shutil
import tempfile
from pathlib import Path

from src.common.validation import validate_config
from src.events.handoff import publish_snapshot

ROOT = Path(__file__).resolve().parents[2]


def run_curated(config, batches, batch_id, sequence):
    """Read complete Silver snapshot; never overwrite original Silver or Curated.

    Single producer: Silver must remain unchanged while copied/built.
    """
    from pyspark.sql import SparkSession
    from src.processing.air_quality_context_hourly import build_context as aq_context
    from src.processing.air_quality_baseline import build_baseline
    from src.processing.fire_hotspots_context import build_context as fire_context

    data = ROOT / 'data'
    data.mkdir(exist_ok=True)
    source = ROOT / config['project']['data_root'] / 'silver'
    with tempfile.TemporaryDirectory(prefix='curated-build-', dir=data) as tmp:
        stage = Path(tmp)
        local = copy.deepcopy(config)
        local['project']['data_root'] = stage.relative_to(ROOT).as_posix()
        shutil.copytree(source, stage / 'silver')
        spark = (SparkSession.builder.appName('Member2-Curated-Publish')
                 .master(config['processing']['spark_master'])
                 .config('spark.sql.session.timeZone', 'UTC')
                 .config('spark.driver.memory', config['processing']['spark_driver_memory'])
                 .getOrCreate())
        try:
            for builder in (aq_context, build_baseline, fire_context):
                print(json.dumps(builder(spark, ROOT, local), ensure_ascii=False))
        finally:
            spark.stop()
        # Never reached when any builder fails.
        return publish_snapshot(stage / 'curated', batches, batch_id, sequence)


def main(argv=None):
    parser = argparse.ArgumentParser(description='Member 2 curated snapshot bridge')
    parser.add_argument('command', nargs='?', choices=['run-curated'])
    parser.add_argument('--config', default='configs/project.yaml')
    parser.add_argument('--batches-dir', default='data/curated_batches')
    parser.add_argument('--batch-id')
    parser.add_argument('--sequence', type=int)
    args = parser.parse_args(argv)
    if args.command is None:
        print('NOT IMPLEMENTED: full raw-to-silver processing; use run-curated after Silver is ready')
        return 3
    if not args.batch_id or args.sequence is None:
        parser.error('run-curated requires --batch-id and --sequence')
    config = validate_config(ROOT / args.config)
    manifest = run_curated(config, ROOT / args.batches_dir, args.batch_id, args.sequence)
    print(f"Published curated snapshot {manifest['batch_id']}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
