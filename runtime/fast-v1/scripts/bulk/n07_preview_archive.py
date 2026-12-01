"""Local, non-production archive of validated independent UTC-day fire previews."""
import argparse
from datetime import date
import hashlib
import json
from pathlib import Path
import sqlite3

from scripts.bulk.n07_fire_event_preview import ROOT, build_preview, digest
from src.common.validation import read_json, validate_config

SEMANTICS = 'INDEPENDENT_UTC_DAY_NO_CROSS_DAY_RECONCILIATION'
SCHEMA = 'n07_isolated_fire_events_v1'
CODE = ('src/events/fire_detection.py', 'src/events/fire_event_builder.py',
        'src/events/pipeline.py', 'scripts/bulk/n07_fire_event_preview.py',
        'scripts/bulk/n07_bulk_silver_preview.py', 'scripts/bulk/n07_bulk_pilot.py',
        'src/processing/firms.py', 'src/processing/era5.py',
        'src/processing/fire_hotspots_context.py')
BATCH_CODE = 'scripts/bulk/n07_backfill_batch.py'
MULTI_SHARD_CODE = 'scripts/bulk/n07_backfill_multishard.py'
INVENTORY_CODE = 'scripts/bulk/n07_backfill_inventory.py'
MAX_BYTES = 64 * 1024 * 1024


def file_sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def checked_day(value):
    day = date.fromisoformat(value)
    if day.isoformat() != value:
        raise ValueError('Noncanonical UTC date')
    return day


def verify_report(report):
    if (report.get('schema') != 'n07_bulk_silver_preview_v1' or
            report.get('status') != 'ISOLATED_FIRE_EVENT_PREVIEW_PASS' or
            report.get('active_stage') != 'COMPLETE' or
            report.get('processing_authorized') is not False or
            report.get('publish_authorized') is not False or
            report.get('curated_readback') != 'PASS'):
        raise ValueError('Not a completed isolated preview')
    day = checked_day(report['day_utc'])
    p = report['event_preview']
    if p['schema'] != SCHEMA or p['day_utc'] != day.isoformat():
        raise ValueError('Preview scope mismatch')
    prov = p['provenance']
    config = ROOT/'configs/project.yaml'
    contract = ROOT/'contracts/schemas/table_contracts.json'
    cfg = validate_config(config)
    expected_code = CODE + (BATCH_CODE,) if BATCH_CODE in prov['code_sha256'] else CODE
    if MULTI_SHARD_CODE in prov['code_sha256']:
        expected_code = CODE + (BATCH_CODE, MULTI_SHARD_CODE)
    if INVENTORY_CODE in prov['code_sha256']:
        expected_code = CODE + (BATCH_CODE, INVENTORY_CODE)
    if (prov['config_sha256'] != file_sha(config) or
            prov['table_contract_sha256'] != file_sha(contract) or
            prov['code_sha256'] != {name:file_sha(ROOT/name) for name in expected_code} or
            prov['region_id'] != cfg['integration']['region_id'] or
            prov['fire_rules'] != cfg['algorithms']['fire'] or
            prov['runtime_caps'] != cfg['event_runtime']):
        raise ValueError('Current source/config differs from preview provenance')
    for key, expected in [('raw_sha256', {'openaq','firms','era5'}), ('slice_sha256', {'firms','era5'})]:
        values = prov[key]
        if (values != report[key] or set(values) != expected or
                any(not isinstance(x,str) or len(x)!=64 or any(c not in '0123456789abcdef' for c in x) for x in values.values())):
            raise ValueError('Source digest metadata mismatch')
    if prov['raw_provenance'] != 'RETROSPECTIVE_LOCAL_ONLY_NOT_PROVIDER_ATTESTED':
        raise ValueError('Unexpected raw provenance')
    rows = p['curated_evidence_rows']
    if (report['fire_context_curated']['context_rows'] != len(rows) or
            report['firms_silver']['silver_rows'] != len(rows)):
        raise ValueError('Curated row count mismatch')
    rebuilt = build_preview(rows, cfg, day, read_json(contract), prov)
    if p != rebuilt:
        raise ValueError('Preview replay or evidence checksum mismatch')
    return p


def checked_db(db):
    db = Path(db).resolve()
    # Prevent writes inside the repository's production data directory.
    if db.suffix != '.sqlite3' or db.name != 'n07-isolated-preview.sqlite3' or db.is_relative_to(ROOT):
        raise ValueError('Use n07-isolated-preview.sqlite3 outside repository')
    return db


def connect(db):
    db = checked_db(db)
    db.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(db, timeout=30)
    try:
        con.execute('PRAGMA synchronous=FULL')
        con.execute('''CREATE TABLE IF NOT EXISTS preview_revisions (
            day TEXT NOT NULL, revision INTEGER NOT NULL, preview_sha TEXT NOT NULL,
            report_sha TEXT NOT NULL, payload TEXT NOT NULL,
            PRIMARY KEY(day, revision), UNIQUE(day, preview_sha))''')
        con.commit()
        return con
    except BaseException:
        con.close()
        raise


def ingest(db, source, allow_revision=False):
    source = Path(source)
    if source.stat().st_size > MAX_BYTES:
        raise ValueError('Preview report too large')
    raw = source.read_bytes()
    if len(raw) > MAX_BYTES:
        raise ValueError('Preview report too large')
    report = json.loads(raw)
    p = verify_report(report)
    day = p['day_utc']; checksum = digest(p)
    con = connect(db)
    try:
        with con:
            con.execute('BEGIN IMMEDIATE')
            latest = con.execute('SELECT revision,preview_sha,payload FROM preview_revisions WHERE day=? ORDER BY revision DESC LIMIT 1',(day,)).fetchone()
            existing = con.execute('SELECT revision,payload FROM preview_revisions WHERE day=? AND preview_sha=?',(day,checksum)).fetchone()
            if existing:
                if digest(json.loads(existing[1])) != checksum:
                    raise ValueError('Stored preview digest mismatch')
                status = 'IDENTICAL_REPLAY' if latest[0] == existing[0] else 'HISTORICAL_REVISION_REPLAY'
                revision = existing[0]
            else:
                if latest and digest(json.loads(latest[2])) != latest[1]:
                    raise ValueError('Stored latest preview digest mismatch')
                if latest and not allow_revision:
                    raise ValueError('Different preview already exists; explicit revision approval required')
                revision = 1 if latest is None else latest[0]+1
                con.execute('INSERT INTO preview_revisions VALUES (?,?,?,?,?)', (day,revision,checksum,hashlib.sha256(raw).hexdigest(),json.dumps(p,sort_keys=True,allow_nan=False)))
                status = 'COMMITTED' if revision == 1 else 'REVISION_COMMITTED'
        return {'status':status,'day_utc':day,'revision':revision,'preview_sha256':checksum,'event_count':len(p['events']),'semantics':SEMANTICS}
    finally:
        con.close()


def catalog(db, start, end):
    if checked_day(start)>checked_day(end):
        raise ValueError('Invalid date range')
    db = checked_db(db)
    con = sqlite3.connect(db.as_uri()+"?mode=ro", uri=True, timeout=30)
    try:
        records=[]
        for day,rev,checksum,report_sha,payload in con.execute('''SELECT day,revision,preview_sha,report_sha,payload FROM preview_revisions p
            WHERE day BETWEEN ? AND ? AND revision=(SELECT MAX(revision) FROM preview_revisions WHERE day=p.day) ORDER BY day''',(start,end)):
            p=json.loads(payload)
            if digest(p)!=checksum or p['day_utc']!=day or p['semantics']!=SEMANTICS or p['counts']['event_count']!=len(p['events']):
                raise ValueError('Archive integrity mismatch')
            records.append({'day_utc':day,'revision':rev,'event_count':len(p['events']),'preview_sha256':checksum,'source_report_sha256':report_sha})
        return {'status':'PASS','semantics':SEMANTICS,'aq_status':'NOT_EVALUATED','processed_days':len(records),'daily_event_records':sum(r['event_count'] for r in records),'days':records,'processing_authorized':False,'publish_authorized':False}
    finally:
        con.close()


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--db',type=Path,required=True)
    sub=ap.add_subparsers(dest='action',required=True)
    imp=sub.add_parser('import'); imp.add_argument('--report',type=Path,required=True); imp.add_argument('--allow-revision',action='store_true')
    cat=sub.add_parser('catalog'); cat.add_argument('--start',required=True); cat.add_argument('--end',required=True)
    a=ap.parse_args()
    result=ingest(a.db,a.report,a.allow_revision) if a.action=='import' else catalog(a.db,a.start,a.end)
    print(json.dumps(result,indent=2))


if __name__=='__main__': main()
