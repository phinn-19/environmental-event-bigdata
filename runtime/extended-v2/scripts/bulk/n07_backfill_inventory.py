"""Bounded inventory-driven retrospective legacy FIRMS / local ERA5 preview (2024–25)."""
import argparse
import csv
import hashlib
import io
import json
import re
import shutil
import tempfile
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

from scripts.bulk import n07_bulk_pilot as p, n07_bulk_silver_preview as s
from scripts.bulk import n07_fire_event_preview as fire, n07_preview_archive as archive
from scripts.bulk import n07_backfill_batch as base

FIRMS = re.compile(r'bulk/v1/data/raw/nasa_firms/(?:viirs_sp_historical|viirs_sp_legacy_gapfill_2024_2025)/VIIRS_NOAA20_SP/(202[345])/(\d{4}-\d{2}-\d{2})_([1-5])d\.csv')
CAP = 128 * 1024**2


def plan(inventory, start, end):
    a,b = archive.checked_day(start),archive.checked_day(end)
    p.require(date(2023,6,1)<=a<=b<=date(2025,12,31) and (b-a).days<31,'select at most 31 UTC dates in reviewed scope')
    raw=Path(inventory).read_bytes()
    p.require(len(raw)<=2*1024**2,'inventory byte cap')
    rows=list(csv.DictReader(io.StringIO(raw.decode('utf-8-sig'))))
    objects={r['path']:int(r['bytes']) for r in rows}
    p.require(len(objects)==len(rows) and all(v>=0 for v in objects.values()),'invalid inventory')
    shards=[]
    for path in objects:
        m=FIRMS.fullmatch(path)
        if m:
            first=date.fromisoformat(m[2]); last=first+timedelta(days=int(m[3])-1)
            p.require(first.year==int(m[1]),'shard year mismatch')
            shards.append((first,last,path))
    decisions=[]; needed={}
    for i in range((b-a).days+1):
        day=a+timedelta(days=i); ds=day.isoformat(); month=ds[:7]
        matches=[path for first,last,path in shards if first<=day<=last]
        reason=None; paths={}
        if ds not in p.plan_month(month)['selected_dates']: reason='CANONICAL_DAY_EXCLUDED'
        elif len(matches)!=1: reason='MISSING_OR_AMBIGUOUS_LEGACY_SHARD'
        else:
            path=matches[0]
            prefix = 'experiments/era5_monthly_vn_bbox_v1/' if month < '2023-12' else p.ERA_PREFIX
            paths={'firms':path,'audit':path[:-4]+'.audit.json',
                   'aq':f'{p.AQ_PREFIX}year={day.year}/openaq_archive_{day.year}.tar',
                   'era':f'{prefix}verified/{month}/era5_vn_bbox_{month}.grib',
                   'state':f'{prefix}state/{month}.json'}
            if prefix != p.ERA_PREFIX: paths['era_manifest']=f'{prefix}verified/{month}/manifest.json'
            if not all(0<objects.get(k,0)<=p.MAX_BYTES for k in paths.values()): reason='MISSING_OR_OVERSIZE_OBJECT'
        if reason: decisions.append(dict(day_utc=ds,status='NOT_SELECTED',reason=reason)); continue
        needed.update({k:objects[k] for k in paths.values()})
        decisions.append(dict(day_utc=ds,status='METADATA_CANDIDATE',objects=paths))
    p.require(sum(needed.values())<=CAP,'aggregate staging cap exceeded')
    return dict(schema='n07_inventory_backfill_plan_v1',inventory_sha256=p.sha(raw),start=start,end=end,decisions=decisions,objects=needed,bytes=sum(needed.values()),processing_authorized=False,publish_authorized=False)


def cached(root, remote):
    return root/hashlib.sha256(remote.encode()).hexdigest()/Path(remote).name


def stage(plan_doc, cache, metadata, reuse_aq=None, reuse_shards=None):
    manifest=p.load_metadata(metadata)['openaq_yearly_manifest.json']
    cache.mkdir(parents=True,exist_ok=True); missing={}
    for remote,size in plan_doc['objects'].items():
        dest=cached(cache,remote)
        if not dest.exists():
            local=None
            if reuse_aq and remote.startswith(p.AQ_PREFIX):
                year=int(remote.rsplit('_',1)[-1].split('.')[0]); pack,_=p.aq_index(manifest,year)
                if reuse_aq.is_file() and reuse_aq.stat().st_size==size and p.sha(reuse_aq.read_bytes())==pack['sha256']: local=reuse_aq
            if reuse_shards and '/nasa_firms/' in remote:
                candidate=reuse_shards/Path(remote).name
                if candidate.is_file() and candidate.stat().st_size==size: local=candidate
            if local:
                dest.parent.mkdir(parents=True,exist_ok=True)
                with dest.open('xb') as out,local.open('rb') as inp: shutil.copyfileobj(inp,out)
            else: missing[remote]=size
        if dest.exists(): p.require(dest.is_file() and dest.stat().st_size==size,'cached object size mismatch')
    if missing:
        from huggingface_hub import bucket_info, list_bucket_tree, download_bucket_files
        from src.events.cloud_sync import resolve_hf_read_token
        import os
        token,_=resolve_hf_read_token(repo_root=Path(os.environ.get('N07_AUTH_REPO',str(fire.ROOT))))
        p.require(getattr(bucket_info(p.BUCKET,token=token),'private',None) is True,'private bucket guard')
        p.verify_remote_sizes({k:(k,v) for k,v in missing.items()},list_bucket_tree,token)
        with tempfile.TemporaryDirectory(dir=cache) as tmp:
            root=Path(tmp)
            pairs=[(k,cached(root,k)) for k in missing]
            for _,path in pairs: path.parent.mkdir(parents=True,exist_ok=True)
            download_bucket_files(p.BUCKET,files=[(k,str(path)) for k,path in pairs],token=token,raise_on_missing_files=True)
            for k,path in pairs: p.require(path.is_file() and path.stat().st_size==missing[k],'download size mismatch')
            for k,path in pairs:
                dest=cached(cache,k); dest.parent.mkdir(parents=True,exist_ok=True)
                with dest.open('xb') as out,path.open('rb') as inp: shutil.copyfileobj(inp,out)
    print(json.dumps(dict(status='STAGED_SIZE_CHECK_PASS',downloaded_bytes=sum(missing.values()),required_bytes=plan_doc['bytes'],content_validation='PENDING_RUN')),flush=True)


def process_day(spark,day,work,files,aq,audit,fcheck,state,plan_doc):
    from src.processing import firms,era5
    fpath=work/'nasa_firms'/'VIIRS_NOAA20_SP'/'day.csv'; fpath.parent.mkdir(parents=True)
    fields,n=base.slice_firms(files['firms'],fpath,day,fcheck['daily_counts'].get(day.isoformat(),0))
    epath=work/'day.grib'; count=base.slice_era(files['era'],epath,day)
    contract=work/'contracts/schemas/table_contracts.json'; contract.parent.mkdir(parents=True)
    shutil.copyfile(fire.ROOT/'contracts/schemas/table_contracts.json',contract)
    start=datetime.combine(day,time(),tzinfo=timezone.utc)
    f=firms._build_silver_verified(spark,work,'preview',{fields:[fpath.as_posix()]},n)
    e=era5._build_silver_verified(spark,work,'preview',[(epath,start,start+timedelta(days=1),count)])
    p.require(f['silver_rows']+f['duplicates_removed']==n and e['silver_rows']==24*33*65,'Silver count mismatch')
    report=dict(schema='n07_bulk_silver_preview_v1',day_utc=day.isoformat(),processing_authorized=False,publish_authorized=False,
                limitations=['Independent UTC-day FIRMS/ERA5 preview; AQ not evaluated; no cross-day reconciliation, next-day 00:00 weather, production QC or publication.'],
                aq_archive_integrity={k:aq[k] for k in ('sha256','rows','status')},firms_silver=f,era5_silver=e,
                raw_sha256={'openaq':aq['sha256'],'firms':audit['sha256_local'],'era5':state['sha256']},
                slice_sha256={'firms':p.sha(fpath.read_bytes()),'era5':p.sha(epath.read_bytes())})
    s.curated_preview(spark,work,report)
    preview=fire.from_spark(spark,work,report,day)
    for name in (archive.BATCH_CODE,archive.INVENTORY_CODE): preview['provenance']['code_sha256'][name]=archive.file_sha(fire.ROOT/name)
    preview['provenance']['inventory_sha256']=plan_doc['inventory_sha256']
    selected=next(r['objects'] for r in plan_doc['decisions'] if r['day_utc']==day.isoformat())
    preview['provenance']['source_objects']=selected
    preview['provenance']['source_metadata_sha256']={k:archive.file_sha(files[k]) for k in ('audit','state','era_manifest') if k in files}
    report.update(event_preview=preview,status='ISOLATED_FIRE_EVENT_PREVIEW_PASS',active_stage='COMPLETE')
    return report


def verify_firms(raw_path,audit_path,remote,day):
    from scripts.bulk.firms_vn_guarded import audit_one, BBOX, validate_csv
    from collections import Counter
    audit=json.loads(audit_path.read_bytes()); m=FIRMS.fullmatch(remote)
    p.require(m is not None,'unexpected FIRMS path')
    first=date.fromisoformat(m[2]); count=int(m[3]); last=first+timedelta(days=count-1)
    p.require(first<=day<=last,'FIRMS target outside window')
    if audit.get('audit_kind')=='NASA_FIRMS_RETROSPECTIVE_LOCAL_INTEGRITY_V1':
        p.require(audit['window_start']==first.isoformat() and audit['window_end_inclusive']==last.isoformat() and audit['relative_raw_path']==f'firms_vn_viirs_sp/VIIRS_NOAA20_SP/{m[1]}/{raw_path.name}' and audit['provenance_level']=='RETROSPECTIVE_LOCAL_ONLY_NOT_PROVIDER_ATTESTED','FIRMS audit scope mismatch')
        return audit,p.read_firms(raw_path,audit,day)
    p.require('/viirs_sp_historical/' in remote,'legacy audit schema only allowed for historical namespace')
    task=dict(source='VIIRS_NOAA20_SP',start=first.isoformat(),end=last.isoformat(),days=count)
    p.require(audit.get('end')==task['end'] and audit.get('bbox_wsen')==BBOX and audit.get('source_system')=='NASA FIRMS area API' and audit.get('dataset')==task['source'],'original FIRMS audit scope mismatch')
    ok,_=audit_one(raw_path,audit_path,task)
    p.require(ok,'original FIRMS audit failed (SHA/size/schema/rows)')
    data=raw_path.read_bytes(); reader,fields=p.csv_rows(data)
    p.require(p.FIRMS_COLUMNS.issubset(fields),'FIRMS processing columns missing')
    counts=Counter()
    for row in reader:
        p.require(None not in row and all(v is not None for v in row.values()),'malformed FIRMS CSV row')
        t=row['acq_time'].strip(); p.require(bool(re.fullmatch(r'\d{1,4}',t)),'invalid FIRMS time')
        datetime.strptime(t.zfill(4),'%H%M'); counts[row['acq_date']]+=1
    p.require(sum(counts.values())==audit['row_count'],'FIRMS count mismatch')
    # Derived view, not a rewritten source audit. Original audit digest is stored in provenance.
    return {**audit,'sha256_local':audit['sha256']},dict(status='VERIFIED_BYTES_AND_ROWS',daily_counts=dict(counts))


def run(doc,cache,metadata,db,reports):
    archive.checked_db(db)
    existing=archive.catalog(db,doc['start'],doc['end'])['days'] if db.exists() else []
    done={r['day_utc'] for r in existing}
    pending=[r for r in doc['decisions'] if r['status']=='METADATA_CANDIDATE' and r['day_utc'] not in done]
    for r in doc['decisions']:
        if r['day_utc'] in done: print(json.dumps(dict(status='SKIPPED_COMMITTED',day_utc=r['day_utc'])),flush=True)
        elif r['status']=='NOT_SELECTED': print(json.dumps(r),flush=True)
    if not pending: return
    manifest=p.load_metadata(metadata)['openaq_yearly_manifest.json']; aq_checks={}; era_checks={}; fire_checks={}
    reports.mkdir(parents=True,exist_ok=True); spark=None
    try:
        for row in pending:
            day=date.fromisoformat(row['day_utc']); paths=row['objects']; files={k:cached(cache,v) for k,v in paths.items()}
            for k,path in files.items(): p.require(path.is_file() and path.stat().st_size==doc['objects'][paths[k]],'staged object size mismatch')
            if paths['aq'] not in aq_checks:
                aq=p.read_aq_pack(files['aq'],manifest,day); p.require(aq['status']=='VERIFIED_BYTES_AND_ROWS','AQ integrity blocked'); aq_checks[paths['aq']]=aq
            aq=aq_checks[paths['aq']]
            if paths['firms'] not in fire_checks:
                fire_checks[paths['firms']]=verify_firms(files['firms'],files['audit'],paths['firms'],day)
            audit,fcheck=fire_checks[paths['firms']]
            if paths['era'] not in era_checks:
                state=json.loads(files['state'].read_bytes()); mf=json.loads(files['era_manifest'].read_bytes()) if 'era_manifest' in files else None; e=p.read_era(files['era'],state,day,cloud_manifest=mf); p.require(e['status']=='VERIFIED_BYTES_AND_FIELD_GRID','ERA5 verification blocked'); era_checks[paths['era']]=(state,e)
            state,e=era_checks[paths['era']]; p.require(day.isoformat() in e['selected_dates'],'ERA5 day not selected')
            path=reports/f'{day.isoformat()}.json'
            expected={'openaq':aq['sha256'],'firms':audit['sha256_local'],'era5':state['sha256']}
            if path.exists():
                saved=json.loads(path.read_bytes()); p.require(saved['day_utc']==day.isoformat() and saved['raw_sha256']==expected,'existing report input mismatch')
            else:
                if spark is None:
                    spark=s.spark_session(); p.require(spark.conf.get('spark.sql.session.timeZone')=='UTC','Spark UTC required')
                with tempfile.TemporaryDirectory(prefix='n07-inventory-') as tmp: report=process_day(spark,day,Path(tmp),files,aq,audit,fcheck,state,doc)
                # Atomic report creation, single writer expected; preserve existing output.
                with tempfile.NamedTemporaryFile(dir=reports,mode='w',encoding='utf-8',delete=False) as out:
                    json.dump(report,out,indent=2,allow_nan=False); temp=Path(out.name)
                try:
                    p.require(not path.exists(),'concurrent report writer'); temp.rename(path)
                finally:
                    if temp.exists(): temp.unlink()
            print(json.dumps(archive.ingest(db,path)),flush=True)
    finally:
        if spark is not None: spark.stop()


def main():
    ap=argparse.ArgumentParser(description=__doc__); ap.add_argument('action',choices=['plan','stage','run'])
    ap.add_argument('--inventory',type=Path,required=True); ap.add_argument('--start',required=True); ap.add_argument('--end',required=True)
    for name in ('cache','metadata','reuse-aq','reuse-shards','db','reports'): ap.add_argument('--'+name,type=Path)
    a=ap.parse_args()
    try:
        doc=plan(a.inventory,a.start,a.end)
        if a.action=='plan': print(json.dumps(doc,indent=2))
        else:
            p.require(a.cache is not None and a.metadata is not None,'cache and metadata required')
            if a.action=='stage': stage(doc,a.cache,a.metadata,a.reuse_aq,a.reuse_shards)
            else:
                p.require(a.db is not None and a.reports is not None,'db and reports required'); run(doc,a.cache,a.metadata,a.db,a.reports)
                if a.db.exists(): print(json.dumps(archive.catalog(a.db,a.start,a.end),indent=2))
    except Exception as exc:
        print(json.dumps(p.error_record(exc))); return 1
    return 0


if __name__=='__main__': raise SystemExit(main())
