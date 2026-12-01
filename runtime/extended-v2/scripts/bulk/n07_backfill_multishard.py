"""Multi-shard November 2024 offline FIRMS/ERA5 continuation; isolated archive only."""
import argparse
import json
import shutil
import tempfile
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

from scripts.bulk import n07_bulk_pilot as p, n07_bulk_silver_preview as s
from scripts.bulk import n07_fire_event_preview as fire, n07_preview_archive as archive
from scripts.bulk import n07_backfill_batch as base

SHARDS = {'2024-11-23_5d': (1223, 32149), '2024-11-28_5d': (1225, 133817)}


def remote_for(shard):
    audit_size, csv_size = SHARDS[shard]
    return {shard+'.audit.json': (p.FIRMS_PREFIX+shard+'.audit.json', audit_size),
            shard+'.csv': (p.FIRMS_PREFIX+shard+'.csv', csv_size)}


def window(shard):
    p.require(shard in SHARDS, 'unsupported shard')
    start = date.fromisoformat(shard[:10])
    return start, start+timedelta(days=4)


def select_days(start, end):
    a,b = archive.checked_day(start), archive.checked_day(end)
    p.require(date(2024,11,23)<=a<=b<=date(2024,11,30), 'select 23..30 November 2024 only')
    return [a+timedelta(days=i) for i in range((b-a).days+1)]


def shard_for(day):
    for shard in SHARDS:
        start,end=window(shard)
        if start<=day<=end: return shard
    raise ValueError('day outside known shards')


def audit_from(stage, shard):
    remote=remote_for(shard)
    start,end=window(shard)
    path=stage/f'{shard}.audit.json'
    p.require(path.stat().st_size==remote[path.name][1], 'FIRMS audit size mismatch')
    doc=json.loads(path.read_bytes())
    p.require(doc['window_start']==start.isoformat() and doc['window_end_inclusive']==end.isoformat(), 'unexpected FIRMS shard scope')
    p.require(doc['relative_raw_path']==f'firms_vn_viirs_sp/VIIRS_NOAA20_SP/2024/{shard}.csv' and doc['size_bytes']==remote[f'{shard}.csv'][1], 'unexpected FIRMS shard path/size')
    p.require(doc['provenance_level']=='RETROSPECTIVE_LOCAL_ONLY_NOT_PROVIDER_ATTESTED', 'unexpected FIRMS provenance')
    p.verify_file(stage/f'{shard}.csv',doc['size_bytes'],doc['sha256_local'])
    p.read_firms(stage/f'{shard}.csv',doc,start)
    return doc


def stage_download(stage, shard):
    remote=remote_for(shard)
    stage.mkdir(parents=True,exist_ok=True)
    exists=[(stage/name).exists() for name in remote]
    if all(exists):
        audit_from(stage,shard)
        print('STAGING_REUSE_PASS')
        return
    p.require(not any(exists), 'partial staging; preserve files and use a new stage directory')
    from huggingface_hub import bucket_info, list_bucket_tree, download_bucket_files
    from src.events.cloud_sync import resolve_hf_read_token
    token,_=resolve_hf_read_token()
    p.require(getattr(bucket_info(p.BUCKET,token=token),'private',None) is True,'private bucket guard')
    p.verify_remote_sizes(remote,list_bucket_tree,token)
    with tempfile.TemporaryDirectory(dir=stage) as tmp:
        base=Path(tmp)
        download_bucket_files(p.BUCKET,files=[(remote,str(base/name)) for name,(remote,_) in remote.items()],token=token,raise_on_missing_files=True)
        audit_from(base,shard)
        for name in remote:
            with (stage/name).open('xb') as out, (base/name).open('rb') as inp:
                shutil.copyfileobj(inp,out)
    print('STAGING_DOWNLOAD_PASS')


def process_day(spark,day,work,raw,stage,docs,audit,counts,aq):
    shard=shard_for(day)
    from src.processing import firms,era5
    fpath=work/'nasa_firms'/'VIIRS_NOAA20_SP'/'day.csv'; fpath.parent.mkdir(parents=True)
    fields,n=base.slice_firms(stage/f'{shard}.csv',fpath,day,counts.get(day.isoformat(),0))
    epath=work/'day.grib'; count=base.slice_era(raw/'era.grib',epath,day)
    contract=work/'contracts/schemas/table_contracts.json'; contract.parent.mkdir(parents=True)
    shutil.copyfile(fire.ROOT/'contracts/schemas/table_contracts.json',contract)
    start=datetime.combine(day,time(),tzinfo=timezone.utc)
    f=firms._build_silver_verified(spark,work,'preview',{fields:[fpath.as_posix()]},n)
    e=era5._build_silver_verified(spark,work,'preview',[(epath,start,start+timedelta(days=1),count)])
    p.require(f['silver_rows']+f['duplicates_removed']==n and e['silver_rows']==24*33*65,'Silver count mismatch')
    report=dict(schema='n07_bulk_silver_preview_v1',day_utc=day.isoformat(),processing_authorized=False,publish_authorized=False,
                limitations=['Independent UTC-day FIRMS/ERA5 preview; AQ not evaluated; no cross-day reconciliation or production QC/publication.'],
                aq_archive_integrity={'sha256':aq['sha256'],'rows':aq['rows'],'status':aq['status']},firms_silver=f,era5_silver=e,
                raw_sha256={'openaq':aq['sha256'],'firms':audit['sha256_local'],'era5':docs['era5_monthly_state.json']['sha256']},
                slice_sha256={'firms':p.sha(fpath.read_bytes()),'era5':p.sha(epath.read_bytes())})
    s.curated_preview(spark,work,report)
    preview=fire.from_spark(spark,work,report,day)
    preview['provenance']['code_sha256'][archive.BATCH_CODE]=archive.file_sha(fire.ROOT/archive.BATCH_CODE)
    preview['provenance']['code_sha256'][archive.MULTI_SHARD_CODE]=archive.file_sha(fire.ROOT/archive.MULTI_SHARD_CODE)
    report.update(event_preview=preview,status='ISOLATED_FIRE_EVENT_PREVIEW_PASS',active_stage='COMPLETE')
    return report


def run(metadata,raw,stage,db,reports,days):
    docs=p.load_metadata(metadata)
    archive.checked_db(db)
    existing=archive.catalog(db,days[0].isoformat(),days[-1].isoformat())['days'] if db.exists() else []
    done={r['day_utc']:r for r in existing}; pending=[]
    for day in days:
        if day.isoformat() in done: print(json.dumps({'status':'SKIPPED_COMMITTED',**done[day.isoformat()]}),flush=True)
        else: pending.append(day)
    if not pending: return
    aq=p.read_aq_pack(raw/'aq.tar',docs['openaq_yearly_manifest.json'],pending[0])
    p.require(aq['status']=='VERIFIED_BYTES_AND_ROWS','AQ archive integrity not PASS')
    checks={}
    for shard in dict.fromkeys(shard_for(day) for day in pending):
        audit=audit_from(stage,shard)
        checks[shard]=(audit,p.read_firms(stage/f'{shard}.csv',audit,window(shard)[0]))
    echeck=p.read_era(raw/'era.grib',docs['era5_monthly_state.json'],pending[0])
    p.require(echeck['status']=='VERIFIED_BYTES_AND_FIELD_GRID' and all(d.isoformat() in echeck['selected_dates'] for d in pending),'ERA5 scope not verified')
    reports.mkdir(parents=True,exist_ok=True)
    spark=s.spark_session()
    try:
        p.require(spark.conf.get('spark.sql.session.timeZone')=='UTC','Spark UTC required')
        for day in pending:
            audit,fcheck=checks[shard_for(day)]
            path=reports/f'{day.isoformat()}.json'
            if path.exists():
                saved=json.loads(path.read_bytes())
                p.require(saved['day_utc']==day.isoformat() and saved['raw_sha256']=={'openaq':aq['sha256'],'firms':audit['sha256_local'],'era5':echeck['sha256']},'existing report scope/input differs')
            else:
                with tempfile.TemporaryDirectory(prefix='n07-batch-') as tmp:
                    report=process_day(spark,day,Path(tmp),raw,stage,docs,audit,fcheck['daily_counts'],aq)
                with path.open('x',encoding='utf-8') as out: json.dump(report,out,indent=2,allow_nan=False)
            print(json.dumps(archive.ingest(db,path)),flush=True)
    finally: spark.stop()


def main():
    ap=argparse.ArgumentParser(description=__doc__); sub=ap.add_subparsers(dest='action',required=True)
    st=sub.add_parser('stage'); st.add_argument('--stage',type=Path,required=True)
    go=sub.add_parser('run')
    for name in ('metadata','raw','stage','db','reports'): go.add_argument('--'+name,type=Path,required=True)
    go.add_argument('--start',required=True); go.add_argument('--end',required=True)
    a=ap.parse_args()
    try:
        if a.action=='stage':
            for shard in SHARDS: stage_download(a.stage,shard)
        else:
            run(a.metadata,a.raw,a.stage,a.db,a.reports,select_days(a.start,a.end))
            print(json.dumps(archive.catalog(a.db,a.start,a.end),indent=2))
    except Exception as exc:
        print(json.dumps(p.error_record(exc))); return 1
    return 0


if __name__=='__main__': raise SystemExit(main())
