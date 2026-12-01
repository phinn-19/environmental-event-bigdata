"""Read-only historical bulk pilot. No canonical manifests, Spark or HF writes."""
from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import io
import json
import re
import tarfile
import tempfile
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path, PurePosixPath
from zipfile import ZipFile

from scripts.bulk.firms_vn_guarded import validate_csv
from scripts.bulk.era5_monthly_bulk_staging import plan_month, quick_grib_structure, PARAM_IDS

BUCKET = 'CourseworkBigData/env-event-lake'
DAY = date(2024, 11, 17)
AQ_PREFIX = 'bulk/v1/data/raw/openaq_archive/yearly_packs_v1/'
FIRMS_PREFIX = 'bulk/v1/data/raw/nasa_firms/viirs_sp_legacy_gapfill_2024_2025/VIIRS_NOAA20_SP/2024/'
ERA_PREFIX = 'experiments/era5_local_monthly_vn_bbox_v1/'
META = {'openaq_yearly_manifest.json': AQ_PREFIX+'openaq_archive_yearly_packs_manifest_v1.json',
        'firms_sample_audit.json': FIRMS_PREFIX+'2024-11-13_5d.audit.json',
        'era5_monthly_state.json': ERA_PREFIX+'state/2024-11.json'}
MAX_BYTES = 64 * 1024**2
MAX_MEMBER = 4 * 1024**2
FIRMS_COLUMNS = set('latitude longitude bright_ti4 scan track acq_date acq_time satellite instrument confidence version bright_ti5 frp daynight'.split())


class PilotError(ValueError):
    """A bounded diagnostic from our own checks (never raw data or token)."""


def require(condition, reason):
    if not condition:
        raise PilotError(reason)


def error_record(exc):
    result={'status':'BLOCKED','error_type':type(exc).__name__}
    if isinstance(exc, PilotError):
        result['reason']=str(exc)
    return result


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def verify_file(path, size, digest):
    require(type(size) is int and 0 < size <= MAX_BYTES, 'invalid declared size')
    require(path.is_file() and path.stat().st_size == size, 'raw size mismatch')
    h = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(1024**2), b''):
            h.update(chunk)
    require(h.hexdigest() == digest, 'raw SHA256 mismatch')


def load_metadata(path):
    with ZipFile(path) as z:
        require(len(z.namelist()) == 4 and set(z.namelist()) == set(META)|{'download_report.json'}, 'unexpected metadata ZIP entries')
        for item in z.infolist():
            require(0 < item.file_size <= 10*1024**2, 'metadata size cap')
        records = json.loads(z.read('download_report.json'))
        require(len(records) == 3 and {r['file'] for r in records} == set(META), 'metadata report incomplete')
        docs = {}
        for r in records:
            name = r['file']; raw = z.read(name)
            require(r['remote_path'] == META[name] and r['bytes'] == len(raw) and r['sha256'] == sha(raw), 'metadata integrity mismatch')
            docs[name] = json.loads(raw)
    return docs


def aq_index(doc, year):
    require(doc['schema'] == 'OPENAQ_ARCHIVE_RETROSPECTIVE_YEAR_PACKS_V1', 'unexpected OpenAQ manifest schema')
    require(doc['target_private_bucket'] == BUCKET, 'OpenAQ bucket mismatch')
    packs = [p for p in doc['packs'] if p['year'] == year]
    require(len(packs) == 1, 'OpenAQ pack absent or ambiguous')
    pack = packs[0]
    require(pack['remote_path'] == f'{AQ_PREFIX}year={year}/openaq_archive_{year}.tar', 'unexpected pack path')
    records = [m for m in doc['members'] if m['year'] == year]
    index = {m['relative_path']:m for m in records}
    require(len(index) == len(records) == pack['file_count'] and sum(m['row_count'] for m in records) == pack['row_count'], 'OpenAQ index/count mismatch')
    for name, m in index.items():
        p = PurePosixPath(name)
        require(not p.is_absolute() and '..' not in p.parts and '\\' not in name and p.suffixes[-2:] == ['.csv','.gz'], 'unsafe OpenAQ member path')
        require(0 < m['size_bytes'] <= MAX_MEMBER and m['row_count'] >= 0, 'invalid OpenAQ member limits')
    return pack, index


def csv_rows(raw):
    reader = csv.DictReader(io.StringIO(raw.decode('utf-8-sig'), newline=''), strict=True)
    fields = reader.fieldnames or []
    require(bool(fields) and len(fields) == len(set(fields)) and all(fields), 'invalid CSV header')
    return reader, fields


def utc_day(text):
    dt = datetime.fromisoformat(text.replace('Z', '+00:00'))
    require(dt.tzinfo is not None and dt.utcoffset() is not None, 'naive OpenAQ timestamp')
    return dt.astimezone(timezone.utc).date()


def read_aq_pack(path, doc, target=DAY, *, observe=None):
    pack, index = aq_index(doc, target.year)
    verify_file(path, pack['archive_bytes'], pack['sha256'])
    seen=set(); headers=Counter(); dates=Counter(); rows=0; unknown=0
    with tarfile.open(path, 'r:') as tar:
        for member in tar:
            if member.isdir():
                continue  # never extract members to disk
            require(member.isfile() and member.name in index and member.name not in seen, 'unlisted, duplicate or nonregular TAR member')
            meta=index[member.name]; seen.add(member.name)
            require(member.size == meta['size_bytes'], 'OpenAQ member size mismatch')
            with tar.extractfile(member) as f:
                raw=f.read(MAX_MEMBER+1)
            require(len(raw)==member.size and sha(raw)==meta['sha256'], 'OpenAQ member SHA mismatch')
            with gzip.GzipFile(fileobj=io.BytesIO(raw)) as f:
                decoded=f.read(MAX_MEMBER+1)
            require(len(decoded)<=MAX_MEMBER, 'OpenAQ decompressed member cap')
            reader, fields=csv_rows(decoded); headers[tuple(fields)]+=1; n=0
            for row in reader:
                require(None not in row and all(v is not None for v in row.values()), 'malformed OpenAQ CSV row')
                n+=1
                if 'datetime' in fields:
                    day=utc_day(row['datetime']); dates[day]+=1
                    if observe is not None:
                        observe(row, day)
                else:
                    unknown+=1
            require(n==meta['row_count'], 'OpenAQ member row count mismatch'); rows+=n
    require(seen==set(index) and rows==pack['row_count'], 'missing OpenAQ member or row mismatch')
    start=target-timedelta(days=30)
    return {'status':'VERIFIED_BYTES_AND_ROWS' if not unknown else 'PARTIAL_TIMESTAMP_COLUMN_UNKNOWN',
            'sha256':pack['sha256'],'members':len(seen),'rows':rows,
            'headers':[{'columns':list(k),'files':v} for k,v in sorted(headers.items())],
            'unmapped_timestamp_rows':unknown,'target_rows_utc':dates[target] if not unknown else None,
            'lookback_rows_utc':sum(n for d,n in dates.items() if start<=d<target) if not unknown else None,
            'lookback_days_with_rows':sum(start<=d<target for d in dates) if not unknown else None,
            'provenance':'RETROSPECTIVE_LOCAL_ONLY_NOT_PROVIDER_ATTESTED',
            'hourly_semantics':'NOT_VALIDATED', 'sensor_license_flags':'NOT_VALIDATED'}


def read_firms(path, audit, target=DAY):
    require(audit['audit_kind']=='NASA_FIRMS_RETROSPECTIVE_LOCAL_INTEGRITY_V1' and audit['source_product']=='VIIRS_NOAA20_SP', 'unsupported FIRMS audit/product')
    start=date.fromisoformat(audit['window_start']); end=date.fromisoformat(audit['window_end_inclusive'])
    require(start<=target<=end and 0<=(end-start).days<5, 'FIRMS day outside bounded shard')
    verify_file(path,audit['size_bytes'],audit['sha256_local']); raw=path.read_bytes()
    info=validate_csv(raw,audit['source_product'],start,end)
    require(info['row_count']==audit['row_count_from_v2_audit'], 'FIRMS row count mismatch')
    reader,fields=csv_rows(raw); require(FIRMS_COLUMNS.issubset(fields), 'FIRMS processing columns missing')
    counts=Counter()
    for row in reader:
        require(None not in row and all(v is not None for v in row.values()), 'malformed FIRMS row')
        time=row['acq_time'].strip()
        require(bool(re.fullmatch(r'\d{1,4}',time)), 'invalid FIRMS time')
        datetime.strptime(time.zfill(4), '%H%M')
        counts[row['acq_date']]+=1
    return {'status':'VERIFIED_BYTES_AND_ROWS','sha256':audit['sha256_local'],'rows':info['row_count'],
            'target_rows_utc':counts[target.isoformat()],'daily_counts':dict(sorted(counts.items())),
            'source_product':audit['source_product'],'provenance':audit['provenance_level']}


def check_era_state(state, target=DAY, *, cloud_manifest=None):
    plan=plan_month(target.isoformat()[:7]); fields=plan['expected_fields']
    for key in ('month','dataset','request','request_sha256','selected_dates','excluded_pass_dates','expected_fields'):
        require(state[key]==plan[key], 'ERA5 state/plan mismatch: '+key)
    require(target.isoformat() in plan['selected_dates'], 'target excluded from monthly GRIB')
    if cloud_manifest is not None:
        from scripts.bulk.era5_hf_staging_verify import reconcile_month
        reconcile_month(target.isoformat()[:7],state,cloud_manifest,state['size_bytes'],state['sha256'])
        require(state['status']=='PASS','ERA5 cloud state not PASS')
    else:
        require(state['status']=='AUDIT_PASS_LOCAL_STAGING_ONLY','ERA5 local staging not PASS')
    require(state['audit_status']=='PASS' and state['grid_dimensions']=='33x65','ERA5 staging audit not PASS')
    require(all(state[k]==fields for k in ('audited_grib_messages','counted_grib_messages','unique_date_hour_parameter')), 'ERA5 audit counts mismatch')
    return plan


def read_era(path,state,target=DAY,*,cloud_manifest=None):
    plan=check_era_state(state,target,cloud_manifest=cloud_manifest); verify_file(path,state['size_bytes'],state['sha256'])
    count=quick_grib_structure(path); require(count==plan['expected_fields'], 'ERA5 GRIB structure count mismatch')
    result={'status':'PARTIAL_ECCODES_UNAVAILABLE','sha256':state['sha256'],'messages':count,'selected_dates':plan['selected_dates'],'target_messages':None,'canonical_status':'NOT_PROMOTED'}
    try:
        from eccodes import codes_get, codes_grib_new_from_file, codes_release
    except ImportError:
        return result
    expected={(int(d.replace('-','')),h*100,p) for d in plan['selected_dates'] for h in range(24) for p in PARAM_IDS}
    seen=Counter()
    with path.open('rb') as f:
        while (msg:=codes_grib_new_from_file(f)) is not None:
            try:
                get=lambda key: codes_get(msg,key)
                key=(int(get('validityDate')),int(get('validityTime')),int(get('paramId')))
                require(key in expected and not seen[key], 'unexpected/duplicate ERA5 field')
                require(get('gridType')=='regular_ll' and (int(get('Ni')),int(get('Nj')))==(33,65), 'ERA5 grid mismatch')
                for k in ('iDirectionIncrementInDegrees','jDirectionIncrementInDegrees'):
                    require(abs(float(get(k))-.25)<1e-6, 'ERA5 increment mismatch')
                for axis, bounds in [('latitude',(8,24)),('longitude',(102,110))]:
                    coords=sorted(float(get(axis+'Of'+end+'GridPointInDegrees')) for end in ('First','Last'))
                    require(all(abs(a-b)<.001 for a,b in zip(coords,bounds)), 'ERA5 bbox mismatch')
                seen[key]+=1
            finally:
                codes_release(msg)
    require(set(seen)==expected, 'missing ERA5 fields')
    result.update(status='VERIFIED_BYTES_AND_FIELD_GRID',target_messages=sum(k[0]==int(target.strftime('%Y%m%d')) for k in seen))
    return result


def verify_remote_sizes(objects, list_tree, token):
    for remote, expected in objects.values():
        prefix=remote.rsplit('/',1)[0]+'/'
        matches=[obj for obj in list_tree(BUCKET,prefix=prefix,recursive=False,token=token)
                 if getattr(obj,'type',None)=='file' and obj.path==remote]
        require(len(matches)==1 and matches[0].size==expected, 'remote raw object missing or size differs from reviewed metadata')


def run(metadata, *, download=False, raw_dir=None):
    docs=load_metadata(metadata); aq=docs['openaq_yearly_manifest.json']; firms=docs['firms_sample_audit.json']; era=docs['era5_monthly_state.json']
    pack,_=aq_index(aq,DAY.year); check_era_state(era)
    objects={'aq.tar':(pack['remote_path'],pack['archive_bytes']), 'firms.csv':(FIRMS_PREFIX+'2024-11-13_5d.csv',firms['size_bytes']), 'era.grib':(ERA_PREFIX+'verified/2024-11/era5_vn_bbox_2024-11.grib',era['size_bytes'])}
    require(all(type(n) is int and n>0 for _,n in objects.values()) and sum(n for _,n in objects.values())<=MAX_BYTES, 'pilot transfer cap')
    report={'schema':'n07_bulk_read_pilot_v1','day_utc':DAY.isoformat(),'status':'METADATA_PLAN_ONLY','objects':objects,'expected_bytes':sum(n for _,n in objects.values()),'checks':{},'processing_authorized':False,'publish_authorized':False,'limitations':['No canonical manifest generated; no Spark/Silver/Curated or event processing','OpenAQ hourly aggregation, sensor identity, flags and use rights require review','ERA5 checks field/grid scope, not scientific values or canonical promotion']}
    if not download and raw_dir is None: return report
    def inspect(base):
        for name,func in [('openaq',lambda:read_aq_pack(base/'aq.tar',aq)),('firms',lambda:read_firms(base/'firms.csv',firms)),('era5',lambda:read_era(base/'era.grib',era))]:
            try: report['checks'][name]=func()
            except Exception as exc:
                # Never emit exceptions from remote libraries or data values.
                report['checks'][name]=error_record(exc)
        report['status']='RAW_READ_PASS' if all(c['status'].startswith('VERIFIED_') for c in report['checks'].values()) else 'PARTIAL_OR_BLOCKED'
    if raw_dir is not None: inspect(raw_dir)
    else:
        from huggingface_hub import bucket_info, download_bucket_files, list_bucket_tree
        from src.events.cloud_sync import resolve_hf_read_token
        token,_=resolve_hf_read_token()
        require(getattr(bucket_info(BUCKET,token=token),'private',None) is True,'private bucket guard')
        verify_remote_sizes(objects, list_bucket_tree, token)
        with tempfile.TemporaryDirectory(prefix='n07-bulk-pilot-') as tmp:
            base=Path(tmp)
            download_bucket_files(BUCKET,files=[(remote,str(base/name)) for name,(remote,_) in objects.items()],token=token,raise_on_missing_files=True)
            inspect(base)
    return report


def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('--metadata',type=Path,required=True); p.add_argument('--out',type=Path,required=True)
    g=p.add_mutually_exclusive_group(); g.add_argument('--download',action='store_true'); g.add_argument('--raw-dir',type=Path)
    a=p.parse_args()
    if a.out.exists(): p.error('report already exists; choose new path')
    try: report=run(a.metadata,download=a.download,raw_dir=a.raw_dir)
    except Exception as exc:
        report={'schema':'n07_bulk_read_pilot_v1',**error_record(exc),'processing_authorized':False,'publish_authorized':False}
    with a.out.open('x',encoding='utf-8') as f: json.dump(report,f,indent=2)
    print(json.dumps(report,indent=2))
    return 0 if report['status'] in ('RAW_READ_PASS','METADATA_PLAN_ONLY') else 1


if __name__=='__main__': raise SystemExit(main())
