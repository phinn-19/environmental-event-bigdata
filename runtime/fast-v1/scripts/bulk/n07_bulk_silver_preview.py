"""Isolated FIRMS/ERA5 Silver preview and OpenAQ observation profile. Never publish."""
from __future__ import annotations

import argparse
import csv
import json
import math
import re
import shutil
import tempfile
from collections import Counter, defaultdict
from datetime import datetime, time, timedelta, timezone
from pathlib import Path

from scripts.bulk import n07_bulk_pilot as p


class AQProfile:
    """Observe verified archive rows without assigning hourly intervals or QC flags."""
    def __init__(self):
        self.counts = Counter()
        self.units = Counter()
        self.times = defaultdict(set)
        self.identities = defaultdict(set)
        self.values = defaultdict(set)

    def observe(self, row, day):
        if not p.DAY-timedelta(days=30) <= day <= p.DAY:
            return
        p.require(set(('location_id','sensors_id','datetime','lat','lon','parameter','units','value')).issubset(row), 'AQ profile columns missing')
        self.counts['scope_rows'] += 1
        self.units[(row['parameter'], row['units'])] += 1
        if row['parameter'].strip().lower() != 'pm25':
            return
        self.counts['pm25_rows'] += 1
        try:
            sid = row['sensors_id'].strip(); loc = row['location_id'].strip()
            lat, lon, value = map(float, (row['lat'],row['lon'],row['value']))
            if not (sid.isdecimal() and int(sid)>0 and loc.isdecimal() and int(loc)>0 and -90<=lat<=90 and -180<=lon<=180 and math.isfinite(value) and value>=0):
                raise ValueError()
        except (ValueError, TypeError):
            self.counts['pm25_invalid_id_coordinate_or_value'] += 1
            return
        dt=datetime.fromisoformat(row['datetime'].replace('Z','+00:00')).astimezone(timezone.utc)
        self.identities[sid].add((loc,lat,lon))
        if row['units']!='µg/m³':
            self.counts['pm25_noncanonical_unit'] += 1
            return
        self.counts['pm25_numeric_canonical_unit_rows'] += 1
        self.counts['pm25_on_hour_rows'] += int(not (dt.minute or dt.second or dt.microsecond))
        self.times[sid].add(dt)
        self.values[(sid,dt)].add((loc,lat,lon,value))

    def report(self):
        groups=Counter(); target_keys=set(); lookback_dates=defaultdict(set); gaps=Counter()
        for sid,times in self.times.items():
            for dt in times:
                key=(sid,dt.hour)
                if dt.date()==p.DAY: target_keys.add(key)
                else: lookback_dates[key].add(dt.date())
            ordered=sorted(times)
            for a,b in zip(ordered,ordered[1:]):
                delta=(b-a).total_seconds()
                gaps['exactly_1h' if delta==3600 else 'shorter_than_1h' if delta<3600 else 'longer_than_1h']+=1
        for key in target_keys: groups['at_least_10_distinct_lookback_days' if len(lookback_dates[key])>=10 else 'fewer_than_10_distinct_lookback_days']+=1
        return {'counts':dict(self.counts), 'parameter_unit_counts':[{'parameter':a,'unit':b,'rows':n} for (a,b),n in sorted(self.units.items())],
                'pm25_sensors_with_numeric_canonical_units':len(self.times), 'sensor_location_coordinate_variants':sum(len(v)>1 for v in self.identities.values()),
                'conflicting_sensor_timestamp_keys':sum(len(v)>1 for v in self.values.values()), 'timestamp_gap_counts':dict(gaps),
                'target_sensor_hour_groups':len(target_keys), 'lookback_day_support_diagnostic':dict(groups),
                'hourly_semantics':'NOT_VALIDATED','flags':'UNKNOWN','license':'REVIEW_REQUIRED','baseline_authorized':False}


def slice_firms(source, dest, audit):
    check=p.read_firms(source,audit)
    with source.open(encoding='utf-8-sig',newline='') as inp, dest.open('x',encoding='utf-8',newline='') as out:
        reader=csv.DictReader(inp,strict=True); writer=csv.DictWriter(out,fieldnames=reader.fieldnames); writer.writeheader()
        n=0
        for row in reader:
            if row['acq_date']==p.DAY.isoformat(): writer.writerow(row); n+=1
    p.require(n==check['target_rows_utc'] and n>0,'FIRMS daily slice count mismatch')
    return tuple(reader.fieldnames),n


def slice_era(source,dest,state):
    check=p.read_era(source,state)
    p.require(check['status']=='VERIFIED_BYTES_AND_FIELD_GRID','ERA5 semantic grid validation required')
    from eccodes import codes_get,codes_grib_new_from_file,codes_release,codes_write
    count=0
    with source.open('rb') as inp,dest.open('xb') as out:
        while (msg:=codes_grib_new_from_file(inp)) is not None:
            try:
                if int(codes_get(msg,'validityDate'))==int(p.DAY.strftime('%Y%m%d')):
                    codes_write(msg,out); count+=1
            finally: codes_release(msg)
    p.require(count==check['target_messages']==120 and p.quick_grib_structure(dest)==count,'ERA5 daily slice mismatch')
    return count


# Report only allowlisted classifications and JVM class/method names. Do not
# serialize exception messages, command lines, environment variables or tokens.
_JAVA_NAME = re.compile(r"[A-Za-z0-9_.$<>]+\Z")
_JAVA_PATTERNS = {
    'WINDOWS_HADOOP_NATIVE_IO': ('nativeio$windows', 'access0'),
    'WINDOWS_HADOOP_HOME': ('winutils.exe', 'hadoop_home', 'hadoop.home.dir'),
    'ACCESS_DENIED': ('accessdeniedexception', 'permission denied', 'access is denied'),
    'JAVA_MEMORY': ('outofmemoryerror', 'java heap space'),
    'DISK_FULL': ('no space left on device', 'not enough space on the disk'),
    'SPARK_CSV_PARSE': ('malformed_records', 'malformed record'),
    'JAVA_LINKAGE': ('unsatisfiedlinkerror', 'noclassdeffounderror', 'nosuchmethoderror'),
}


def java_diagnostic(exc):
    chain=[]; signatures=set()
    def safe_name(value):
        return value if isinstance(value,str) and len(value)<=240 and _JAVA_NAME.fullmatch(value) else None
    try:
        obj=getattr(exc,'java_exception',None)
        for _ in range(8):
            if obj is None: break
            cls=safe_name(obj.getClass().getName())
            message=obj.getMessage() or ''
            frames=[]
            for frame in list(obj.getStackTrace())[:12]:
                c=safe_name(frame.getClassName()); m=safe_name(frame.getMethodName())
                if c and m: frames.append(c+'.'+m)
            search=' '.join([cls or '',str(message)[:8192],*frames]).lower()
            for label, patterns in _JAVA_PATTERNS.items():
                if any(pattern in search for pattern in patterns): signatures.add(label)
            chain.append({'class':cls,'frames':frames})
            obj=obj.getCause()
    except Exception:
        pass  # The gateway may be unavailable; retain whatever was collected.
    return {'java_causes':chain,'diagnostic_signatures':sorted(signatures)}


def spark_session():
    from pyspark.sql import SparkSession
    return SparkSession.builder.master('local[2]').appName('N07-Bulk-Silver-Preview').config('spark.sql.session.timeZone','UTC').getOrCreate()


def spark_check(report):
    """Small local parquet round-trip. No HF reads, no production paths."""
    with tempfile.TemporaryDirectory(prefix='n07-spark-probe-') as tmp:
        report['active_stage']='SPARK_SESSION_START'
        spark=spark_session()
        try:
            report['spark_version']=spark.version
            p.require(spark.conf.get('spark.sql.session.timeZone')=='UTC','Spark UTC required')
            report['active_stage']='SPARK_PARQUET_WRITE'
            dest=Path(tmp)/'probe.parquet'
            spark.range(3).write.mode('errorifexists').parquet(str(dest))
            report['active_stage']='SPARK_PARQUET_READ'
            values=sorted(r.id for r in spark.read.parquet(str(dest)).collect())
            p.require(values==[0,1,2],'Spark parquet round-trip mismatch')
        finally:
            spark.stop()
    report.update(status='SPARK_PARQUET_PROBE_PASS',active_stage='COMPLETE')


def validate_context_counts(stats, expected):
    """Check preservation of the complete hotspot slice and metric consistency."""
    fire, context, matched, missing, rain = (stats[k] for k in (
        'fire_hotspots_rows', 'context_rows', 'weather_matched_rows',
        'weather_missing_rows', 'precipitation_matched_rows'))
    p.require(type(expected) is int and expected > 0, 'empty Silver hotspot scope')
    p.require(all(type(n) is int and n >= 0 for n in (fire, context, matched, missing, rain)), 'invalid context counts')
    p.require(fire == context == expected, 'Curated hotspot count mismatch')
    p.require(matched + missing == context and rain <= matched, 'Curated weather count mismatch')
    return {k: stats[k] for k in ('fire_hotspots_rows', 'context_rows',
        'weather_matched_rows', 'weather_missing_rows', 'precipitation_matched_rows')}


def curated_preview(spark, work, report):
    from src.processing.fire_hotspots_context import build_context, validate_contract
    from pyspark.sql import functions as F
    config = {'project': {'data_root': 'preview', 'timezone': 'UTC', 'crs': 'EPSG:4326'},
              'processing': {'timezone': 'UTC'}}
    report['active_stage']='FIRMS_WEATHER_CURATED'
    stats = build_context(spark, work, config)
    metrics = validate_context_counts(stats, report['firms_silver']['silver_rows'])
    report['active_stage']='CURATED_READBACK'
    result = spark.read.parquet(str(work/'preview/curated/fire_hotspots_context'))
    validate_contract(result, work)
    fire = spark.read.parquet(str(work/'preview/silver/fire_hotspots'))
    p.require(result.count()==metrics['context_rows'], 'Curated readback count mismatch')
    p.require(result.select('hotspot_id').distinct().count()==metrics['context_rows'], 'Curated readback duplicate IDs')
    p.require(fire.select('hotspot_id').join(result.select('hotspot_id'), 'hotspot_id', 'left_anti').count()==0, 'Curated readback lost hotspots')
    p.require(result.filter(F.col('weather_grid_id').isNotNull()).count()==metrics['weather_matched_rows'], 'Curated readback weather mismatch')
    p.require(result.filter(F.col('precipitation_mm_1h').isNotNull()).count()==metrics['precipitation_matched_rows'], 'Curated readback rainfall mismatch')
    report.update(fire_context_curated=metrics, curated_readback='PASS',
                  status='FIRMS_WEATHER_CURATED_PREVIEW_PASS')


def run(metadata, report, *, raw_dir=None, silver=False, curated=False, events=False):
    report['active_stage']='METADATA_PLAN'
    docs=p.load_metadata(metadata); plan=p.run(metadata)
    objects=plan['objects']; profile=AQProfile()
    def inspect(base,work):
        report['active_stage']='AQ_PROFILE'
        aq=p.read_aq_pack(base/'aq.tar',docs['openaq_yearly_manifest.json'],observe=profile.observe)
        p.require(aq['status']=='VERIFIED_BYTES_AND_ROWS','AQ integrity not PASS')
        p.require(profile.counts['scope_rows']==aq['target_rows_utc']+aq['lookback_rows_utc'],'AQ profile coverage mismatch')
        report.update(aq_integrity=aq,aq_profile=profile.report(),status='AQ_PROFILE_PASS')
        if not silver: return
        report['active_stage']='SILVER_IMPORTS'
        from src.processing import firms,era5
        fpath=work/'nasa_firms'/'VIIRS_NOAA20_SP'/'day.csv'; fpath.parent.mkdir(parents=True)
        report['active_stage']='FIRMS_DAILY_SLICE'
        fields,n=slice_firms(base/'firms.csv',fpath,docs['firms_sample_audit.json'])
        report['active_stage']='ERA5_DAILY_SLICE'
        epath=work/'day.grib'; count=slice_era(base/'era.grib',epath,docs['era5_monthly_state.json'])
        contract=work/'contracts'/'schemas'/'table_contracts.json'; contract.parent.mkdir(parents=True)
        shutil.copyfile(Path(__file__).resolve().parents[2]/'contracts'/'schemas'/'table_contracts.json',contract)
        start=datetime.combine(p.DAY,time(),tzinfo=timezone.utc)
        report['active_stage']='SPARK_SESSION_START'
        spark=spark_session()
        try:
            p.require(spark.conf.get('spark.sql.session.timeZone')=='UTC','Spark UTC required')
            report['active_stage']='FIRMS_SILVER'
            f=firms._build_silver_verified(spark,work,'preview',{fields:[fpath.as_posix()]},n)
            report['firms_silver']=f
            report['active_stage']='ERA5_SILVER'
            e=era5._build_silver_verified(spark,work,'preview',[(epath,start,start+timedelta(days=1),count)])
            report['era5_silver']=e
            report['active_stage']='SILVER_COUNT_CHECK'
            p.require(f['silver_rows']+f['duplicates_removed']==n and e['silver_rows']==24*33*65,'Silver count mismatch')
            report.update(status='TWO_SOURCE_SILVER_PREVIEW_PASS',firms_silver=f,era5_silver=e,
                          raw_sha256={'openaq':aq['sha256'],'firms':docs['firms_sample_audit.json']['sha256_local'],'era5':docs['era5_monthly_state.json']['sha256']},
                          slice_sha256={'firms':p.sha(fpath.read_bytes()),'era5':p.sha(epath.read_bytes())})
            if curated: curated_preview(spark,work,report)
            if events:
                from scripts.bulk.n07_fire_event_preview import from_spark
                report['active_stage']='ISOLATED_FIRE_EVENT_DETECTION'
                report['event_preview']=from_spark(spark,work,report,p.DAY)
                report['status']='ISOLATED_FIRE_EVENT_PREVIEW_PASS'
        finally: spark.stop()
    with tempfile.TemporaryDirectory(prefix='n07-silver-preview-') as tmp:
        work=Path(tmp); base=raw_dir or work
        if raw_dir is None:
            report['active_stage']='HF_READ_ONLY_DOWNLOAD'
            from huggingface_hub import bucket_info,download_bucket_files,list_bucket_tree
            from src.events.cloud_sync import resolve_hf_read_token
            token,_=resolve_hf_read_token()
            p.require(getattr(bucket_info(p.BUCKET,token=token),'private',None) is True,'private bucket guard')
            selected=objects if silver else {'aq.tar':objects['aq.tar']}
            p.verify_remote_sizes(selected,list_bucket_tree,token)
            download_bucket_files(p.BUCKET,files=[(remote,str(base/name)) for name,(remote,_) in selected.items()],token=token,raise_on_missing_files=True)
        inspect(base,work)
    report['active_stage']='COMPLETE'


def main():
    ap=argparse.ArgumentParser(description=__doc__); ap.add_argument('--metadata',type=Path); ap.add_argument('--out',type=Path,required=True); ap.add_argument('--raw-dir',type=Path); ap.add_argument('--silver',action='store_true'); ap.add_argument('--spark-check-only',action='store_true'); ap.add_argument('--curated',action='store_true'); ap.add_argument('--events',action='store_true'); a=ap.parse_args()
    if a.spark_check_only and (a.metadata or a.raw_dir or a.silver or a.curated or a.events): ap.error('--spark-check-only must be used alone with --out')
    if not a.spark_check_only and a.metadata is None: ap.error('--metadata required for data preview')
    if a.curated and (not a.silver or not a.raw_dir): ap.error('--curated requires --silver and --raw-dir (offline preview)')
    if a.events and not a.curated: ap.error('--events requires --curated, --silver and --raw-dir')
    if a.out.exists(): ap.error('report exists')
    report={'schema':'n07_bulk_silver_preview_v1','day_utc':p.DAY.isoformat(),'status':'NOT_TESTED','processing_authorized':False,'publish_authorized':False,'limitations':['Preview outputs are temporary, not canonical packages','OpenAQ hourly semantics, flags and license not validated; no AQ Silver or baseline','No Curated, QC publication, or Event Store updates']}
    if a.curated:
        report['limitations'][-1]='FIRMS weather Curated preview only; no AQ Curated, full production QC, publication, or Event Store updates. UTC day only; next-day 00:00 weather not included.'
    if a.events:
        report['limitations'].append('Isolated FIRMS events only; AQ not evaluated, no cross-day reconciliation, no production archive or publication.')
    try:
        if a.spark_check_only: spark_check(report)
        else: run(a.metadata,report,raw_dir=a.raw_dir,silver=a.silver,curated=a.curated,**({'events':True} if a.events else {}))
    except Exception as exc:
        report['completed_stage']=report['status']
        report.update(p.error_record(exc))
        if getattr(exc,'java_exception',None) is not None: report.update(java_diagnostic(exc))
        if isinstance(exc,ModuleNotFoundError):
            report['missing_dependency']=exc.name
    with a.out.open('x',encoding='utf-8') as out: json.dump(report,out,indent=2,ensure_ascii=True)
    console = dict(report)
    if 'event_preview' in console:
        console['event_preview'] = {k:v for k,v in report['event_preview'].items()
                                    if k not in ('events','curated_evidence_rows')}
    print(json.dumps(console,indent=2,ensure_ascii=True))
    return 0 if report['status'] in ('AQ_PROFILE_PASS','TWO_SOURCE_SILVER_PREVIEW_PASS','SPARK_PARQUET_PROBE_PASS','FIRMS_WEATHER_CURATED_PREVIEW_PASS','ISOLATED_FIRE_EVENT_PREVIEW_PASS') else 1


if __name__=='__main__': raise SystemExit(main())
