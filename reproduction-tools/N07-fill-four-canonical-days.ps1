$ErrorActionPreference='Stop'
$repo="$HOME\environmental-event-bigdata-v1.0.1"
$python="$HOME\environmental-event-bigdata-integration\.venv\Scripts\python.exe"
$runtime="$HOME\Downloads\N07-extended-runtime-v2"
$inventory="$HOME\Downloads\N07-reviewed-bucket-inventory.csv"
$metadata="$HOME\Downloads\N07-bulk-metadata-extra-20261130-185113.zip"
$cache="$HOME\Downloads\N07-inventory-cache"
$archive="$HOME\Downloads\N07-historical-archive"
$db=Join-Path $archive 'n07-isolated-preview.sqlite3'
$reports="$HOME\Downloads\N07-canonical-reports-v1"
$extendedReports="$HOME\Downloads\N07-extended-reports-v2"
$image='environmental-bigdata-processing:baseline-3b20d5c'
foreach($path in @($python,$inventory,$metadata,$db,(Join-Path $runtime 'n07-runtime-manifest.json'))) {if (!(Test-Path -LiteralPath $path -PathType Leaf)) {throw "Required file missing: $path"}}
if (!(Test-Path -LiteralPath $extendedReports -PathType Container)) {throw 'Extended evidence directory missing'}
New-Item -ItemType Directory -Force -Path $reports | Out-Null
$lock=[System.IO.File]::Open((Join-Path $extendedReports 'extended-run.lock'),[System.IO.FileMode]::OpenOrCreate,[System.IO.FileAccess]::ReadWrite,[System.IO.FileShare]::None)
try {
    $env:PYTHONDONTWRITEBYTECODE='1'
    $env:PYTHONPATH=$runtime
    $env:N07_AUTH_REPO=$repo
    Set-Location $runtime
    $file=Get-Item -LiteralPath $db
    if ((Get-PSDrive -Name $file.PSDrive.Name).Free -lt (5GB+2*$file.Length)) {throw 'Insufficient disk space'}
    $running=@(docker ps --filter "ancestor=$image" --format '{{.ID}}')
    if ($LASTEXITCODE -ne 0 -or $running.Count -gt 0) {throw 'Docker unavailable or another processing container active'}
    @'
import json,hashlib,sys
from pathlib import Path
root=Path(sys.argv[1]); manifest=root/'n07-runtime-manifest.json'
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
actual={p.relative_to(root).as_posix():sha(p) for p in root.rglob('*') if p.is_file() and p.name!=manifest.name and '__pycache__' not in p.parts and '.pytest_cache' not in p.parts}
assert json.loads(manifest.read_bytes())==actual,'Runtime manifest mismatch'
assert actual['scripts/bulk/n07_backfill_inventory.py']=='7cb28aeb69b38e68b9ae00e0349564d748e4146413bb42703d2a2f7e57449bfa'
assert actual['scripts/bulk/n07_bulk_pilot.py']=='7d1deea2db849f4c6ff02116be5c71e393ad0ab955392e8cacc94a7aa0f78e1a'
assert actual['src/events/fire_detection.py']=='6a7108355319ac9b847d8286007503853e2387395357abd545a63ed28f6cd837'
assert actual['configs/project.yaml']=='b5a9c101d0e18c4142e75cd5a13447fa1aa36edf617dfab18b42418f785c26ed'
print('FROZEN_RUNTIME_VERIFIED')
'@ | & $python - $runtime
    if ($LASTEXITCODE -ne 0) {throw 'Runtime verification failed'}
    $code=@'
"""Read-only HF staging, isolated canonical daily preview. No production writes."""
import csv, hashlib, io, json, os, sqlite3, sys, tempfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from scripts.bulk import n07_backfill_inventory as m, n07_bulk_pilot as p, n07_preview_archive as a, n07_bulk_silver_preview as s
from scripts.bulk.n07_fire_event_preview import digest
from scripts.bulk.era5_canonical_preflight import parse_utc

IDS = {13:'c836968968ed2b93d9a5',14:'a6b5a1912320b7dd34e3',15:'d0fc986f75ede74dfacc',16:'5ce3ede2fcbfdc8827ad'}
DAYS = [f'2024-11-{d}' for d in IDS]
GAPS = ['2023-07-19','2023-07-20','2023-07-21','2023-07-22','2023-09-30','2024-02-04','2024-09-22']
INV_SHA='a5d71c548ef238a6f1a39a37d71bd6408b164b3458f8b29d880ef9e5b5c6f9b8'
START,END='2023-06-01','2025-12-31'

def plan(inv):
    raw=inv.read_bytes(); p.require(p.sha(raw)==INV_SHA,'reviewed inventory differs')
    rows=list(csv.DictReader(io.StringIO(raw.decode('utf-8-sig')))); sizes={r['path']:int(r['bytes']) for r in rows}
    p.require(len(sizes)==len(rows),'duplicate inventory')
    decisions=[]; needed={}
    for d,key in IDS.items():
        rel=f'reanalysis-era5-single-levels/VN_BBOX/year=2024/month=11/day={d}/live-{key}'
        paths={'aq':p.AQ_PREFIX+'year=2024/openaq_archive_2024.tar','firms':p.FIRMS_PREFIX+'2024-11-13_5d.csv','audit':p.FIRMS_PREFIX+'2024-11-13_5d.audit.json','era':'lake/v1/data/raw/era5/'+rel+'.grib','state':'lake/v1/data/raw/era5/manifests/'+rel+'.manifest.json'}
        p.require(all(0<sizes.get(k,0)<=p.MAX_BYTES for k in paths.values()),'canonical object missing or oversized')
        needed.update({k:sizes[k] for k in paths.values()}); decisions.append(dict(day_utc=f'2024-11-{d}',status='METADATA_CANDIDATE',objects=paths))
    p.require(sum(needed.values())<=m.CAP,'transfer cap')
    return dict(inventory_sha256=INV_SHA,start=DAYS[0],end=DAYS[-1],decisions=decisions,objects=needed,bytes=sum(needed.values()),processing_authorized=False,publish_authorized=False)

def manifest_check(doc, day, remote, raw):
    # Full manifest-v1 schema validation occurs on Windows before starting Docker.
    p.require(all(doc.get(k)==v for k,v in dict(schema_version='manifest-v1',source='era5',source_product='reanalysis-era5-single-levels',region_id='VN_BBOX',format='grib',status='success',acquisition_mode='live',row_count=120).items()),'canonical manifest contract mismatch')
    p.require(doc.get('error_type') is None and isinstance(doc.get('request_id'),str) and bool(doc['request_id']),'canonical request/status mismatch')
    start=datetime.combine(day,datetime.min.time(),tzinfo=timezone.utc)
    p.require(parse_utc(doc['start_utc'])==start and parse_utc(doc['end_utc'])==start+timedelta(days=1),'canonical window mismatch')
    p.require('lake/v1/'+doc['file']==remote,'canonical raw path mismatch')
    p.verify_file(raw,doc['bytes'],doc['sha256'])
    p.require(p.quick_grib_structure(raw)==120,'canonical GRIB framing mismatch')

def field_check(raw,day):
    from eccodes import codes_get,codes_grib_new_from_file,codes_release
    expected={(int(day.strftime('%Y%m%d')),h*100,param) for h in range(24) for param in p.PARAM_IDS}; seen=set()
    with raw.open('rb') as f:
        while (msg:=codes_grib_new_from_file(f)) is not None:
            try:
                get=lambda k:codes_get(msg,k)
                key=tuple(int(get(k)) for k in ('validityDate','validityTime','paramId'))
                p.require(key in expected and key not in seen,'unexpected/duplicate canonical field')
                p.require(get('gridType')=='regular_ll' and (int(get('Ni')),int(get('Nj')))==(33,65),'canonical grid mismatch')
                for k in ('iDirectionIncrementInDegrees','jDirectionIncrementInDegrees'):p.require(abs(float(get(k))-.25)<1e-6,'canonical grid increment mismatch')
                for axis,bounds in [('latitude',(8,24)),('longitude',(102,110))]:
                    vals=sorted(float(get(axis+'Of'+end+'GridPointInDegrees')) for end in ('First','Last'))
                    p.require(all(abs(x-y)<.001 for x,y in zip(vals,bounds)),'canonical bbox mismatch')
                seen.add(key)
            finally:codes_release(msg)
    p.require(seen==expected,'canonical field coverage mismatch')

def files_for(row,doc,cache):
    files={k:m.cached(cache,v) for k,v in row['objects'].items()}
    for k,f in files.items():p.require(f.is_file() and f.stat().st_size==doc['objects'][row['objects'][k]],'staged object size mismatch')
    return files

def atomic_new(path,value):
    if path.exists():
        p.require(json.loads(path.read_bytes())==value,'existing evidence differs: '+path.name);return
    with tempfile.NamedTemporaryFile(dir=path.parent,mode='w',encoding='utf-8',delete=False) as f:
        json.dump(value,f,indent=2,allow_nan=False);tmp=Path(f.name)
    try:
        p.require(not path.exists(),'concurrent evidence writer');tmp.rename(path)
    finally:tmp.unlink(missing_ok=True)

def baseline(db):
    result=a.catalog(db,START,END); original=[r for r in result['days'] if r['day_utc'] not in DAYS]
    p.require(len(original)==934 and sum(r['event_count'] for r in original)==108977,'934-day baseline differs')
    all_dates={(date.fromisoformat(START)+timedelta(days=i)).isoformat() for i in range(945)}
    p.require(all_dates-{r['day_utc'] for r in original}==set(DAYS+GAPS),'baseline gaps differ')
    old=[r for r in original if r['day_utc']>='2024-11-17']
    p.require(digest(old)=='60e6d377a1d25faf378a4380d7a53754d87b37a1bb082654c3f965500447628b','original 410-day digest differs')
    return original

def stage(inv,cache,metadata,db,reports):
    from jsonschema import Draft202012Validator,FormatChecker
    doc=plan(inv)
    original=baseline(db)
    atomic_new(reports/'baseline-934.json',original)
    backup=db.parent/'n07-before-canonical.sqlite3'
    if not backup.exists():
        tmp=backup.with_suffix('.partial');p.require(not tmp.exists(),'partial backup exists')
        src=sqlite3.connect(db.resolve().as_uri()+'?mode=ro',uri=True,timeout=30)
        try:
            dst=sqlite3.connect(tmp)
            try:src.backup(dst);p.require(dst.execute('PRAGMA integrity_check').fetchall()==[('ok',)],'backup integrity failed')
            finally:dst.close()
        finally:src.close()
        tmp.rename(backup)
    with sqlite3.connect(backup.resolve().as_uri()+'?mode=ro',uri=True) as con:
        p.require(con.execute('PRAGMA quick_check').fetchall()==[('ok',)],'backup check failed')
    # Backup is outside archive naming guard; validate exact original row identities separately.
    with sqlite3.connect(backup.resolve().as_uri()+'?mode=ro',uri=True) as con:
        rows=con.execute('SELECT day,revision,preview_sha,report_sha FROM preview_revisions p WHERE revision=(SELECT MAX(revision) FROM preview_revisions WHERE day=p.day) ORDER BY day').fetchall()
    p.require([list(r) for r in rows if r[0] not in DAYS]==[[r['day_utc'],r['revision'],r['preview_sha256'],r['source_report_sha256']] for r in original],'backup baseline differs')
    m.stage(doc,cache,metadata)
    validator=Draft202012Validator(json.loads((a.ROOT/'contracts/schemas/manifest.schema.json').read_bytes()),format_checker=FormatChecker())
    for row in doc['decisions']:
        files=files_for(row,doc,cache); manifest=json.loads(files['state'].read_bytes()); validator.validate(manifest)
        manifest_check(manifest,date.fromisoformat(row['day_utc']),row['objects']['era'],files['era'])
        print('CANONICAL_MANIFEST_AND_BYTES_PASS',row['day_utc'],flush=True)
    atomic_new(reports/'canonical-plan.json',doc)

def run(inv,cache,metadata,db,reports):
    doc=plan(inv); p.require(json.loads((reports/'canonical-plan.json').read_bytes())==doc,'staged plan differs')
    before=json.loads((reports/'baseline-934.json').read_bytes());p.require(baseline(db)==before,'baseline changed')
    done={r['day_utc']:r for r in a.catalog(db,DAYS[0],DAYS[-1])['days']}; aq_doc=p.load_metadata(metadata)['openaq_yearly_manifest.json']; inputs=[]
    aq=None
    for row in doc['decisions']:
        day=date.fromisoformat(row['day_utc']);files=files_for(row,doc,cache);state=json.loads(files['state'].read_bytes())
        manifest_check(state,day,row['objects']['era'],files['era']);field_check(files['era'],day)
        audit,check=m.verify_firms(files['firms'],files['audit'],row['objects']['firms'],day)
        p.require(check['daily_counts'].get(day.isoformat(),0)>0,'missing FIRMS rows')
        if aq is None:aq=p.read_aq_pack(files['aq'],aq_doc,day);p.require(aq['status']=='VERIFIED_BYTES_AND_ROWS','AQ integrity blocked')
        inputs.append((day,files,state,audit,check));print('CANONICAL_GRID_AND_FIRMS_PASS',day,flush=True)
    spark=None
    try:
        for day,files,state,audit,check in inputs:
            ds=day.isoformat()
            path=reports/f'{ds}.json';
            if ds in done:p.require(path.is_file(),'committed canonical report missing')
            expected={'openaq':aq['sha256'],'firms':audit['sha256_local'],'era5':state['sha256']}
            if not path.exists():
                if spark is None:spark=s.spark_session();p.require(spark.conf.get('spark.sql.session.timeZone')=='UTC','Spark UTC required')
                with tempfile.TemporaryDirectory(prefix='n07-canonical-') as tmp:report=m.process_day(spark,day,Path(tmp),files,aq,audit,check,state,doc)
                prov=report['event_preview']['provenance'];prov['era5_source_mode']='CANONICAL_DAILY_MANIFEST_V1';prov['canonical_runner_sha256']=p.sha(Path(__file__).read_bytes())
                atomic_new(path,report)
            saved=json.loads(path.read_bytes());prov=saved['event_preview']['provenance']
            p.require(saved['day_utc']==ds and saved['raw_sha256']==expected and prov['era5_source_mode']=='CANONICAL_DAILY_MANIFEST_V1' and prov['canonical_runner_sha256']==p.sha(Path(__file__).read_bytes()) and prov['source_metadata_sha256']['state']==p.sha(files['state'].read_bytes()),'existing report differs')
            if ds in done:
                p.require(done[ds]['preview_sha256']==digest(a.verify_report(saved)) and done[ds]['source_report_sha256']==p.sha(path.read_bytes()),'committed canonical evidence differs')
                print('SKIPPED_COMMITTED_VERIFIED',ds,flush=True)
            else:print(json.dumps(a.ingest(db,path)),flush=True)
    finally:
        if spark is not None:spark.stop()
    p.require(baseline(db)==before,'baseline changed after append');result=a.catalog(db,START,END)
    p.require(result['processed_days']==938,'canonical completion count mismatch')
    monthly={}
    for r in result['days']:
        entry=monthly.setdefault(r['day_utc'][:7],dict(processed_days=0,event_count=0));entry['processed_days']+=1;entry['event_count']+=r['event_count']
    out=dict(status='CANONICAL_FOUR_DAYS_PASS',scope_start=START,scope_end=END,processed_days=938,expected_days=945,daily_event_records=result['daily_event_records'],missing_days=GAPS,baseline_934_unchanged=True,canonical_days=[r for r in result['days'] if r['day_utc'] in DAYS],monthly=monthly,aq_status='NOT_EVALUATED',semantics=a.SEMANTICS,processing_authorized=False,publish_authorized=False)
    atomic_new(reports/'canonical-coverage.json',out);print(json.dumps(out,indent=2))

if __name__=='__main__':
    try:
        mode=sys.argv[1];assert mode in ('stage','run');globals()[mode](*map(Path,sys.argv[2:]))
    except Exception as exc:
        print(json.dumps(p.error_record(exc)),flush=True);raise SystemExit(1)
'@
    $script=Join-Path $reports 'n07_canonical_fill.py'
    if (Test-Path -LiteralPath $script) {
        if ([System.IO.File]::ReadAllText($script) -cne $code) {throw 'Existing canonical runner differs; no overwrite'}
    } else {[System.IO.File]::WriteAllText($script,$code,(New-Object System.Text.UTF8Encoding($false)))}
    Write-Host '=== CANONICAL STAGING + BASELINE BACKUP ===' -ForegroundColor Cyan
    & $python $script stage $inventory $cache $metadata $db $reports
    if ($LASTEXITCODE -ne 0) {throw 'Canonical validation blocked; archive not modified by staging'}
    Write-Host '=== FOUR CANONICAL DAYS (ISOLATED SPARK) ===' -ForegroundColor Cyan
    $argsDocker=@('run','--rm','--pull=never','--network','none','--hostname','n07-preview','--add-host','n07-preview:127.0.0.1','--env','SPARK_LOCAL_IP=127.0.0.1','--env','PYTHONPATH=/n07','--env','PYTHONDONTWRITEBYTECODE=1','--workdir','/n07','--mount',"type=bind,source=$runtime,target=/n07,readonly",'--mount',"type=bind,source=$metadata,target=/metadata.zip,readonly",'--mount',"type=bind,source=$inventory,target=/inventory.csv,readonly",'--mount',"type=bind,source=$cache,target=/cache,readonly",'--mount',"type=bind,source=$archive,target=/archive",'--mount',"type=bind,source=$reports,target=/reports",'--entrypoint','python')
    docker @argsDocker $image /reports/n07_canonical_fill.py run /inventory.csv /cache /metadata.zip /archive/n07-isolated-preview.sqlite3 /reports
    if ($LASTEXITCODE -ne 0) {throw 'Canonical batch blocked; inspect error and preserve commits'}
    Write-Host "Evidence: $reports\canonical-coverage.json" -ForegroundColor Green
} finally {$lock.Dispose()}
