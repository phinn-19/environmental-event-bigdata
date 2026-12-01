$ErrorActionPreference = 'Stop'
$runtime = "$HOME\Downloads\N07-extended-runtime-v2"
$archive = "$HOME\Downloads\N07-historical-archive"
$evidence = "$HOME\Downloads\N07-final-evidence"
$canonical = "$HOME\Downloads\N07-canonical-reports-v1"
$image = 'environmental-bigdata-processing:baseline-3b20d5c'
foreach ($p in @("$runtime\n07-runtime-manifest.json", "$archive\n07-isolated-preview.sqlite3", "$canonical\canonical-coverage.json", "$canonical\baseline-934.json")) {
    if (!(Test-Path -LiteralPath $p -PathType Leaf)) { throw "Missing input: $p" }
}
New-Item -ItemType Directory -Force -Path $evidence | Out-Null
$dockerArgs = @(
    'run','--rm','-i','--pull=never','--network','none',
    '--env','PYTHONPATH=/n07','--env','PYTHONDONTWRITEBYTECODE=1',
    '--workdir','/n07',
    '--mount',"type=bind,source=$runtime,target=/n07,readonly",
    '--mount',"type=bind,source=$archive,target=/archive,readonly",
    '--mount',"type=bind,source=$evidence,target=/evidence",
    '--mount',"type=bind,source=$canonical,target=/canonical,readonly",
    '--entrypoint','python'
)
$running = @(docker ps --filter "ancestor=$image" --format '{{.ID}}')
if ($LASTEXITCODE -ne 0 -or $running.Count -gt 0) { throw 'Docker unavailable or processing container still active' }
Write-Host '=== FINAL EXTENDED ARCHIVE AUDIT (READ ONLY, NO SPARK) ===' 
@'
import hashlib, json, math, sqlite3
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from itertools import product
from pathlib import Path
from scripts.bulk.n07_fire_event_preview import digest
from src.common.validation import timestamp, validate_config, validate_events
from src.events.fire_detection import filter_fire_candidates, are_fire_neighbors, EARTH_RADIUS_KM

START, END = date(2023,6,1), date(2025,12,31)
GAPS = {"2023-07-19","2023-07-20","2023-07-21","2023-07-22","2023-09-30","2024-02-04","2024-09-22"}
CANON = {f"2024-11-{d}" for d in range(13,17)}
SEM = 'INDEPENDENT_UTC_DAY_NO_CROSS_DAY_RECONCILIATION'
OFFSETS = tuple(product((-1,0,1), repeat=3))

def check(p, day, checksum, cfg):
    if digest(p)!=checksum or p['day_utc']!=day or p['schema']!='n07_isolated_fire_events_v1' or p['semantics']!=SEM or p['aq_status']!='NOT_EVALUATED':
        raise ValueError('Invalid archive payload')
    if p['provenance']['fire_rules']!=cfg['algorithms']['fire'] or p['provenance']['region_id']!='VN_BBOX':
        raise ValueError('Incompatible science or region')
    rows, events = p['curated_evidence_rows'], p['events']
    if digest(rows)!=p['curated_rows_sha256_canonical_json'] or digest(events)!=p['events_sha256_canonical_json']:
        raise ValueError('Internal digest mismatch')
    if any(timestamp(r['timestamp_utc']).date().isoformat()!=day for r in rows): raise ValueError('Row outside UTC day')
    candidates, counts=filter_fire_candidates(rows,cfg)
    if len(candidates)>10000 or any(p['counts'][k]!=v for k,v in counts.items()): raise ValueError('Candidate accounting mismatch')
    validate_events(events)
    owner={}; ids={r['hotspot_id'] for r in candidates}; event_ids=set()
    for e in events:
        if e['event_type']!='FIRE_HOTSPOT_CLUSTER' or e['region_id']!='VN_BBOX' or e['event_id'] in event_ids: raise ValueError('Invalid event identity')
        event_ids.add(e['event_id']); evidence=e['evidence_ids']
        if len(evidence)!=e['metrics']['hotspot_count'] or len(evidence)!=len(set(evidence)) or not set(evidence)<=ids or set(evidence)&owner.keys(): raise ValueError('Duplicate or invalid evidence')
        owner.update((i,e['event_id']) for i in evidence)
    if (p['counts']['clustered_hotspots'],p['counts']['noise_hotspots'],p['counts']['event_count'])!=(len(owner),len(ids)-len(owner),len(events)): raise ValueError('Event accounting mismatch')
    return candidates,owner,{r['hotspot_id'] for r in rows},event_ids

def boundary(left,right,cfg):
    a,oa=left[:2]; b,ob=right[:2]
    radius=cfg['algorithms']['fire']['spatial_radius_km']
    if not 0<radius<math.pi*EARTH_RADIUS_KM: raise ValueError('Unsupported radius')
    width=max(4*math.sin(radius/(2*EARTH_RADIUS_KM)),1e-12)
    def cell(r):
        lat,lon=map(math.radians,(r['latitude'],r['longitude']))
        return tuple(math.floor(v/width) for v in (math.cos(lat)*math.cos(lon),math.cos(lat)*math.sin(lon),math.sin(lat)))
    grid=defaultdict(list)
    for r in a: grid[cell(r)].append(r)
    counts=Counter(); links=set(); left_ids=set(); right_ids=set()
    for r in b:
        x,y,z=cell(r)
        for dx,dy,dz in OFFSETS:
            for l in grid.get((x+dx,y+dy,z+dz),()):
                if not are_fire_neighbors(l,r,cfg): continue
                i,j=l['hotspot_id'],r['hotspot_id']; left_ids.add(i); right_ids.add(j)
                u,v=oa.get(i),ob.get(j)
                kind='event_event' if u and v else 'event_noise' if u or v else 'noise_noise'
                counts[kind]+=1
                if u and v: links.add((u,v))
    return {'cross_day_neighbor_pairs':sum(counts.values()),'event_event_pairs':counts['event_event'],'event_noise_pairs':counts['event_noise'],'noise_noise_pairs':counts['noise_noise'],'linked_event_pairs':len(links),'left_linked_events':len({a for a,b in links}),'right_linked_events':len({b for a,b in links}),'left_linked_hotspots':len(left_ids),'right_linked_hotspots':len(right_ids)}

def audit(db,cfg,start=START,end=END,expected_events=None, gaps=None):
    gaps = set() if gaps is None else set(gaps)
    con=sqlite3.connect(db.resolve().as_uri()+'?mode=ro',uri=True)
    try:
        con.execute('PRAGMA query_only=ON'); con.execute('BEGIN')
        if con.execute('PRAGMA quick_check').fetchall()!=[('ok',)]: raise ValueError('SQLite quick_check failed')
        if con.execute('SELECT COUNT(*) FROM preview_revisions WHERE day NOT BETWEEN ? AND ?', (start.isoformat(),end.isoformat())).fetchone()[0]: raise ValueError('Rows outside audited scope')
        prev=None; prev_day=None; all_rows=set(); all_events=set(); total=0; revisions=0; latest=[]; boundaries=[]; rev_hist=Counter(); prev_rev=0; revision_day=None
        for day,rev,sha,report,payload,maxrev in con.execute('''SELECT day,revision,preview_sha,report_sha,payload,(SELECT MAX(revision) FROM preview_revisions q WHERE q.day=p.day) FROM preview_revisions p WHERE day BETWEEN ? AND ? ORDER BY day,revision''',(start.isoformat(),end.isoformat())):
            if day!=revision_day: revision_day=day; prev_rev=0
            if rev!=prev_rev+1 or len(report)!=64 or any(c not in '0123456789abcdef' for c in report): raise ValueError('Revision sequence or report digest metadata invalid')
            prev_rev=rev; revisions+=1
            p=json.loads(payload); current=check(p,day,sha,cfg)
            if rev!=maxrev: continue
            if all_rows & current[2] or all_events & current[3]: raise ValueError('Duplicate ID across latest UTC days')
            all_rows.update(current[2]); all_events.update(current[3]); total+=len(current[3]); rev_hist[rev]+=1
            d=date.fromisoformat(day)
            if prev_day is not None:
                if d-prev_day==timedelta(days=1): boundaries.append({'left_day':prev_day.isoformat(),'right_day':day,**boundary(prev,current,cfg)})
            latest.append({'day_utc':day,'revision':rev,'preview_sha256':sha,'source_report_sha256':report,'events':len(current[3]),'curated_rows':len(current[2]),'accepted_candidates':len(current[0])}); prev=current; prev_day=d
        expected={(start+timedelta(days=i)).isoformat() for i in range((end-start).days+1)}
        if expected-{r['day_utc'] for r in latest}!=gaps or (expected_events is not None and total!=expected_events): raise ValueError('Final accepted coverage/count mismatch')
        return dict(status='FINAL_EXTENDED_ARCHIVE_AUDIT_PASS',missing_days=sorted(gaps),scope_start=start.isoformat(),scope_end=end.isoformat(),processed_days=len(latest),daily_event_records=total,revision_rows_checked=revisions,latest_revision_histogram=dict(rev_hist),unique_latest_hotspot_ids=len(all_rows),duplicate_latest_hotspot_ids=0,duplicate_latest_event_ids=0,adjacent_boundaries_checked=len(boundaries),boundaries_with_links=sum(x['cross_day_neighbor_pairs']>0 for x in boundaries),totals={k:sum(x[k] for x in boundaries) for k in ('cross_day_neighbor_pairs','event_event_pairs','event_noise_pairs','noise_noise_pairs','linked_event_pairs')},daily=latest,boundaries=boundaries,science_rules=cfg['algorithms']['fire'],semantics=SEM,limitations=['Links are exact pairwise space-time neighbors across adjacent UTC days, not reconciled events or confirmed fires.','Only stored payloads and report digest metadata checked; raw source reports not independently rehashed.','Latest revisions used for cross-day comparison; no links inferred across missing days.'],aq_status='NOT_EVALUATED',processing_authorized=False,publish_authorized=False)
    finally: con.close()

def main():
    root=Path('/n07'); manifest=json.loads((root/'n07-runtime-manifest.json').read_bytes())
    for name,sha in manifest.items():
        if hashlib.sha256((root/name).read_bytes()).hexdigest()!=sha: raise ValueError('Frozen runtime hash mismatch')
    cfg=validate_config(root/'configs/project.yaml')
    croot=Path('/canonical')
    accepted=json.loads((croot/'canonical-coverage.json').read_bytes())
    baseline=json.loads((croot/'baseline-934.json').read_bytes())
    if accepted.get('status')!='CANONICAL_FOUR_DAYS_PASS' or accepted.get('processed_days')!=938 or accepted.get('expected_days')!=945 or accepted.get('baseline_934_unchanged') is not True or set(accepted['missing_days'])!=GAPS: raise ValueError('Canonical acceptance mismatch')
    result=audit(Path('/archive/n07-isolated-preview.sqlite3'),cfg,expected_events=accepted['daily_event_records'],gaps=GAPS)
    keys=('day_utc','revision','preview_sha256','source_report_sha256')
    catalog=[{**{k:r[k] for k in keys},'event_count':r['events']} for r in result['daily']]
    old=[r for r in catalog if r['day_utc'] not in CANON]
    new=[r for r in catalog if r['day_utc'] in CANON]
    if old!=baseline or len(old)!=934 or sum(r['event_count'] for r in old)!=108977: raise ValueError('934 day baseline mismatch')
    if digest([r for r in old if r['day_utc']>='2024-11-17'])!='60e6d377a1d25faf378a4380d7a53754d87b37a1bb082654c3f965500447628b': raise ValueError('Original 410 day baseline mismatch')
    if new!=accepted['canonical_days'] or {r['day_utc'] for r in new}!=CANON: raise ValueError('Canonical identity mismatch')
    for r in new:
        raw=(croot/(r['day_utc']+'.json')).read_bytes()
        if hashlib.sha256(raw).hexdigest()!=r['source_report_sha256'] or digest(json.loads(raw)['event_preview'])!=r['preview_sha256']: raise ValueError('Canonical source report mismatch')
    monthly={}; yearly={}
    for r in catalog:
        for table,key in ((monthly,r['day_utc'][:7]),(yearly,r['day_utc'][:4])):
            v=table.setdefault(key,{'processed_days':0,'event_count':0});v['processed_days']+=1;v['event_count']+=r['event_count']
    if monthly!=accepted['monthly']: raise ValueError('Monthly totals mismatch')
    result.update(expected_days=945,coverage_percent=100*len(catalog)/945,baseline_934_unchanged=True,baseline_410_unchanged=True,canonical_days=new,monthly=monthly,yearly=yearly,canonical_coverage_sha256=hashlib.sha256((croot/'canonical-coverage.json').read_bytes()).hexdigest(),canonical_report_hashes_verified=4)
    result['checked_at_utc']=datetime.now(timezone.utc).isoformat()
    result['runtime_manifest_sha256']=hashlib.sha256((root/'n07-runtime-manifest.json').read_bytes()).hexdigest()
    out=Path('/evidence')/('N07-final-extended-audit-'+datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S-%f')+'.json')
    with out.open('x',encoding='utf8') as f: json.dump(result,f,indent=2)
    print(json.dumps({k:v for k,v in result.items() if k not in ('daily','boundaries')},indent=2)); print('Evidence:',out.name)

if __name__=='__main__': main()
'@ | docker @dockerArgs $image -
if ($LASTEXITCODE -ne 0) { throw 'Boundary audit blocked; archive and runtime unchanged.' }
