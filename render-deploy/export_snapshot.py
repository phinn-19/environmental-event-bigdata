"""Run locally. Extract only the verified final DB and audit, plus approved source views."""
import argparse, hashlib, json, sys, shutil, tempfile, zipfile
from pathlib import Path
from datetime import datetime, timezone

TEAM_SHA='7c2cccb4ca7e9b3daaeecec91d9e3c92664e475a17c6fe0d3b3502d72e99a7ad'
DB_SHA='22d038de1230276de8b2c25c625bcc8a6f5dbd5f07bbead1da9e03b9287d7996'
AUDIT_SHA='a8c3e9e0bd9daabc77c1f8d4327f7213dc688ae9874e2eb5423c80ae2d60aa41'
DB='n07-isolated-preview.sqlite3'
AUDIT='N07-final-extended-audit-20261201-100633-312448.json'
def sha(p):
    with p.open('rb') as f: return hashlib.file_digest(f,'sha256').hexdigest()
def dump(p,o): p.write_text(json.dumps(o,ensure_ascii=False,allow_nan=False,separators=(',',':')),encoding='utf-8')
def safe_snapshot(s):
    out={k:s[k] for k in ('key','label','region','mode','state','sha','events')}
    out['coverage']=[{k:r.get(k) for k in ('day_utc','event_count','status','sha256')} for r in s.get('coverage',[])]
    sync={k:s['sync'].get(k) for k in ('state_code','state_label','heartbeat_utc','last_poll_utc','last_successful_sync_utc','last_verified_sequence','active_window_days','last_observed_remote_day_utc')}
    sync.update(state_code='HOSTED_SNAPSHOT',state_label='Snapshot da xuat - khong phai watcher live',is_live_process=False,last_error_redacted=None,packages_in_active_window=[{k:r.get(k) for k in ('day_utc','run_id','package_digest')} for r in s['sync'].get('packages_in_active_window',[])])
    f=s['freshness']; out.update(sync=sync,freshness={k:f.get(k) for k in ('kpi_headline','era5_coverage_note','utc_lag_note')})
    out['freshness']['sources']={k:{a:v.get(a) for a in ('latest_nonempty_observation_utc','latest_manifest_utc','latest_ingestion_utc')} for k,v in f['sources'].items()}
    return out

def main():
    p=argparse.ArgumentParser();p.add_argument('--repo',type=Path,required=True);p.add_argument('--team',type=Path,required=True);p.add_argument('--out',type=Path,required=True);p.add_argument('--aq-approved',action='store_true');a=p.parse_args()
    if sha(a.team)!=TEAM_SHA:raise SystemExit('Wrong team ZIP checksum')
    if a.out.exists():raise SystemExit('Output already exists; use another name')
    sys.path.insert(0,str(a.repo/'dashboard-pro'));sys.path.insert(0,str(a.repo))
    from server import init
    from operations import attach
    with tempfile.TemporaryDirectory() as tmp:
        d=Path(tmp)
        with zipfile.ZipFile(a.team) as z:
            for source,dest,h in [('historical-data/'+DB,DB,DB_SHA),('evidence/'+AUDIT,'audit.json',AUDIT_SHA)]:
                with z.open('N07-TEAM-FINAL/'+source) as f,(d/dest).open('wb') as w:shutil.copyfileobj(f,w)
                if sha(d/dest)!=h:raise SystemExit('Snapshot checksum mismatch')
        archive=init(a.repo,d/DB); controls=attach(archive)
        op={}
        for key,mode in [('recent_2026','active'),('historical_2024','active'),('historical_2024','daily')]:
            try: op[key+':'+mode]=safe_snapshot(controls.snapshot(key,mode))
            except Exception as exc: print('OP_SNAPSHOT_UNAVAILABLE',key,mode,type(exc).__name__)
        dump(d/'operational.json',op)
        aq={}; inventory={'status':'LOCAL_CACHE_ONLY','packs':[]}
        try: inventory=archive.sources.inventory({})
        except Exception as exc: print('AQ_INVENTORY_UNAVAILABLE',type(exc).__name__)
        for pack in inventory['packs']:
            year=pack['year']; ready=pack['local']; pack['local']=False
            if a.aq_approved and ready and 2023<=year<=2025:
                try:
                    r=archive.sources.aq({'year':str(year)})
                    if r['status']=='RAW_LOCAL_EXPLORATION':
                        aq[str(year)]=r;pack['local']=True;print('AQ_DERIVED_VERIFIED',year)
                except Exception as exc: print('AQ_UNAVAILABLE',year,type(exc).__name__)
        dump(d/'aq.json',{'inventory':inventory,'years':aq})
        dump(d/'manifest.json',{'exported_at_utc':datetime.now(timezone.utc).isoformat(),'files':{n:sha(d/n) for n in (DB,'audit.json','operational.json','aq.json')}})
        a.out.parent.mkdir(parents=True,exist_ok=True)
        with zipfile.ZipFile(a.out,'x',compression=zipfile.ZIP_DEFLATED,compresslevel=4) as z:
            for name in (DB,'audit.json','operational.json','aq.json','manifest.json'):z.write(d/name,name)
        print('RENDER_SNAPSHOT_READY',a.out)
        print('N07_SNAPSHOT_SHA256='+sha(a.out))
        print('OP_SNAPSHOTS',len(op),'AQ_YEARS',sorted(aq))
if __name__=='__main__':main()
