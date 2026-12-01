"""Execute an allowlisted existing cloud sync action. No HF writes or bulk writes."""
from pathlib import Path
import sys,json

def run(repo,namespace,action,stop,result):
    if namespace not in ('recent_2026','historical_2024') or action not in ('plan','once','start'): raise ValueError('Unknown action')
    sys.path.insert(0,str(Path(repo).resolve()))
    from src.events.cloud_sync import load_sync_config,HuggingFaceReadOnlyTransport,run_sync_cycle,watch_loop
    cfg=load_sync_config(Path(repo)/'configs/cloud_sync.yaml',repo_root=Path(repo)); remote=HuggingFaceReadOnlyTransport()
    if action=='start':
        watch_loop(cfg,remote,interval_s=60,engine='pyarrow',namespace_filter=namespace,stop_file=Path(stop))
        return {'status':'WATCH_EXITED'}
    r=run_sync_cycle(cfg,remote,mode=action,engine='pyarrow',namespace_filter=namespace)
    n=r['namespaces'][namespace]; items=n.get('actionable',[]) if action=='plan' else n.get('processed',[])
    status=n.get('status') or ('PLAN_READY' if items else 'PLAN_BLOCKED' if any(x.get('action')=='BLOCKED' for x in n.get('skipped_or_blocked',[])) else 'PLAN_UP_TO_DATE')
    return {'status':status,'packages':[{k:x.get(k) for k in ('day_utc','run_id','package_digest','event_count')} for x in items], 'errors_count':len(n.get('errors',[])), 'blocked_count':sum(x.get('action')=='BLOCKED' for x in n.get('skipped_or_blocked',[]))}
if __name__=='__main__':
    repo,ns,action,stop,result=sys.argv[1:]
    try: r=run(repo,ns,action,stop,result);rc=0
    except Exception as e: r={'status':'FAILED','error_type':type(e).__name__};rc=1
    Path(result).write_text(json.dumps(r),encoding='utf-8');sys.exit(rc)
