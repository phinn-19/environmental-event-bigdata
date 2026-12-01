"""Local-only controls for existing operational services; never writes the bulk archive."""
from pathlib import Path
import json, os, sys, subprocess, tempfile, secrets
from threading import RLock
from dataclasses import asdict

NAMES = {'recent_2026','historical_2024'}
class Controls:
    def __init__(self,archive):
        self.a=archive; self.lock=RLock(); self.jobs={}; self.token=secrets.token_urlsafe(32)
        self.runtime=Path(tempfile.mkdtemp(prefix='n07-pro-sync-')); self._llm_lock=RLock()
    def datasets(self):
        from src.dashboard.services.operational_status import resolve_dashboard_datasets
        return {d.key:d for d in resolve_dashboard_datasets(self.a.repo,env={"EVENT_DASHBOARD_UNIFIED":"1","EVENT_CLOUD_SYNC_CONFIG":"configs/cloud_sync.yaml"})[0] if not d.is_fixture and d.is_unified_namespace and d.key in NAMES}
    def dataset(self,key):
        if key not in NAMES or key not in self.datasets(): raise ValueError('Namespace không hợp lệ')
        return self.datasets()[key]
    def external_live(self,d):
        # Reject even stale heartbeat if its recorded running PID still exists.
        from src.dashboard.services.operational_status import _safe_read_json,_is_pid_alive
        hb=_safe_read_json(d.sync_state_dir/'heartbeat.json') or {}
        return bool(hb.get('running') and _is_pid_alive(hb.get('pid')))
    def snapshot(self,key,mode='active'):
        from src.dashboard.services.operational_status import inspect_dataset_events_state,load_freshness_summary,load_cloud_sync_status
        from src.dashboard.services.daily_archive import load_daily_archive
        import hashlib
        d=self.dataset(key); s=inspect_dataset_events_state(d)
        coverage=[]
        if mode=='daily':
            if d.window_days!=1: raise ValueError('Chỉ archive một ngày được hỗ trợ')
            r=load_daily_archive(d.events_dir,d.adapter_state_dir); events=r['events']; sha=r['sha256']; coverage=r['coverage']; state='VALID_NONEMPTY' if events else 'VALID_EMPTY'
        elif mode=='active':
            events=s['events']; sha=s['events_sha256']; state=s['state']
        else: raise ValueError('Chế độ không hợp lệ')
        # Fingerprint the exact returned event list (avoids a read/hash race on a changing file).
        sha=hashlib.sha256(json.dumps(events,sort_keys=True,ensure_ascii=False,allow_nan=False).encode()).hexdigest() if state.startswith('VALID_') else None
        sync=load_cloud_sync_status(d); fresh=load_freshness_summary(d,events)
        return dict(key=key,label=d.mode_label,region=d.era5_region,mode=mode,state=state,sha=sha,events=events,coverage=coverage,sync={k:sync[k] for k in ('state_code','state_label','is_live_process','heartbeat_utc','last_poll_utc','last_successful_sync_utc','last_verified_sequence','active_window_days','last_observed_remote_day_utc','last_error_redacted','packages_in_active_window')},freshness=fresh)
    def event(self,q):
        if q.get('scope')=='bulk':
            return self.a.detail({'day':q['day'],'sha':q['sha'],'id':q['id']})['event']
        if q.get('scope')!='operational': raise ValueError('Kho không hợp lệ')
        snap=self.snapshot(q['namespace'],q.get('mode','active'))
        if not snap['sha'] or snap['sha']!=q.get('sha'): raise ValueError('Snapshot đã thay đổi')
        return next(e for e in snap['events'] if e['event_id']==q['id'])
    def setting(self,name,default=''):
        val=os.getenv(name)
        if val: return val.strip()
        try:
            import tomllib
            for p in (self.a.repo/'.streamlit'/'secrets.toml',Path.home()/'.streamlit'/'secrets.toml'):
                if p.is_file():
                    v=tomllib.loads(p.read_text(encoding='utf-8-sig')).get(name)
                    if isinstance(v,str) and v.strip(): return v.strip()
        except (OSError,ValueError,ImportError): pass
        return default
    def llm(self,q,execute=False):
        from src.dashboard.services import llm_service as svc
        event=self.event(q)
        g,_,_=svc.resolve_gemini_credentials(secret_getter=self.setting)
        groq=svc.resolve_groq_api_key(secret_getter=self.setting)
        model=self.setting('GEMINI_MODEL',svc.DEFAULT_GEMINI_MODEL); gm=self.setting('GROQ_MODEL',svc.DEFAULT_GROQ_MODEL)
        if not execute: return {'prompt':svc.build_prompt(event),'gemini_ready':bool(g),'groq_ready':bool(groq),'gemini_model':model,'groq_model':gm}
        if q.get('consent') is not True or type(q.get('fallback')) is not bool: raise ValueError('Cần xác nhận gửi dữ liệu')
        # Serialize LLM requests independently of cloud sync jobs.
        if not self.llm_lock.acquire(blocking=False): raise ValueError('Đang có yêu cầu LLM')
        try:
            r=svc.explain_event(event,gemini_api_key=g,groq_api_key=groq,gemini_model=model,groq_model=gm,allow_fallback=q['fallback'])
            if not r.is_complete: raise ValueError('Phản hồi chưa hoàn chỉnh')
            return asdict(r)
        finally: self.llm_lock.release()
    @property
    def llm_lock(self):
        # Initialized by attach, not on request.
        return self._llm_lock
    def job_status(self,key):
        with self.lock:
            d=self.dataset(key); job=self.jobs.get(key)
            if not job: return {'state':'EXTERNAL' if self.external_live(d) else 'IDLE','owned':False}
            rc=job['process'].poll(); out={'action':job['action'],'owned':rc is None,'state':('STOP_REQUESTED' if job['stop'].exists() else 'RUNNING') if rc is None else 'EXITED','exit_code':rc}
            if rc is not None and job['result'].is_file():
                try: out['result']=json.loads(job['result'].read_text(encoding='utf-8'))
                except (OSError,ValueError): pass
            if rc is not None and self.external_live(d): out.update(state='EXTERNAL',owned=False)
            return out
    def action(self,q):
        key=q['namespace']; action=q['action']; d=self.dataset(key)
        if action not in ('plan','once','start','stop'): raise ValueError('Thao tác không hợp lệ')
        with self.lock:
            old=self.jobs.get(key)
            if action=='stop':
                if not old or old['process'].poll() is not None or old['action']!='start': raise ValueError('Chỉ dừng watcher do phiên Pro này khởi động')
                old['stop'].touch(); return self.job_status(key)
            if old and old['process'].poll() is None: raise ValueError('Namespace đang có tác vụ')
            if self.external_live(d): raise ValueError('Đã có watcher bên ngoài; không khởi động trùng')
            # Existing unified launcher PID sentinel is conservatively respected.
            from src.dashboard.services.operational_status import _is_pid_alive
            for runtime in ('cloud_sync_runtime','system_runtime'):
                pidfile=self.a.repo/'data'/runtime/'cloud_sync.pid'
                if pidfile.is_file():
                    try: pid=int(pidfile.read_text().strip())
                    except (OSError,ValueError): raise ValueError('Không xác minh được PID launcher')
                    if _is_pid_alive(pid): raise ValueError('Launcher bên ngoài đang chạy')
            if not d.project_config.is_file(): raise ValueError('Thiếu operational project config')
            folder=self.runtime/secrets.token_hex(8); folder.mkdir(); stop=folder/'stop'; result=folder/'result.json'
            command=[sys.executable,str(Path(__file__).with_name('sync_worker.py')),str(self.a.repo),key,action,str(stop),str(result)]
            kwargs={}
            if os.name=='nt': kwargs['creationflags']=subprocess.CREATE_NEW_PROCESS_GROUP
            process=subprocess.Popen(command,cwd=self.a.repo,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,**kwargs)
            self.jobs[key]={'action':action,'process':process,'stop':stop,'result':result}
            return self.job_status(key)
    def shutdown(self):
        with self.lock:
            for j in self.jobs.values():
                if j['action']=='start' and j['process'].poll() is None: j['stop'].touch()

def attach(archive):
    return Controls(archive)
