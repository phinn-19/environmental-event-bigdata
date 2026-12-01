"""Local N07 web facade. Bulk archive read-only; explicit operational controls."""
import argparse
from datetime import date, datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sqlite3
import sys
import hmac
import csv
import tarfile
from zipfile import BadZipFile
from operations import attach
from sources import SourceViews
from threading import RLock
from urllib.parse import urlsplit, parse_qs

STATIC = Path(__file__).resolve().parent / 'static'

def init(repo, db):
    sys.path.insert(0, str(Path(repo).resolve()))
    from src.dashboard.services import bulk_preview as bulk
    return Archive(bulk, db, Path(repo).resolve())

class Archive:
    def __init__(self, bulk, db, repo):
        self.bulk, self.db, self.repo = bulk, Path(db).resolve(), repo
        self.verified = {}; self.lock = RLock()
        self.sources = SourceViews(self, Path.home()/"Downloads/N07-bulk-metadata-extra-20261130-185113.zip", Path.home()/"Downloads/N07-inventory-cache")
    def overview(self, q):
        with self.lock:
            limits = self.bulk.bounds(self.db)
            if not limits:
                return {'empty':True}
            start = date.fromisoformat(q.get('start') or limits[0].isoformat())
            end = date.fromisoformat(q.get('end') or limits[1].isoformat())
            refs = self.bulk.revision_index(self.db, start, end)
            # Revalidate on explicit full verification; ordinary refresh checks new revisions.
            r = self.bulk.scan_overview(self.db,start,end,refs=refs,verified={} if q.get('verify')=='1' else self.verified)
            self.verified.update(r.pop('verified'))
            # Bound the cache to avoid accumulation across revision changes.
            if len(self.verified)>10000:
                self.verified = {ref:self.verified[ref] for ref in refs}
            return dict(r, start=str(start), end=str(end), bounds=[str(x) for x in limits], checked_at=datetime.now(timezone.utc).isoformat())
    def ref(self,q):
        day = date.fromisoformat(q['day'])
        refs = self.bulk.revision_index(self.db,day,day)
        if not refs: raise ValueError('Ngày chưa xử lý')
        ref=refs[0]
        if q.get('sha') and q['sha'] != ref[2]: raise ValueError('Revision đã thay đổi; hãy tải lại ngày.')
        return ref
    def day(self,q):
        ref=self.ref(q)
        result=self.bulk.day_page(self.db,ref,int(q.get('page','1')))
        return dict(result,day=ref[0],revision=ref[1],sha=ref[2])
    def detail(self,q):
        if not q.get('sha'): raise ValueError('Thiếu revision checksum')
        return self.bulk.event_detail(self.db,self.ref(q),q['id'])
    def operational(self):
        from src.dashboard.services.operational_status import resolve_dashboard_datasets, inspect_dataset_events_state, load_cloud_sync_status
        datasets, _, _=resolve_dashboard_datasets(self.repo)
        out=[]
        for d in datasets:
            state=inspect_dataset_events_state(d); sync=load_cloud_sync_status(d)
            # Do not expose raw errors, paths, credentials, or operational files.
            events=state['events'] if not d.is_fixture else []
            out.append(dict(key=d.key,label=d.mode_label,region=d.era5_region,fixture=d.is_fixture,state=state['state'] if not d.is_fixture else 'FIXTURE_EXCLUDED',events=events,event_count=len(events),window=sync['active_window_days'],sync=sync['state_label'],live=sync['is_live_process'],last_sync=sync['last_successful_sync_utc'],sequence=sync['last_verified_sequence'],packages=[{k:p.get(k) for k in ('day_utc','run_id','package_digest')} for p in sync['packages_in_active_window']]))
        return out

def handler_for(archive, controls=None):
    controls=controls or attach(archive)
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args): pass
        def send(self,status,data,ctype):
            self.send_response(status); self.send_header('Content-Type',ctype); self.send_header('Content-Length',str(len(data))); self.send_header('Cache-Control','no-store'); self.send_header('X-Content-Type-Options','nosniff'); self.send_header('X-Frame-Options','DENY'); self.send_header('Content-Security-Policy',"default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' https://tile.openstreetmap.org data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"); self.send_header('Referrer-Policy','strict-origin-when-cross-origin'); self.end_headers()
            try: self.wfile.write(data)
            except (BrokenPipeError,ConnectionResetError): pass
        def json(self,status,obj): self.send(status,json.dumps(obj,ensure_ascii=False,allow_nan=False).encode('utf-8'),'application/json; charset=utf-8')
        def do_GET(self):
            if self.headers.get('Host','') not in (f'127.0.0.1:{self.server.server_port}',f'localhost:{self.server.server_port}'):
                self.json(403,{'error':'Localhost only'});return
            u=urlsplit(self.path); q={k:v[-1] for k,v in parse_qs(u.query).items()}
            routes={'/api/sources/inventory':archive.sources.inventory,'/api/sources/aq':archive.sources.aq_public,'/api/sources/aq-points':archive.sources.aq_points,'/api/sources/weather-points':archive.sources.weather_points,'/api/sources/weather':archive.sources.weather,'/api/overview':archive.overview,'/api/day':archive.day,'/api/event':archive.detail,'/api/session':lambda q:{'token':controls.token},'/api/op/snapshot':lambda q:controls.snapshot(q['namespace'],q.get('mode','active')),'/api/op/job':lambda q:controls.job_status(q['namespace']),'/api/llm/preview':lambda q:controls.llm(q)}
            files={'/':('index.html','text/html; charset=utf-8'),'/style.css':('style.css','text/css; charset=utf-8'),'/app.js':('app.js','application/javascript; charset=utf-8')}
            try:
                if u.path in routes: self.json(200,routes[u.path](q))
                elif u.path in files:
                    name,ct=files[u.path]; self.send(200,(STATIC/name).read_bytes(),ct)
                elif u.path=='/api/health': self.json(200,{'status':'READY','mode':'LOCAL_CONTROLS_BULK_READ_ONLY'})
                else: self.json(404,{'error':'Không tìm thấy'})
            except (ValueError, KeyError, TypeError, OSError, sqlite3.Error, ImportError, AttributeError, RuntimeError, StopIteration, BadZipFile, tarfile.TarError, csv.Error) as exc:
                print('READ_ERROR',u.path,type(exc).__name__,flush=True)
                self.json(409,{'error':'Không thể xác minh hoặc đọc dữ liệu. Kiểm tra archive, revision và thử làm mới.'})
        def do_POST(self):
            host=self.headers.get('Host','')
            if host not in (f'127.0.0.1:{self.server.server_port}',f'localhost:{self.server.server_port}') or self.headers.get('Origin') != 'http://'+host or not hmac.compare_digest(self.headers.get('X-N07-Token',''),controls.token) or self.headers.get('Content-Type','').split(';')[0]!='application/json':
                self.json(403,{'error':'Chỉ cho phép thao tác từ Dashboard localhost.'}); return
            try:
                n=int(self.headers.get('Content-Length','0'))
                if not 0<n<=8192: raise ValueError('Request size')
                q=json.loads(self.rfile.read(n))
                if not isinstance(q,dict): raise ValueError('Invalid request')
                if self.path=='/api/op/action': r=controls.action(q)
                elif self.path=='/api/llm/explain': r=controls.llm(q,execute=True)
                else: self.json(404,{'error':'Không tìm thấy'});return
                self.json(200,r)
            except Exception as exc:
                print('CONTROL_ERROR',type(exc).__name__,flush=True)
                self.json(409,{'error':'Thao tác không thực hiện được. Kiểm tra namespace, watcher, cấu hình hoặc kết nối. Không có dữ liệu giả được tạo.'})
    return Handler

def main():
    p=argparse.ArgumentParser(); p.add_argument('--repo',required=True); p.add_argument('--db',required=True); p.add_argument('--port',type=int,default=8504); a=p.parse_args()
    archive=init(a.repo,a.db)
    archive.bulk.bounds(archive.db)
    controls=attach(archive)
    with ThreadingHTTPServer(('127.0.0.1',a.port),handler_for(archive,controls)) as s:
        print(f'N07 PRO UI | LOCAL CONTROLS | BULK READ ONLY | http://127.0.0.1:{a.port}',flush=True)
        try: s.serve_forever()
        except KeyboardInterrupt: pass
        finally: controls.shutdown()
if __name__=='__main__': main()
