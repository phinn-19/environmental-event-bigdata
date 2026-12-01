"""Gunicorn WSGI adapter for the original ENVISION UI. No public local-control routes."""
import base64, hmac, json, os, secrets, sys, threading, time, hashlib, sqlite3
from collections import deque
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.parse import parse_qs
from contextlib import closing
ROOT=Path(__file__).resolve().parent.parent
sys.path.insert(0,str(ROOT));sys.path.insert(0,str(ROOT/'dashboard-pro'))
from server import init
from operations import Controls
from export_snapshot import DB, DB_SHA, AUDIT_SHA, sha

class HostedControls(Controls):
    def __init__(self,archive,op):
        super().__init__(archive);self.op=op
    def snapshot(self,key,mode='active'):
        return self.op[key+':'+mode]
    def setting(self,name,default=''):return os.environ.get(name,default).strip()
    def action(self,q):raise PermissionError('Disabled on hosted demo')

class App:
    def __init__(self,repo,data,password,*,verify=True):
        if len(password)<16:raise ValueError('N07_VIEW_PASSWORD must have at least 16 characters')
        self.auth='Basic '+base64.b64encode(('n07:'+password).encode()).decode()
        self.a=init(repo,data/DB); self.data=data; self.static=Path(repo)/'dashboard-pro/static'
        for name,expected in {'index.html':'052a7318ad3744b79c5d9fd0e20d7eabd7eea9494542c1380454e8d0f6bae331','style.css':'ba3783260985a0030bd95224eac8d39ddca847fa4b915f556768665dd4ac6de1','app.js':'37f75c3f177105e696ead12ea1acff06f7b95404be8623ede9bc692570665cdf'}.items():
            if sha(self.static/name)!=expected:raise ValueError('Unexpected original UI: '+name)
        if verify and (sha(data/DB)!=DB_SHA or sha(data/'audit.json')!=AUDIT_SHA):raise ValueError('Data lock checksum mismatch')
        audit=json.loads((data/'audit.json').read_bytes()); daily=audit['daily']
        refs=self.a.bulk.revision_index(self.a.db,date(2023,6,1),date(2025,12,31))
        expected={(r['day_utc'],r['revision'],r['preview_sha256'],r['source_report_sha256']):r['events'] for r in daily}
        if set(refs)!=set(expected):raise ValueError('Audit index mismatch')
        if verify and (len(refs),sum(expected.values()))!=(938,109155):raise ValueError('Wrong archive counts')
        self.a.verified=expected
        self.op=json.loads((data/'operational.json').read_bytes());self.aq=json.loads((data/'aq.json').read_bytes())
        self.controls=HostedControls(self.a,self.op);self.slots=threading.BoundedSemaphore(3);self.rate_lock=threading.Lock();self.calls=deque();self.day=None;self.daily=0
        self.origin=(os.environ.get('RENDER_EXTERNAL_URL') or ('https://'+os.environ['RENDER_EXTERNAL_HOSTNAME'] if os.getenv('RENDER_EXTERNAL_HOSTNAME') else '')).rstrip('/')
        self.files={}
        for route,name,ct in [('/','index.html','text/html'),('/app.js','app.js','application/javascript'),('/style.css','style.css','text/css')]:
            s=(self.static/name).read_text(encoding='utf-8')
            if route=='/':
                s=s.replace('Bulk local · chỉ đọc','Render · snapshot chỉ đọc').replace('Plan / Once / Watcher trên namespace đã chọn. Chỉ đọc HF, ghi kho vận hành qua QC gốc.','Snapshot vận hành từ máy nhóm; không phải watcher đang chạy trên Render.').replace('<span class="tag">LOCAL</span>','<span class="tag">HOSTED</span>').replace('Không chạy trùng watcher bên ngoài. Chỉ dừng watcher do phiên Dashboard này khởi động.','Điều khiển Cloud Sync chỉ tại máy vận hành. AI được gọi từ backend sau khi xác nhận.').replace('id="opauto" checked','id="opauto"').replace('Xác minh lại toàn kho','Đối chiếu snapshot').replace('Tự làm mới (60s)','Tải lại snapshot (60s)')
            if route=='/app.js':
                s=s.replace('async function pollJob(){','async function pollJob(){ $("opjob").textContent="HOSTED_SNAPSHOT — chỉ xem kết quả vận hành đã xuất.";for(const b of document.querySelectorAll("[data-sync]"))b.disabled=true;return;').replace('async function syncAction(action){','async function syncAction(action){return;').replace('Đang xác minh gói ${year}…','Đang đọc thống kê đã xác minh ${year}…').replace('Đang xác minh lại toàn bộ payload…','Đang đối chiếu snapshot đã khóa checksum…').replace('Đang đọc archive, xác minh revision mới…','Đang đọc snapshot đã audit…').replace('Làm mới để đọc các ngày vừa commit.','Dữ liệu cố định theo bản audit 01/12/2026.')
            self.files[route]=(s.encode('utf-8'),ct+'; charset=utf-8')
    def rate(self):
        with self.rate_lock:
            t=time.monotonic();d=datetime.now(timezone.utc).date()
            if self.day!=d:self.day=d;self.daily=0
            while self.calls and t-self.calls[0]>=60:self.calls.popleft()
            if len(self.calls)>=3 or self.daily>=30:return False
            self.calls.append(t);self.daily+=1;return True
    def aq_year(self,q):return self.aq['years'].get(str(int(q['year'])),{'status':'PACK_NOT_CACHED','year':int(q['year'])})
    def aq_points(self,q):
        d=date.fromisoformat(q['day']);r=self.aq_year({'year':d.year})
        if r['status']!='RAW_LOCAL_EXPLORATION':return {'status':r['status'],'day':str(d),'points':[]}
        return {'status':'RAW_PM25_PRELIMINARY','day':str(d),'points':r['_map_days'].get(str(d),[]),'sha256':r['sha256'],'aq_status':'NOT_EVALUATED'}
    def __call__(self,e,start):
        def respond(code,obj,ct='application/json; charset=utf-8'):
            b=obj if isinstance(obj,bytes) else json.dumps(obj,ensure_ascii=False,allow_nan=False).encode()
            headers=[('Content-Type',ct),('Content-Length',str(len(b))),('Cache-Control','no-store'),('X-Content-Type-Options','nosniff'),('X-Frame-Options','DENY'),('X-Robots-Tag','noindex, nofollow'),('Referrer-Policy','strict-origin-when-cross-origin'),('Content-Security-Policy',"default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' https://tile.openstreetmap.org data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")]
            if code.startswith('401'):headers.append(('WWW-Authenticate','Basic realm="N07 team"'))
            start(code,headers);return [b]
        path=e.get('PATH_INFO',''); method=e.get('REQUEST_METHOD','GET')
        if path=='/healthz' and method=='GET':return respond('200 OK',{'status':'READY'})
        if not hmac.compare_digest(e.get('HTTP_AUTHORIZATION',''),self.auth):return respond('401 Unauthorized',{'error':'Dang nhap nhom'})
        if method=='GET' and path in self.files:return respond('200 OK',*self.files[path])
        if len(e.get('QUERY_STRING',''))>2048:return respond('400 Bad Request',{'error':'Invalid query'})
        if not self.slots.acquire(blocking=False):return respond('503 Service Unavailable',{'error':'Dang ban, thu lai sau'})
        try:
            if method=='POST':
                if path!='/api/llm/explain':return respond('403 Forbidden',{'error':'Cloud Sync controls disabled'})
                if not self.origin or e.get('HTTP_ORIGIN')!=self.origin or not hmac.compare_digest(e.get('HTTP_X_N07_TOKEN',''),self.controls.token) or e.get('CONTENT_TYPE','').split(';')[0]!='application/json':return respond('403 Forbidden',{'error':'Invalid session'})
                n=int(e.get('CONTENT_LENGTH','0'))
                if not 0<n<=8192:raise ValueError('Body size')
                q=json.loads(e['wsgi.input'].read(n));self.validate_ref(q,post=True)
                if q.get('consent') is not True or type(q.get('fallback')) is not bool:raise ValueError('Consent required')
                if not os.getenv('GEMINI_API_KEY') and not os.getenv('GOOGLE_API_KEY'):return respond('409 Conflict',{'error':'Chua cau hinh Gemini'})
                self.controls.event(q) # validate before spending quota
                if not self.rate():return respond('429 Too Many Requests',{'error':'Gioi han AI: 3/phut, 30/ngay cho service'})
                return respond('200 OK',self.controls.llm(q,execute=True))
            if method!='GET':return respond('405 Method Not Allowed',{'error':'Method not allowed'})
            q0=parse_qs(e.get('QUERY_STRING',''),keep_blank_values=True,max_num_fields=8)
            if any(len(v)!=1 for v in q0.values()):raise ValueError('Duplicate query')
            q={k:v[0] for k,v in q0.items()}
            for k in ('start','end','day'):
                if k in q and not date(2023,6,1)<=date.fromisoformat(q[k])<=date(2025,12,31):raise ValueError('Date outside scope')
            if 'month' in q and not '2023-06'<=q['month']<='2025-12':raise ValueError('Month outside scope')
            if 'page' in q and not 1<=int(q['page'])<=1000:raise ValueError('Invalid page')
            if path=='/api/overview':
                q.pop('verify',None);r=self.a.overview(q) # exact immutable snapshot, preverified index
            elif path=='/api/day':r=self.a.day(q)
            elif path=='/api/event':r=self.a.detail(q)
            elif path=='/api/sources/inventory':r=self.aq['inventory']
            elif path=='/api/sources/aq':r={k:v for k,v in self.aq_year(q).items() if k!='_map_days'}
            elif path=='/api/sources/aq-points':r=self.aq_points(q)
            elif path=='/api/sources/weather':r=self.a.sources.weather(q)
            elif path=='/api/sources/weather-points':r=self.a.sources.weather_points(q)
            elif path=='/api/session':r={'token':self.controls.token}
            elif path=='/api/op/snapshot':r=self.controls.snapshot(q['namespace'],q.get('mode','active'))
            elif path=='/api/op/job':r={'state':'HOSTED_SNAPSHOT','owned':False}
            elif path=='/api/llm/preview':self.validate_ref(q);r=self.controls.llm(q)
            else:return respond('404 Not Found',{'error':'Not found'})
            return respond('200 OK',r)
        except Exception as exc:
            print('HOSTED_REQUEST_ERROR',type(exc).__name__,flush=True)
            return respond('409 Conflict',{'error':'Khong doc duoc snapshot hoac yeu cau khong hop le.'})
        finally:self.slots.release()
    @staticmethod
    def validate_ref(q,post=False):
        if not isinstance(q,dict) or set(q)-{'scope','day','sha','id','namespace','mode','consent','fallback'}:raise ValueError('Invalid ref')
        if q.get('scope') not in ('bulk','operational') or not isinstance(q.get('id'),str) or not 0<len(q['id'])<=256 or not isinstance(q.get('sha'),str) or len(q['sha'])!=64:raise ValueError('Invalid event reference')
        if q['scope']=='bulk' and not date(2023,6,1)<=date.fromisoformat(q['day'])<=date(2025,12,31):raise ValueError('Invalid day')
        if q['scope']=='operational' and (q.get('namespace') not in ('recent_2026','historical_2024') or q.get('mode','active') not in ('active','daily')):raise ValueError('Invalid namespace')

def create_app():return App(ROOT,Path(__file__).resolve().parent/'snapshot',os.environ['N07_VIEW_PASSWORD'])
