import base64, io, json, os, sys
from pathlib import Path
from urllib.parse import urlencode
from hosted import App
from export_snapshot import DB, sha, dump
from fetch_snapshot import extract_verified

def test_hosted(tmp_path):
    repo=Path(os.environ['N07_TEST_REPO']); db=Path(os.environ['N07_TEST_DB']); data=tmp_path/'snapshot';data.mkdir();(data/DB).symlink_to(db)
    sys.path.insert(0,str(repo))
    from src.dashboard.services import bulk_preview as bulk
    from datetime import date
    refs=bulk.revision_index(db,date(2023,6,1),date(2025,12,31))
    # Real archive rows: decode a day for API tests; counts for all come from stored payloads.
    import sqlite3
    with sqlite3.connect(db.as_uri()+'?mode=ro',uri=True) as c:
        daily=[{'day_utc':d,'revision':r,'preview_sha256':s,'source_report_sha256':h,'events':len(json.loads(p)['events'])} for d,r,s,h,p in c.execute('SELECT day,revision,preview_sha,report_sha,payload FROM preview_revisions ORDER BY day')]
    assert len(daily)==410 and sum(r['events'] for r in daily)==48374
    dump(data/'audit.json',{'daily':daily});dump(data/'operational.json',{});dump(data/'aq.json',{'inventory':{'packs':[]},'years':{}})
    app=App(repo,data,'test-password-123456789',verify=False);app.origin='https://test.onrender.com'
    auth='Basic '+base64.b64encode(b'n07:test-password-123456789').decode()
    def req(path,q={},method='GET',authenticated=True,body=None,headers={}):
        b=json.dumps(body).encode() if body is not None else b'';status=[]
        env={'PATH_INFO':path,'QUERY_STRING':urlencode(q),'REQUEST_METHOD':method,'HTTP_AUTHORIZATION':auth if authenticated else '', 'CONTENT_LENGTH':str(len(b)),'CONTENT_TYPE':'application/json','wsgi.input':io.BytesIO(b),**headers}
        r=b''.join(app(env,lambda s,h:status.append(s)));return int(status[0].split()[0]),r
    assert req('/healthz',authenticated=False)[0]==200
    assert req('/',authenticated=False)[0]==401
    assert req('/api/overview',authenticated=False)[0]==401
    assert req('/api/session',authenticated=False)[0]==401
    assert req('/')[0]==200 and b'HOSTED' in req('/')[1]
    assert req('/style.css')[1]==(repo/'dashboard-pro/static/style.css').read_bytes()
    assert req('/app.js')[0]==200 and b'HOSTED_SNAPSHOT' in req('/app.js')[1]
    s,r=req('/api/overview');o=json.loads(r);assert s==200 and o['processed_days']==410 and o['daily_event_records']==48374
    day=refs[-1][0];s,r=req('/api/day',{'day':day});o=json.loads(r);assert s==200
    print('day keys',list(o))
    events=o.get('events',[]); assert events
    event=events[0]; print('event keys',list(event))
    if 'event' in event:event=event['event']
    ref={'scope':'bulk','day':day,'sha':o['sha'],'id':event['event_id']}
    assert req('/api/event',{k:v for k,v in ref.items() if k!='scope'})[0]==200
    assert req('/api/sources/weather-points',{'day':day,'sha':o['sha']})[0]==200
    assert req('/api/sources/aq-points',{'day':day})[0]==200
    assert req('/api/sources/weather',{'month':day[:7]})[0]==200
    assert req('/api/llm/preview',ref)[0]==200
    assert req('/api/op/action',method='POST',body={'action':'start'})[0]==403
    assert req('/api/llm/explain',method='POST',body={**ref,'consent':True,'fallback':False})[0]==403
    assert req('/api/llm/explain',method='POST',body={**ref,'consent':False,'fallback':False},headers={'HTTP_ORIGIN':app.origin,'HTTP_X_N07_TOKEN':app.controls.token})[0]==409
    assert req('/api/overview',{'start':'2022-01-01'})[0]==409
    assert req('/snapshot/'+DB)[0]==404
    assert app.rate() and app.rate() and app.rate() and not app.rate()
