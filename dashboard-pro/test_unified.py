import io,json,os,sys,tempfile,types
from pathlib import Path
from unittest.mock import patch,Mock
from server import init,handler_for
from operations import attach
from sync_worker import run
repo=Path(os.environ.get('N07_TEST_REPO','/tmp/n07pro-full'));db=Path(os.environ.get('N07_TEST_DB','/tmp/n07-maptest-db/n07-isolated-preview.sqlite3'))
a=init(repo,db);c=attach(a)
assert set(c.datasets())=={'recent_2026','historical_2024'}
r=a.day({'day':'2025-03-27','page':'1'});ref={'scope':'bulk','day':r['day'],'sha':r['sha'],'id':r['events'][0]['event_id']}
def test_bulk_llm_prompt_and_stale():
    p=c.llm(ref); assert 'prompt' in p and 'gemini_ready' in p
    try:c.llm(dict(ref,sha='0'*64));assert False
    except ValueError:pass

def test_llm_consent_and_complete():
    from src.dashboard.services import llm_service as svc
    with patch.object(svc,'explain_event',return_value=svc.ExplanationResult('TEST_ONLY','Gemini','mock',False)) as explain:
        try:c.llm(ref,execute=True);assert False
        except ValueError:pass
        explain.assert_not_called();assert c.llm(dict(ref,consent=True,fallback=False),execute=True)['text']=='TEST_ONLY';assert explain.call_count==1

def test_namespace_and_missing():
    assert c.snapshot('recent_2026')['state']=='MISSING'
    try:c.snapshot('recent_2026','daily');assert False
    except ValueError:pass
    try:c.action({'namespace':'../x','action':'start'});assert False
    except ValueError:pass

def test_controls_lifecycle(tmp_path):
    d=types.SimpleNamespace(project_config=tmp_path/'config.yaml');d.project_config.touch(); proc=Mock();proc.poll.return_value=None
    with patch.object(c,'dataset',return_value=d),patch.object(c,'external_live',return_value=False),patch('operations.subprocess.Popen',return_value=proc) as launch:
        assert c.action({'namespace':'recent_2026','action':'start'})['state']=='RUNNING'
        assert launch.call_args.args[0][3:5]==['recent_2026','start']
        try:c.action({'namespace':'recent_2026','action':'once'});assert False
        except ValueError:pass
        assert c.action({'namespace':'recent_2026','action':'stop'})['state']=='STOP_REQUESTED';proc.poll.return_value=0
        assert c.job_status('recent_2026')['state']=='EXITED'
    c.jobs.clear()

def test_external_watcher_guard():
    with patch.object(c,'external_live',return_value=True),patch('operations.subprocess.Popen') as launch:
        try:c.action({'namespace':'historical_2024','action':'start'});assert False
        except ValueError:pass
        launch.assert_not_called()

def test_worker_summarizes_status_without_faking_success(tmp_path):
    from src.events import cloud_sync as svc
    with patch.object(svc,'HuggingFaceReadOnlyTransport',return_value=object()),patch.object(svc,'run_sync_cycle',return_value={'namespaces':{'recent_2026':{'status':'BLOCKED','processed':[],'errors':[],'skipped_or_blocked':[{'action':'BLOCKED','reason':'secret'}]}}}):
        x=run(repo,'recent_2026','once',tmp_path/'stop',tmp_path/'result');assert x['status']=='BLOCKED' and x['blocked_count']==1 and 'secret' not in str(x)

def test_post_rejects_cross_origin_and_invalid_token():
    h=object.__new__(handler_for(a,c));h.server=types.SimpleNamespace(server_port=8504);h.path='/api/op/action';h.json=Mock();h.headers={'Host':'127.0.0.1:8504','Origin':'https://evil.example','X-N07-Token':c.token,'Content-Type':'application/json'};h.do_POST();assert h.json.call_args.args[0]==403
    h.headers['Origin']='http://127.0.0.1:8504';h.headers['X-N07-Token']='bad';h.do_POST();assert h.json.call_args.args[0]==403
    h.headers['X-N07-Token']=c.token;body=b'{"namespace":"recent_2026","action":"plan"}';h.headers['Content-Length']=str(len(body));h.rfile=io.BytesIO(body)
    with patch.object(c,'action',return_value={'state':'RUNNING'}) as act:h.do_POST();assert h.json.call_args.args[0]==200;act.assert_called_once()
