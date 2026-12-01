import json
import sys
from types import SimpleNamespace
from scripts.bulk import n07_bulk_silver_preview as s


class JavaErrorStub:
    def __init__(self, name, msg, cause=None):
        self.name=name; self.msg=msg; self.cause=cause
    def getClass(self): return SimpleNamespace(getName=lambda:self.name)
    def getMessage(self): return self.msg
    def getStackTrace(self): return []
    def getCause(self): return self.cause


def test_diagnostic_cause_chain_no_raw_message():
    root=JavaErrorStub('java.lang.UnsatisfiedLinkError','NativeIO$Windows.access0 token=hf_DO_NOT_PRINT')
    exc=SimpleNamespace(java_exception=JavaErrorStub('org.apache.spark.SparkException','failed',root))
    r=s.java_diagnostic(exc)
    assert [x['class'] for x in r['java_causes']]==['org.apache.spark.SparkException','java.lang.UnsatisfiedLinkError']
    assert 'WINDOWS_HADOOP_NATIVE_IO' in r['diagnostic_signatures']
    assert 'hf_DO_NOT_PRINT' not in json.dumps(r)


def test_probe_mode_without_metadata(monkeypatch,tmp_path):
    out=tmp_path/'report.json'
    monkeypatch.setattr(sys,'argv',['preview','--spark-check-only','--out',str(out)])
    monkeypatch.setattr(s,'spark_check',lambda r:r.update(status='SPARK_PARQUET_PROBE_PASS'))
    assert s.main()==0
    r=json.loads(out.read_text())
    assert not r['processing_authorized'] and not r['publish_authorized']


def test_probe_failure_stage(monkeypatch,tmp_path):
    out=tmp_path/'report.json'
    monkeypatch.setattr(sys,'argv',['preview','--spark-check-only','--out',str(out)])
    def fail(report):
        report['active_stage']='SPARK_PARQUET_WRITE'
        exc=RuntimeError('not reported')
        exc.java_exception=JavaErrorStub('java.io.IOException','HADOOP_HOME unset')
        raise exc
    monkeypatch.setattr(s,'spark_check',fail)
    assert s.main()==1
    r=json.loads(out.read_text())
    assert r['status']=='BLOCKED' and r['active_stage']=='SPARK_PARQUET_WRITE'
    assert r['diagnostic_signatures']==['WINDOWS_HADOOP_HOME']
    assert 'not reported' not in json.dumps(r)
