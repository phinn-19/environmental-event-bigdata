import json
import sys
import pytest
from scripts.bulk import n07_bulk_silver_preview as s


def stats(**kw):
    return dict(dict(fire_hotspots_rows=246, context_rows=246,
                     weather_matched_rows=240, weather_missing_rows=6,
                     precipitation_matched_rows=232, output='/tmp/private'), **kw)


def test_context_preserves_hotspots():
    result=s.validate_context_counts(stats(),246)
    assert result['context_rows']==246 and 'output' not in result


@pytest.mark.parametrize('bad', [dict(context_rows=245),dict(weather_missing_rows=0),
    dict(precipitation_matched_rows=241),dict(weather_matched_rows=-1),dict(context_rows=True)])
def test_context_rejects_bad_metrics(bad):
    with pytest.raises(ValueError): s.validate_context_counts(stats(**bad),246)


def test_curated_offline_only(monkeypatch,tmp_path):
    monkeypatch.setattr(sys,'argv',['preview','--metadata','meta.zip','--silver','--curated','--out',str(tmp_path/'r.json')])
    with pytest.raises(SystemExit) as exc: s.main()
    assert exc.value.code==2


def test_curated_report_keeps_guards(monkeypatch,tmp_path):
    out=tmp_path/'r.json'
    monkeypatch.setattr(sys,'argv',['preview','--metadata','meta.zip','--raw-dir','raw','--silver','--curated','--out',str(out)])
    def run(metadata,report,**kw):
        assert kw['curated'] and kw['silver'] and kw['raw_dir'].name=='raw'
        report.update(status='FIRMS_WEATHER_CURATED_PREVIEW_PASS')
    monkeypatch.setattr(s,'run',run)
    assert s.main()==0
    r=json.loads(out.read_text())
    assert not r['processing_authorized'] and not r['publish_authorized']
    assert 'no AQ Curated' in r['limitations'][-1]
