from copy import deepcopy
from datetime import date
from pathlib import Path
import pytest
from scripts.bulk.n07_fire_event_preview import build_preview, detect, digest
from src.common.validation import read_json, validate_config
from src.events.handoff import TABLES
from src.events.pipeline import detect_events

ROOT = Path(__file__).resolve().parents[1]
DAY = date(2024,11,1)

@pytest.fixture
def inputs():
    return (read_json(ROOT/'fixtures/curated/fire_hotspots_context.json'),
            validate_config(ROOT/'configs/project.yaml'),
            read_json(ROOT/'contracts/schemas/table_contracts.json'))


def test_matches_existing_fire_pipeline(inputs):
    rows,cfg,registry=inputs
    rows[0]['temperature_c']=25.0
    preview=build_preview(rows,cfg,DAY,registry,{'test':True})
    expected=detect_events({TABLES[0]:[],TABLES[1]:[],TABLES[2]:rows},cfg)
    assert preview['events']==expected
    assert preview['events_sha256_canonical_json']==digest(expected)
    assert preview['replay']=='IDENTICAL_REORDERED_INPUT'
    assert preview['aq_status']=='NOT_EVALUATED'
    assert preview['counts']['clustered_hotspots']==2
    assert preview['counts']['noise_hotspots']==0
    assert len(preview['curated_evidence_rows'])==2
    assert preview==build_preview(rows[::-1],cfg,DAY,registry,{'test':True})


def test_noise_and_rejected(inputs):
    rows,cfg,registry=inputs
    rows[1]['confidence_raw']='l'
    events,counts=detect(rows,cfg,DAY,registry)
    assert events==[] and counts['noise_hotspots']==1 and counts['rejected_confidence']==1


@pytest.mark.parametrize('issue',['duplicate','day','product','region','row_cap','candidate_cap','bad_weather'])
def test_guards(inputs,issue):
    rows,cfg,registry=inputs
    if issue=='duplicate': rows.append(deepcopy(rows[0]))
    elif issue=='day': rows[0]['timestamp_utc']='2024-11-02T00:00:00Z'
    elif issue=='product': rows[0]['source_product']='VIIRS_NOAA20_NRT'
    elif issue=='region': cfg['integration']['region_id']='HANOI'
    elif issue=='row_cap': cfg['event_runtime']['max_rows_per_table']=1
    elif issue=='candidate_cap': cfg['event_runtime']['max_fire_candidates']=1
    elif issue=='bad_weather': rows[0]['temperature_c']=float('nan')
    with pytest.raises(ValueError): detect(rows,cfg,DAY,registry)


def test_cli_requires_curated(monkeypatch,tmp_path):
    import sys
    from scripts.bulk import n07_bulk_silver_preview as s
    monkeypatch.setattr(sys,'argv',['preview','--metadata','meta.zip','--raw-dir','raw','--silver','--events','--out',str(tmp_path/'report.json')])
    with pytest.raises(SystemExit) as exc: s.main()
    assert exc.value.code==2


def test_cli_saves_evidence_without_printing_rows(monkeypatch,tmp_path,capsys):
    import sys
    from scripts.bulk import n07_bulk_silver_preview as s
    out=tmp_path/'report.json'
    monkeypatch.setattr(sys,'argv',['preview','--metadata','meta.zip','--raw-dir','raw','--silver','--curated','--events','--out',str(out)])
    def run(metadata,report,**kw):
        assert kw['events'] and kw['curated'] and kw['silver'] and kw['raw_dir'].name=='raw'
        report.update(status='ISOLATED_FIRE_EVENT_PREVIEW_PASS',event_preview={'events':[], 'curated_evidence_rows':[{'marker':'private-evidence'}]})
    monkeypatch.setattr(s,'run',run)
    assert s.main()==0
    result=read_json(out)
    assert not result['processing_authorized'] and not result['publish_authorized']
    assert result['event_preview']['curated_evidence_rows'][0]['marker']=='private-evidence'
    assert 'private-evidence' not in capsys.readouterr().out
