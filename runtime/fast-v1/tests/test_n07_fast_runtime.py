import copy, importlib.util, math, random, time
from pathlib import Path
import pytest
from src.events.fire_detection import cluster_fire_candidates, EARTH_RADIUS_KM
from src.common.validation import validate_config, read_json
from scripts.bulk import n07_fire_event_preview as preview
ROOT=Path(__file__).resolve().parents[1]
spec=importlib.util.spec_from_file_location('legacy_fire', ROOT/'legacy_fire_detection.py')
legacy=importlib.util.module_from_spec(spec); spec.loader.exec_module(legacy)

def config(): return validate_config(ROOT/'configs/project.yaml')
def rows(n,seed=2025):
    r=random.Random(seed); centers=[(r.uniform(8,23),r.uniform(102,110)) for _ in range(max(1,n//4))]
    return [dict(hotspot_id=str(i), latitude=centers[i//4%len(centers)][0]+r.uniform(-.04,.04), longitude=centers[i//4%len(centers)][1]+r.uniform(-.04,.04),timestamp_utc=f'2025-03-{25+i%2:02}T{i%24:02}:00:00Z') for i in range(n)]

@pytest.mark.parametrize('minimum',[2,3,5])
def test_random_exact(minimum):
    cfg=config(); cfg['algorithms']['fire']['min_samples']=minimum
    data=rows(240); assert cluster_fire_candidates(data[::-1],cfg)==legacy.cluster_fire_candidates(data,cfg)

@pytest.mark.parametrize('lat,lon',[(0,0),(89.99,179.99),(-89.99,-179.99),(0,179.99)])
def test_boundary(lat,lon):
    cfg=config(); data=rows(12)
    for i,row in enumerate(data):
        row.update(latitude=max(-90,min(90,lat+(i%3-1)*.01)),longitude=(lon+i*.012+180)%360-180,timestamp_utc='2025-03-25T00:00:00Z')
    assert cluster_fire_candidates(data,cfg)==legacy.cluster_fire_candidates(data,cfg)

def test_radius_boundary():
    cfg=config(); data=rows(3); d=math.degrees(5/EARTH_RADIUS_KM)
    for i,r in enumerate(data): r.update(latitude=0,longitude=[0,d*(1-1e-10),d*(1+1e-10)][i],timestamp_utc='2025-03-25T00:00:00Z')
    assert cluster_fire_candidates(data,cfg)==legacy.cluster_fire_candidates(data,cfg)

def test_full_event_payload(monkeypatch):
    cfg=config(); registry=read_json(ROOT/'contracts/schemas/table_contracts.json'); data=read_json(ROOT/'fixtures/curated/fire_hotspots_context.json')
    from datetime import date
    a=preview.build_preview(data,cfg,date(2024,11,1),registry,{})
    monkeypatch.setattr(preview,'cluster_fire_candidates',legacy.cluster_fire_candidates)
    assert a==preview.build_preview(data,cfg,date(2024,11,1),registry,{})

def test_large_input_replay():
    cfg=config(); data=rows(5434)
    a=cluster_fire_candidates(data,cfg); b=cluster_fire_candidates(data[::-1],cfg)
    assert a==b
    ids=[r['hotspot_id'] for c in a for r in c]; assert len(ids)==len(set(ids)) and len(ids)>0

def test_bounded_cap():
    assert config()['event_runtime']=={'max_rows_per_table':100000,'max_fire_candidates':10000}
