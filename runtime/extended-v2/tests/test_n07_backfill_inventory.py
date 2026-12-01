import csv
from pathlib import Path
import pytest
from scripts.bulk import n07_backfill_inventory as m


def fixture_inventory(tmp_path):
    p=m.p
    f='bulk/v1/data/raw/nasa_firms/viirs_sp_legacy_gapfill_2024_2025/VIIRS_NOAA20_SP/2024/2024-11-28_5d.csv'
    objects={f:10,f[:-4]+'.audit.json':20,p.AQ_PREFIX+'year=2024/openaq_archive_2024.tar':30}
    for month in ('2024-11','2024-12'):
        objects[p.ERA_PREFIX+f'verified/{month}/era5_vn_bbox_{month}.grib']=40
        objects[p.ERA_PREFIX+f'state/{month}.json']=50
    path=tmp_path/'inventory.csv'
    with path.open('w') as out:
        w=csv.writer(out);w.writerow(['path','bytes']);w.writerows(objects.items())
    return path


def test_cross_month_dedup(tmp_path):
    d=m.plan(fixture_inventory(tmp_path),'2024-11-30','2024-12-03')
    assert [r['status'] for r in d['decisions']]==['METADATA_CANDIDATE']*3+['NOT_SELECTED']
    assert len(d['objects'])==7 and d['bytes']==240
    assert not d['processing_authorized'] and not d['publish_authorized']

@pytest.mark.parametrize('start,end',[('2023-12-01','2024-01-01'),('2024-01-01','2024-02-01'),('2024-12-03','2024-12-01')])
def test_bounds(tmp_path,start,end):
    with pytest.raises(ValueError): m.plan(fixture_inventory(tmp_path),start,end)


def test_excluded_day(tmp_path):
    d=m.plan(fixture_inventory(tmp_path),'2024-11-13','2024-11-13')
    assert d['decisions'][0]['reason']=='CANONICAL_DAY_EXCLUDED' and not d['objects']


def test_resume_no_spark(tmp_path,monkeypatch):
    d=m.plan(fixture_inventory(tmp_path),'2024-12-01','2024-12-02')
    db=tmp_path/'n07-isolated-preview.sqlite3';db.touch()
    monkeypatch.setattr(m.archive,'catalog',lambda *args:{'days':[{'day_utc':r['day_utc']} for r in d['decisions']]})
    def forbidden(*args): raise AssertionError('no work for committed days')
    monkeypatch.setattr(m.s,'spark_session',forbidden);monkeypatch.setattr(m.p,'load_metadata',forbidden)
    m.run(d,tmp_path,tmp_path,db,tmp_path)


def test_cache_paths(tmp_path):
    assert m.cached(tmp_path,'a/foo')!=m.cached(tmp_path,'b/foo')
    assert m.cached(tmp_path,'a/foo').is_relative_to(tmp_path)


def test_stage_reuses_verified_aq(tmp_path,monkeypatch,capsys):
    raw=tmp_path/'aq.tar';raw.write_bytes(b'abc')
    remote=m.p.AQ_PREFIX+'year=2024/openaq_archive_2024.tar'
    doc={'objects':{remote:3},'bytes':3}
    monkeypatch.setattr(m.p,'load_metadata',lambda _: {'openaq_yearly_manifest.json':{}})
    monkeypatch.setattr(m.p,'aq_index',lambda _,year: ({'sha256':m.p.sha(b'abc')},{} ) if year==2024 else pytest.fail('wrong year'))
    cache=tmp_path/'cache';m.stage(doc,cache,tmp_path/'meta',raw)
    assert m.cached(cache,remote).read_bytes()==b'abc'
    assert '"downloaded_bytes": 0' in capsys.readouterr().out
