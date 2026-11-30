from datetime import date
import sqlite3
import pytest
from scripts.bulk import n07_preview_archive as archive
from src.dashboard.services import bulk_preview as view
from test_n07_preview_archive import example


def seed(example):
    db, make, save = example
    archive.ingest(db, save(make()))
    archive.ingest(db, save(make('2024-12-01', empty=True)))
    return db, make, save


def test_overview_month_gaps_and_readonly(example):
    db, _, _ = seed(example)
    before = db.read_bytes()
    r = view.scan_overview(db,date(2024,11,1),date(2025,1,1))
    assert r['processed_days']==2 and r['daily_event_records']==1
    assert r['monthly']==[
        dict(month='2024-11',selected_days=30,processed_days=1,event_count=1),
        dict(month='2024-12',selected_days=31,processed_days=1,event_count=0),
        dict(month='2025-01',selected_days=1,processed_days=0,event_count=0)]
    assert r['calendar'][1]['event_count'] is None
    assert 'records' not in r and db.read_bytes()==before


def test_page_detail_and_limits(example):
    db,_,_=seed(example)
    ref=view.revision_index(db,date(2024,11,1),date(2024,11,1))[0]
    page=view.day_page(db,ref,size=1)
    assert page['event_count']==1 and page['pages']==1
    detail=view.event_detail(db,ref,page['events'][0]['event_id'])
    assert len(detail['evidence'])==2 and detail['preview_sha256']==ref[2]
    for kwargs in (dict(page=2),dict(size=101),dict(page=0)):
        with pytest.raises(ValueError): view.day_page(db,ref,**kwargs)
    with pytest.raises(ValueError): view.event_detail(db,ref,'missing')


def test_snapshot_survives_new_revision(example):
    db,make,save=seed(example)
    start=end=date(2024,11,1)
    old=view.revision_index(db,start,end)
    archive.ingest(db,save(make(empty=True)),True)
    assert view.scan_overview(db,start,end,refs=old)['daily_event_records']==1
    assert view.scan_overview(db,start,end)['daily_event_records']==0
    assert view.day_page(db,old[0])['event_count']==1


def test_cached_counts_only_revalidate_new_revision(example,monkeypatch):
    db,make,save=seed(example)
    start,end=date(2024,11,1),date(2024,12,31)
    r=view.scan_overview(db,start,end)
    archive.ingest(db,save(make('2024-12-02')))
    original=view._read_revision; calls=[]
    def tracked(db,ref):
        calls.append(ref[0]); return original(db,ref)
    monkeypatch.setattr(view,'_read_revision',tracked)
    q=view.scan_overview(db,start,end,verified=r['verified'])
    assert calls==['2024-12-02'] and q['daily_event_records']==2
    calls.clear(); view.scan_overview(db,start,end)
    assert len(calls)==3


def test_corruption_fails_closed_on_refresh_and_detail(example):
    db,_,_=seed(example)
    start=end=date(2024,11,1)
    ref=view.revision_index(db,start,end)[0]
    with sqlite3.connect(db) as con: con.execute("UPDATE preview_revisions SET payload='{}' WHERE day='2024-11-01'")
    with pytest.raises(ValueError,match='integrity'): view.scan_overview(db,start,end)
    with pytest.raises(ValueError,match='integrity'): view.day_page(db,ref)


def test_overview_multiple_years(example):
    db,_,_=seed(example)
    r=view.scan_overview(db,date(2021,1,1),date(2025,12,31))
    assert len(r['monthly'])==60 and len(r['calendar'])==1826 and r['processed_days']==2
    with pytest.raises(ValueError): view.revision_index(db,date(2021,1,1),date(2030,1,1))


def test_empty_processed_day(example):
    db,_,_=seed(example)
    ref=view.revision_index(db,date(2024,12,1),date(2024,12,1))[0]
    assert view.day_page(db,ref)==dict(events=[],event_count=0,pages=1)


def test_multiple_pages_have_no_duplicates(example):
    from scripts.bulk.n07_fire_event_preview import build_preview
    from src.common.validation import read_json, validate_config
    db,make,save=example
    report=make()
    p=report['event_preview']
    rows=[]
    for i in range(105):
        for j,row in enumerate(p['curated_evidence_rows']):
            rows.append(dict(row,hotspot_id=f'cluster-{i}-{j}',
                             latitude=10+(i//15)*0.1+j*0.0001,
                             longitude=105+(i%15)*0.1+j*0.0001))
    cfg=validate_config(archive.ROOT/'configs/project.yaml')
    registry=read_json(archive.ROOT/'contracts/schemas/table_contracts.json')
    report['event_preview']=build_preview(rows,cfg,date(2024,11,1),registry,p['provenance'])
    report['fire_context_curated']['context_rows']=len(rows)
    report['firms_silver']['silver_rows']=len(rows)
    archive.ingest(db,save(report))
    ref=view.revision_index(db,date(2024,11,1),date(2024,11,1))[0]
    a,b=view.day_page(db,ref,1),view.day_page(db,ref,2)
    assert a['pages']==2 and len(a['events'])==100 and len(b['events'])==5
    assert len({e['event_id'] for e in a['events']+b['events']})==105
