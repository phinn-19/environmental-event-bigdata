from datetime import date
import sqlite3
import pytest
from src.dashboard.services.bulk_preview import bounds, load_range
from scripts.bulk import n07_preview_archive as archive
from test_n07_preview_archive import example


def test_range_and_gap(example):
    db,make,save = example
    archive.ingest(db,save(make()))
    archive.ingest(db,save(make('2024-11-03',empty=True)))
    assert bounds(db)==(date(2024,11,1),date(2024,11,3))
    before=db.read_bytes()
    data=load_range(db,date(2024,11,1),date(2024,11,3))
    assert data['daily_event_records']==1 and data['processed_days']==2
    assert [r['event_count'] for r in data['calendar']]==[1,None,0]
    assert len(data['records'][0]['evidence'])==2
    assert db.read_bytes()==before


def test_revision(example):
    db,make,save=example
    archive.ingest(db,save(make()))
    archive.ingest(db,save(make(empty=True)),True)
    d=load_range(db,date(2024,11,1),date(2024,11,1))
    assert d['coverage'][0]['revision']==2 and d['daily_event_records']==0


def test_missing_does_not_create(example):
    db,_,_=example
    with pytest.raises(ValueError): bounds(db)
    assert not db.exists()


def test_corrupt_fails_closed(example):
    db,make,save=example
    archive.ingest(db,save(make()))
    with sqlite3.connect(db) as con: con.execute("UPDATE preview_revisions SET preview_sha='bad'")
    with pytest.raises(ValueError,match='integrity'): load_range(db,date(2024,11,1),date(2024,11,1))


@pytest.mark.parametrize('start,end',[(date(2024,11,2),date(2024,11,1)),(date(2024,1,1),date(2025,1,1))])
def test_range_limit(example,start,end):
    db,_,_=example
    with pytest.raises(ValueError,match='366'): load_range(db,start,end)
