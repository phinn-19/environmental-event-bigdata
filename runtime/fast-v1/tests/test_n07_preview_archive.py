import json
import sqlite3
from datetime import date
import pytest
from scripts.bulk import n07_preview_archive as a
from scripts.bulk.n07_fire_event_preview import build_preview
from src.common.validation import read_json, validate_config

@pytest.fixture
def example(tmp_path):
    cfg=validate_config(a.ROOT/'configs/project.yaml')
    registry=read_json(a.ROOT/'contracts/schemas/table_contracts.json')
    rows=read_json(a.ROOT/'fixtures/curated/fire_hotspots_context.json')
    def make(day='2024-11-01', empty=False, salt='a'):
        rs=[] if empty else [dict(r,timestamp_utc=r['timestamp_utc'].replace('2024-11-01',day)) for r in rows]
        raw={k:salt*64 for k in ('openaq','firms','era5')}; slices={k:salt*64 for k in ('firms','era5')}
        prov=dict(raw_sha256=raw,slice_sha256=slices,config_sha256=a.file_sha(a.ROOT/'configs/project.yaml'),table_contract_sha256=a.file_sha(a.ROOT/'contracts/schemas/table_contracts.json'),code_sha256={k:a.file_sha(a.ROOT/k) for k in a.CODE},region_id=cfg['integration']['region_id'],fire_rules=cfg['algorithms']['fire'],runtime_caps=cfg['event_runtime'],raw_provenance='RETROSPECTIVE_LOCAL_ONLY_NOT_PROVIDER_ATTESTED')
        p=build_preview(rs,cfg,date.fromisoformat(day),registry,prov)
        return dict(schema='n07_bulk_silver_preview_v1',status='ISOLATED_FIRE_EVENT_PREVIEW_PASS',active_stage='COMPLETE',processing_authorized=False,publish_authorized=False,curated_readback='PASS',day_utc=day,raw_sha256=raw,slice_sha256=slices,fire_context_curated={'context_rows':len(rs)},firms_silver={'silver_rows':len(rs)},event_preview=p)
    db=tmp_path/'n07-isolated-preview.sqlite3'; path=tmp_path/'report.json'
    def save(report):
        path.write_text(json.dumps(report)); return path
    return db,make,save


def test_commit_replay(example):
    db,make,save=example; p=save(make())
    assert a.ingest(db,p)['status']=='COMMITTED'
    assert a.ingest(db,p)['status']=='IDENTICAL_REPLAY'
    assert a.catalog(db,'2024-11-01','2024-11-01')['daily_event_records']==1


def test_gap_and_zero(example):
    db,make,save=example
    a.ingest(db,save(make('2024-11-03',empty=True)))
    a.ingest(db,save(make()))
    result=a.catalog(db,'2024-11-01','2024-11-03')
    assert [r['day_utc'] for r in result['days']]==['2024-11-01','2024-11-03']
    assert result['days'][1]['event_count']==0


def test_revision(example):
    db,make,save=example; first=make(); a.ingest(db,save(first))
    revised=make(salt='b')
    with pytest.raises(ValueError): a.ingest(db,save(revised))
    assert a.ingest(db,save(revised),True)['revision']==2
    assert a.ingest(db,save(first))['status']=='HISTORICAL_REVISION_REPLAY'
    assert a.catalog(db,'2024-11-01','2024-11-01')['days'][0]['revision']==2


@pytest.mark.parametrize('kind',['events','evidence','guard','source'])
def test_tamper(example,kind):
    db,make,save=example; r=make()
    if kind=='events': r['event_preview']['events']=[]
    elif kind=='evidence': r['event_preview']['curated_evidence_rows']=[]
    elif kind=='guard': r['publish_authorized']=True
    else: r['event_preview']['provenance']['code_sha256']={}
    with pytest.raises(ValueError): a.ingest(db,save(r))
    assert not db.exists()


def test_db_corruption(example):
    db,make,save=example; a.ingest(db,save(make()))
    with sqlite3.connect(db) as con: con.execute("UPDATE preview_revisions SET preview_sha='bad'")
    with pytest.raises(ValueError): a.catalog(db,'2024-11-01','2024-11-01')


def test_catalog_missing_db(example):
    db,_,_=example
    with pytest.raises(sqlite3.OperationalError): a.catalog(db,'2024-11-01','2024-11-01')
    assert not db.exists()


def test_batch_provenance(example):
    db,make,save=example; r=make()
    r['event_preview']['provenance']['code_sha256'][a.BATCH_CODE]=a.file_sha(a.ROOT/a.BATCH_CODE)
    assert a.ingest(db,save(r))['status']=='COMMITTED'
    r['event_preview']['provenance']['code_sha256'][a.BATCH_CODE]='0'*64
    with pytest.raises(ValueError): a.ingest(db,save(r))


def test_multi_shard_provenance(example):
    db,make,save=example; r=make()
    hashes=r['event_preview']['provenance']['code_sha256']
    hashes[a.BATCH_CODE]=a.file_sha(a.ROOT/a.BATCH_CODE)
    hashes[a.MULTI_SHARD_CODE]=a.file_sha(a.ROOT/a.MULTI_SHARD_CODE)
    assert a.ingest(db,save(r))['status']=='COMMITTED'
    assert a.ingest(db,save(r))['status']=='IDENTICAL_REPLAY'
    del hashes[a.BATCH_CODE]
    with pytest.raises(ValueError): a.ingest(db,save(r))


def test_inventory_provenance(example):
    db,make,save=example; r=make()
    hashes=r['event_preview']['provenance']['code_sha256']
    for name in (a.BATCH_CODE,a.INVENTORY_CODE): hashes[name]=a.file_sha(a.ROOT/name)
    assert a.ingest(db,save(r))['status']=='COMMITTED'
    hashes[a.INVENTORY_CODE]='0'*64
    with pytest.raises(ValueError): a.ingest(db,save(r))
