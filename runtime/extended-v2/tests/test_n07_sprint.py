import csv
from datetime import date
import pytest
from scripts.bulk.n07_bulk_inventory_plan import plan, AQ
from src.events.archive_catalog import catalog
from test_daily_archive import setup_archive, event


def test_catalog_never_sums_rolling(tmp_path):
    a,b,c='2024-11-13','2024-11-14','2024-11-15'
    args=setup_archive(tmp_path,[([a],[event(a,'a')]),([a,b],[event(a,'a'),event(b,'b')]),([b,c],[event(c,'c')])],2,2)
    r=catalog(*args)
    assert r['covered_days']==[a,b]
    assert [s['event_count'] for s in r['snapshots']]==[1,2]
    assert 'event_count' not in r
    assert r['snapshots'][0]['integrity']=='COMPUTED_NOT_INDEPENDENTLY_ATTESTED'
    assert r['snapshots'][1]['integrity']=='CHECKPOINT_VERIFIED'
    assert catalog(*args,start=date.fromisoformat(b),end=date.fromisoformat(b))['covered_days']==[b]


def test_catalog_rejects_tampered_latest(tmp_path):
    a='2024-11-13'; args=setup_archive(tmp_path,[([a],[event(a,'a')])])
    (args[0]/'history/batch-1/events.json').write_text('[]')
    with pytest.raises(ValueError,match='Checkpoint archive mismatch'): catalog(*args)


def test_inventory_pairs_and_bounded_batches(tmp_path):
    f='bulk/v1/data/raw/nasa_firms/viirs_sp_historical/VIIRS_NOAA20_SP/2024/2024-11-13_5d'
    w='experiments/era5_local_monthly_vn_bbox_v1/'
    keys=[AQ+'year=2024/openaq_archive_2024.tar',AQ+'openaq_archive_yearly_packs_manifest_v1.json',f+'.csv',f+'.audit.json',w+'state/2024-11.json',w+'verified/2024-11/era5_vn_bbox_2024-11.grib']
    p=tmp_path/'i.csv'
    def write(keys):
        with p.open('w',newline='') as out:
            writer=csv.writer(out);writer.writerow(['path','bytes']);writer.writerows((k,10) for k in keys)
    write(keys)
    r=plan(p,date(2024,11,13),date(2024,11,18),2)
    assert r['counts']=={'METADATA_CANDIDATE':5,'NOT_SELECTED':1}
    assert [len(b['days']) for b in r['candidate_batches']]==[2,2,1]
    assert r['should_run'] is False
    assert not r['decisions'][0]['era5_stage_manifest_present']
    write([k for k in keys if not k.endswith('.audit.json')]); assert not plan(p,date(2024,11,13),date(2024,11,13))['candidate_batches']


def test_acceptance_probe_checks_digest_and_recent(tmp_path):
    import json
    import shutil
    from scripts.n07_verify_archive import check, EXPECTED
    a,b=EXPECTED
    ev,ad=setup_archive(tmp_path,[([a],[event(a,'a')]),([b],[event(b,'b')])])
    root=tmp_path/'data/operational_historical_2024'; root.mkdir(parents=True)
    ev.rename(root/'events'); ad.rename(root/'adapter_state')
    ev,ad=root/'events',root/'adapter_state'
    shutil.copyfile(ev/'history/batch-2/events.json',ev/'events.json')
    (ad/'provenance').mkdir()
    for seq,day in enumerate((a,b),1):
        batch=f'batch-{seq}'
        (ad/'provenance'/f'{batch}.provenance.json').write_text(json.dumps({'sequence':seq,'batch_id':batch,'window_days_included':[day],'packages':{day:{'run_id':EXPECTED[day],'era5_region':'VN_BBOX','package_digest':'expected'}}}))
    recent=tmp_path/'data/operational_recent_2026/events'; shutil.copytree(ev,recent)
    assert check(tmp_path,'expected')['status']=='PASS'
    assert check(tmp_path,'bad')['checks']['historical']['status']=='BLOCKED'
