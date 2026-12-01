from pathlib import Path
from datetime import date
import csv,json,hashlib
import pytest
from scripts.bulk import n07_backfill_inventory as m
from scripts.bulk import n07_bulk_pilot as p

def test_cloud_plan(tmp_path):
    f='bulk/v1/data/raw/nasa_firms/viirs_sp_historical/VIIRS_NOAA20_SP/2023/2023-06-01_5d.csv'
    e='experiments/era5_monthly_vn_bbox_v1/'
    objects={f:10,f[:-4]+'.audit.json':20,p.AQ_PREFIX+'year=2023/openaq_archive_2023.tar':30,e+'verified/2023-06/era5_vn_bbox_2023-06.grib':40,e+'state/2023-06.json':50,e+'verified/2023-06/manifest.json':60}
    inv=tmp_path/'inventory.csv'
    with inv.open('w') as out:
        w=csv.writer(out); w.writerow(['path','bytes']);w.writerows(objects.items())
    doc=m.plan(inv,'2023-06-01','2023-06-05')
    assert all(r['status']=='METADATA_CANDIDATE' for r in doc['decisions']) and doc['bytes']==210
    assert all('era_manifest' in r['objects'] for r in doc['decisions'])
    del objects[e+'verified/2023-06/manifest.json']
    with inv.open('w') as out:
        w=csv.writer(out); w.writerow(['path','bytes']);w.writerows(objects.items())
    assert all(r['status']=='NOT_SELECTED' for r in m.plan(inv,'2023-06-01','2023-06-05')['decisions'])

def test_original_audit(tmp_path):
    day=date(2023,6,1); name='2023-06-01_5d.csv'; f=tmp_path/name; a=tmp_path/'audit.json'
    cols='latitude,longitude,bright_ti4,scan,track,acq_date,acq_time,satellite,instrument,confidence,version,bright_ti5,frp,daynight\n'
    f.write_text(cols+'21,105,300,1,1,2023-06-01,0100,NOAA-20,VIIRS,n,2.0,290,3,D\n')
    audit=dict(source_system='NASA FIRMS area API',dataset='VIIRS_NOAA20_SP',source='VIIRS_NOAA20_SP',start='2023-06-01',end='2023-06-05',days=5,bbox_wsen='102,8,110,24',sha256=p.sha(f.read_bytes()),size_bytes=f.stat().st_size,row_count=1)
    a.write_text(json.dumps(audit)); remote='bulk/v1/data/raw/nasa_firms/viirs_sp_historical/VIIRS_NOAA20_SP/2023/'+name
    derived,counts=m.verify_firms(f,a,remote,day)
    assert counts['daily_counts']=={'2023-06-01':1} and derived['sha256_local']==audit['sha256']
    f.write_text(f.read_text()+'\n')
    with pytest.raises(ValueError):m.verify_firms(f,a,remote,day)

def test_cloud_state_manifest():
    day=date(2023,6,1); state=p.plan_month('2023-06'); n=state['expected_fields']
    state.update(status='PASS',audit_status='PASS',size_bytes=1,sha256='a'*64,request_id='12345678-1234-1234-1234-123456789abc',audited_grib_messages=n,counted_grib_messages=n,unique_date_hour_parameter=n,grid_dimensions='33x65')
    mf={k:state[k] for k in ('month','dataset','expected_fields','audit_status','request_id','request_sha256','size_bytes','sha256')}
    mf.update(bbox_nwse=[24,102,8,110],data_format='grib',cloud_prefix='experiments/era5_monthly_vn_bbox_v1',variable=state['request']['variable'],audit_method='ecCodes date/hour/parameter/grid + SHA-256')
    assert p.check_era_state(state,day,cloud_manifest=mf)['expected_fields']==n
    with pytest.raises(ValueError):p.check_era_state(state,day)
    mf['sha256']='b'*64
    with pytest.raises(ValueError):p.check_era_state(state,day,cloud_manifest=mf)
