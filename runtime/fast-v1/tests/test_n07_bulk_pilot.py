import gzip
import hashlib
import io
import tarfile
from copy import deepcopy
from datetime import date

import pytest

from scripts.bulk import n07_bulk_pilot as p
from scripts.bulk.era5_monthly_bulk_staging import plan_month


def make_aq(tmp_path, raw=b'datetime,value\n2024-11-18T01:00:00+07:00,10\n2024-11-16T01:00:00+07:00,12\n', count=2, duplicate=False):
    payload=gzip.compress(raw); name='openaq_archive/source_files/location.csv.gz'
    path=tmp_path/'aq.tar'
    with tarfile.open(path,'w') as t:
        for _ in range(2 if duplicate else 1):
            info=tarfile.TarInfo(name); info.size=len(payload); t.addfile(info,io.BytesIO(payload))
    doc={'schema':'OPENAQ_ARCHIVE_RETROSPECTIVE_YEAR_PACKS_V1','target_private_bucket':p.BUCKET,
         'packs':[{'year':2024,'remote_path':p.AQ_PREFIX+'year=2024/openaq_archive_2024.tar','archive_bytes':path.stat().st_size,'sha256':p.sha(path.read_bytes()),'file_count':1,'row_count':count}],
         'members':[{'year':2024,'relative_path':name,'size_bytes':len(payload),'sha256':p.sha(payload),'row_count':count}]}
    return path,doc


def test_aq_utc_and_lookback(tmp_path):
    path,doc=make_aq(tmp_path); r=p.read_aq_pack(path,doc)
    assert r['target_rows_utc']==1 and r['lookback_rows_utc']==1 and r['lookback_days_with_rows']==1
    assert r['hourly_semantics']=='NOT_VALIDATED'


def test_aq_unknown_timestamp_column(tmp_path):
    path,doc=make_aq(tmp_path,b'other,value\nfoo,1\n',1)
    r=p.read_aq_pack(path,doc); assert r['status'].startswith('PARTIAL') and r['target_rows_utc'] is None


@pytest.mark.parametrize('issue',['member_sha','duplicate','count','naive','pack_sha'])
def test_aq_reject(tmp_path,issue):
    path,doc=make_aq(tmp_path,duplicate=issue=='duplicate',count=3 if issue=='count' else 2,
                     raw=b'datetime,value\n2024-11-17T00:00:00,10\n2024-11-17T01:00:00,12\n' if issue=='naive' else b'datetime,value\n2024-11-17T00:00:00Z,10\n2024-11-17T01:00:00Z,12\n')
    if issue=='member_sha': doc['members'][0]['sha256']='0'*64
    if issue=='pack_sha': doc['packs'][0]['sha256']='0'*64
    with pytest.raises(ValueError): p.read_aq_pack(path,doc)


def make_firms(tmp_path,time='0045',day='2024-11-17'):
    raw=('latitude,longitude,bright_ti4,scan,track,acq_date,acq_time,satellite,instrument,confidence,version,bright_ti5,frp,daynight\n'
         f'21,105,300,1,1,{day},{time},NOAA-20,VIIRS,n,2,290,3,D\n').encode()
    path=tmp_path/'firms.csv'; path.write_bytes(raw)
    audit={'audit_kind':'NASA_FIRMS_RETROSPECTIVE_LOCAL_INTEGRITY_V1','source_product':'VIIRS_NOAA20_SP','window_start':'2024-11-13','window_end_inclusive':'2024-11-17','size_bytes':len(raw),'sha256_local':p.sha(raw),'row_count_from_v2_audit':1,'provenance_level':'RETROSPECTIVE_LOCAL_ONLY_NOT_PROVIDER_ATTESTED'}
    return path,audit


def test_firms_daily(tmp_path):
    path,audit=make_firms(tmp_path); assert p.read_firms(path,audit)['target_rows_utc']==1


@pytest.mark.parametrize('time,day',[('2460','2024-11-17'),('0045','2024-11-18')])
def test_firms_reject(tmp_path,time,day):
    path,audit=make_firms(tmp_path,time,day)
    with pytest.raises(ValueError): p.read_firms(path,audit)


def make_state():
    state=plan_month('2024-11'); fields=state['expected_fields']
    return dict(state,status='AUDIT_PASS_LOCAL_STAGING_ONLY',audit_status='PASS',grid_dimensions='33x65',audited_grib_messages=fields,counted_grib_messages=fields,unique_date_hour_parameter=fields)


def test_era_state_excluded_and_scope():
    state=make_state(); assert p.check_era_state(state)['expected_fields']==3120
    with pytest.raises(ValueError): p.check_era_state(state,date(2024,11,15))
    state['request_sha256']='x'
    with pytest.raises(ValueError): p.check_era_state(state)


def test_era_structure_reject(tmp_path):
    path=tmp_path/'era.grib'; path.write_bytes(b'not a grib')
    state=make_state(); state.update(size_bytes=path.stat().st_size,sha256=p.sha(path.read_bytes()))
    with pytest.raises(RuntimeError): p.read_era(path,state)


def test_remote_size_guard():
    from types import SimpleNamespace
    objects={'aq.tar':('some/prefix/aq.tar',12)}
    def listing(*args,**kwargs):
        return [SimpleNamespace(type='file',path='some/prefix/aq.tar',size=12)]
    p.verify_remote_sizes(objects,listing,None)
    with pytest.raises(ValueError): p.verify_remote_sizes({'aq.tar':('some/prefix/aq.tar',13)},listing,None)
    with pytest.raises(ValueError): p.verify_remote_sizes(objects,lambda *a,**kw:[],None)
