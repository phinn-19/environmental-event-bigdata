from datetime import date
import csv
import pytest
from scripts.bulk import n07_bulk_silver_preview as s
from scripts.bulk import n07_bulk_pilot as p
from test_n07_bulk_pilot import make_aq, make_firms


def row(dt, **kw):
    return dict(dict(location_id='1',sensors_id='2',datetime=dt,lat='21',lon='105',parameter='pm25',units='µg/m³',value='10'),**kw)


def test_profile_support_without_flags():
    q=s.AQProfile()
    for d in range(1,12):
        q.observe(row(f'2024-11-{d:02}T01:00:00Z'),date(2024,11,d))
    q.observe(row('2024-11-17T08:00:00+07:00'),p.DAY)
    r=q.report()
    assert r['lookback_day_support_diagnostic']=={'at_least_10_distinct_lookback_days':1}
    assert r['baseline_authorized'] is False and r['flags']=='UNKNOWN'


def test_profile_conflicts_and_invalids():
    q=s.AQProfile()
    dt='2024-11-17T01:00:00Z'
    for r in [row(dt),row(dt,value='20'),row(dt,value='nan'),row(dt,units='ppm'),row(dt,location_id='3')]: q.observe(r,p.DAY)
    result=q.report()
    assert result['conflicting_sensor_timestamp_keys']==1
    assert result['sensor_location_coordinate_variants']==1
    assert result['counts']['pm25_invalid_id_coordinate_or_value']==1
    assert result['counts']['pm25_noncanonical_unit']==1


def test_profile_does_not_count_duplicate_dates():
    q=s.AQProfile()
    for _ in range(20): q.observe(row('2024-11-16T01:00:00Z'),date(2024,11,16))
    q.observe(row('2024-11-17T01:00:00Z'),p.DAY)
    assert q.report()['lookback_day_support_diagnostic']=={'fewer_than_10_distinct_lookback_days':1}


def test_observer_verified_reader(tmp_path):
    path,doc=make_aq(tmp_path); seen=[]
    p.read_aq_pack(path,doc,observe=lambda row,day:seen.append(day))
    assert seen==[p.DAY,date(2024,11,15)]


def test_firms_slice(tmp_path):
    source,audit=make_firms(tmp_path); dest=tmp_path/'slice.csv'
    fields,n=s.slice_firms(source,dest,audit)
    assert n==1 and 'acq_date' in fields
    with dest.open() as f: assert list(csv.DictReader(f))[0]['acq_date']==p.DAY.isoformat()
    with pytest.raises(FileExistsError): s.slice_firms(source,dest,audit)


def test_firms_integrity_before_slice(tmp_path):
    source,audit=make_firms(tmp_path); dest=tmp_path/'slice.csv'; audit['sha256_local']='0'*64
    with pytest.raises(ValueError): s.slice_firms(source,dest,audit)
    assert not dest.exists()
