import os, hashlib, shutil
from pathlib import Path
from unittest.mock import patch
from server import init
from sources import SourceViews

REPO=os.environ.get('N07_TEST_REPO','/tmp/n07pro-full')
DB=os.environ.get('N07_TEST_DB','/tmp/n07-maptest-db/n07-isolated-preview.sqlite3')
META=os.environ.get('N07_TEST_METADATA','/mnt/data/N07-bulk-metadata-extra-20261130-185113.zip')
CACHE=os.environ.get('N07_TEST_CACHE','/tmp/n07-refine-aq-cache')

def source(): return SourceViews(init(REPO,DB),META,CACHE)

def test_actual_aq_pack_and_summary():
    s=source();r=s.aq({'year':'2024'});assert r['status']=='RAW_LOCAL_EXPLORATION';assert r['pack_rows']==393397 and r['members']==5370;assert sum(m['all_rows'] for m in r['monthly'])==r['pack_rows'];assert sum(m['pm25_rows'] for m in r['monthly'])==107090;assert sum(m['preliminary_rows'] for m in r['monthly'])==98702;assert sum(x['count'] for vals in r['series'].values() for x in vals)==98702;assert r['aq_status']=='NOT_EVALUATED' and r['quality_flags']=='UNKNOWN';assert s.aq({'year':'2024'}) is r

def test_missing_pack_not_zero():
    s=source();assert s.aq({'year':'2025'})['status']=='PACK_NOT_CACHED'

def test_actual_weather_rain_timestamp_distinction():
    s=source();r=s.weather({'month':'2025-12'});assert len(r['days'])==31 and r['days'][-1]['grid_hours']==373;assert r['days'][-1]['rain_samples']==375;assert r['days'][-1]['hotspot_rows']==850;assert r['days'][-1]['temperature_c']==25.103

def test_weather_gap_and_cache():
    s=source();r=s.weather({'month':'2023-06'});assert r['days']==[] and r['processed_days']==0 and r['expected_days']==30
    r=s.weather({'month':'2024-11'});assert r['processed_days']==14 and r['days'][0]['day']=='2024-11-17'
    with patch.object(s.a.bulk,'_read_revision',side_effect=AssertionError('cache missed')):assert s.weather({'month':'2024-11'})==r

def test_corrupt_aq_rejected(tmp_path):
    s=source();from scripts.bulk import n07_bulk_pilot as p
    pack,_=p.aq_index(s._manifest(),2024);original=s._path(pack);s.cache=tmp_path;dest=s._path(pack);dest.parent.mkdir(parents=True);shutil.copyfile(original,dest)
    with dest.open('r+b') as f:f.seek(123);b=f.read(1);f.seek(123);f.write(bytes([b[0]^1]))
    try:s.aq({'year':'2024'});assert False
    except p.PilotError as e:assert 'SHA256' in str(e)

def test_actual_map_layers():
    s=source();a=s.aq_points({'day':'2024-11-17'});assert a['status']=='RAW_PM25_PRELIMINARY' and a['points'];assert a['aq_status']=='NOT_EVALUATED';assert sum(p['count'] for p in a['points'])==sum(row['count'] for days in s.aq({'year':'2024'})['series'].values() for row in days if row['day']=='2024-11-17');assert all(-90<=p['latitude']<=90 and -180<=p['longitude']<=180 for p in a['points']);assert '_map_days' not in s.aq_public({'year':'2024'});assert s.aq_points({'day':'2025-12-31'})['status']=='PACK_NOT_CACHED'
    ref=s.a.ref({'day':'2025-12-31'});w=s.weather_points({'day':ref[0],'sha':ref[2]});assert w['status']=='MATCHED_ERA5_GRID_CONTEXT';assert sum(p['grid_hours'] for p in w['points'])==373;assert all(p['latitude']==float(p['id'].split(':')[-2]) and p['longitude']==float(p['id'].split(':')[-1]) for p in w['points']);assert s.weather_points({'day':'2023-06-01'})['status']=='DAY_NOT_PROCESSED'
