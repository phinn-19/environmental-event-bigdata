"""Metadata-only historical candidate plan. Never authorizes processing or publish."""
import argparse
import csv
import hashlib
import json
import re
from collections import defaultdict, Counter
from datetime import date, timedelta
from pathlib import Path

AQ = 'bulk/v1/data/raw/openaq_archive/yearly_packs_v1/'
FIRE = re.compile(r'bulk/v1/data/raw/nasa_firms/(viirs_sp_historical|viirs_sp_legacy_gapfill_2024_2025)/(VIIRS_(?:NOAA20|NOAA21|SNPP)_SP)/(\d{4})/(\d{4}-\d{2}-\d{2})_(\d+)d\.csv')
ERA = re.compile(r'experiments/(era5_(?:local_)?monthly_vn_bbox_v1)/verified/(\d{4}-\d{2})/era5_vn_bbox_\2\.grib')

def day_range(start, end):
    for i in range((end-start).days+1):
        yield start+timedelta(days=i)

def plan(path, start, end, max_days=3, max_mib=256):
    if end < start or (end-start).days > 3660 or not 1 <= max_days <= 31 or not 1 <= max_mib <= 1024:
        raise ValueError('Invalid bounded planning parameters')
    raw = Path(path).read_bytes()
    with Path(path).open(encoding='utf-8-sig', newline='') as f:
        rows = list(csv.DictReader(f))
    objects = {r['path']: int(r['bytes']) for r in rows}
    if len(objects)!=len(rows) or any(n<0 for n in objects.values()):
        raise ValueError('Duplicate paths or invalid sizes')
    fire, era = defaultdict(list), defaultdict(list)
    for key in objects:
        m = FIRE.fullmatch(key)
        if m:
            _, product, year, first, count = m.groups()
            first = date.fromisoformat(first); count = int(count)
            if first.year != int(year) or not 1 <= count <= 5:
                raise ValueError(f'Invalid FIRMS shard: {key}')
            audit = key[:-4]+'.audit.json'
            if audit in objects and objects[audit]>0 and objects[key]>0:
                for d in day_range(first, first+timedelta(days=count-1)):
                    fire[d].append((product, key, audit))
        m = ERA.fullmatch(key)
        if m:
            prefix, month = m.groups()
            state = f'experiments/{prefix}/state/{month}.json'
            manifest = key.rsplit('/',1)[0]+'/manifest.json'
            if objects[key]>0 and objects.get(state,0)>0:
                era[month].append((key,state,manifest if objects.get(manifest,0)>0 else None))
    decisions=[]; batches=[]; batch_days=[]; batch_keys=set()
    for d in day_range(start,end):
        aq_years = sorted({d.year,(d-timedelta(days=30)).year})
        aq_keys = [f'{AQ}year={y}/openaq_archive_{y}.tar' for y in aq_years]+[AQ+'openaq_archive_yearly_packs_manifest_v1.json']
        aq_ok=all(objects.get(k,0)>0 for k in aq_keys)
        firms=sorted(fire[d]); weather=sorted(era[d.isoformat()[:7]])
        preferred=[f for f in firms if f[0]=='VIIRS_NOAA20_SP']
        reasons=[]
        if not aq_ok: reasons.append('MISSING_AQ_YEAR_OR_INDEX')
        if not preferred: reasons.append('MISSING_NOAA20_SP_PAIR')
        if len(preferred)>1: reasons.append('AMBIGUOUS_NOAA20_SHARDS')
        if not weather: reasons.append('MISSING_ERA5_MONTH_OR_STATE')
        if len(weather)>1: reasons.append('AMBIGUOUS_ERA5_MONTH')
        keys=set(aq_keys) if aq_ok else set()
        if len(preferred)==1: keys.update(preferred[0][1:])
        if len(weather)==1: keys.update(x for x in weather[0] if x)
        total=sum(objects[k] for k in keys)
        if total>max_mib*1024**2: reasons.append('EXCEEDS_BATCH_BYTE_CAP')
        status='METADATA_CANDIDATE' if not reasons else 'NOT_SELECTED'
        decisions.append({'day_utc':d.isoformat(),'status':status,'reasons':reasons,'aq_years':aq_years,'firms_products':sorted({f[0] for f in firms}),'firms_pairs':len(firms),'era5_month_candidates':len(weather),'era5_stage_manifest_present':any(w[2] for w in weather),'candidate_bytes':total})
        if status=='METADATA_CANDIDATE':
            if batch_days and (len(batch_days)>=max_days or sum(objects[k] for k in batch_keys|keys)>max_mib*1024**2 or d!=date.fromisoformat(batch_days[-1])+timedelta(days=1)):
                batches.append({'days':batch_days,'objects':sorted(batch_keys),'bytes':sum(objects[k] for k in batch_keys)})
                batch_days=[];batch_keys=set()
            batch_days.append(d.isoformat());batch_keys.update(keys)
    if batch_days: batches.append({'days':batch_days,'objects':sorted(batch_keys),'bytes':sum(objects[k] for k in batch_keys)})
    return {'schema':'n07_bulk_metadata_plan_v1','inventory_sha256':hashlib.sha256(raw).hexdigest(),'inventory_objects':len(objects),'inventory_bytes':sum(objects.values()),'start':start.isoformat(),'end':end.isoformat(),'max_days':max_days,'max_mib':max_mib,'counts':dict(Counter(x['status'] for x in decisions)),'reason_counts':dict(Counter(r for x in decisions for r in x['reasons'])),'should_run':False,'limitations':['Filename/size evidence only; no content, actual day coverage, license, schema, checksums or canonical manifests verified','Local monthly ERA5 may lack stage manifest; state alone is not a publish authorization','AQ yearly tar schema and sensor metadata still need validation','No canonical daily availability, processed-package or rolling continuity check in this bulk candidate plan'], 'decisions':decisions,'candidate_batches':batches}

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('inventory',type=Path); p.add_argument('--start',type=date.fromisoformat,required=True); p.add_argument('--end',type=date.fromisoformat,required=True); p.add_argument('--max-days',type=int,default=3); p.add_argument('--max-mib',type=int,default=256); p.add_argument('--out',type=Path,required=True); a=p.parse_args()
    result=plan(a.inventory,a.start,a.end,a.max_days,a.max_mib)
    with a.out.open('x',encoding='utf-8') as f: json.dump(result,f,indent=2)
    print(json.dumps({k:v for k,v in result.items() if k not in ('decisions','candidate_batches')},indent=2))
