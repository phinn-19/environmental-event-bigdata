"""Read-only revision-aware snapshot catalog, not a deduplicated event archive.

Never aggregates overlapping windows; old snapshots are not independently attested.
"""
from datetime import date, timedelta
from pathlib import Path
import hashlib
import json
from src.common.validation import read_json, validate_events
from src.events.handoff import BATCH_ID


def catalog(events_dir, adapter_state_dir, start=None, end=None):
    events_dir, adapter_state_dir = Path(events_dir), Path(adapter_state_dir)
    cp_path, ledger_path = events_dir/'checkpoint.json', adapter_state_dir/'ledger.json'
    cp, ledger = read_json(cp_path), read_json(ledger_path)
    limit, width = cp['sequence'], ledger['window_days']
    if ledger.get('protocol') != 'hf_rolling_adapter_v1' or type(limit) is not int or limit<1 or type(width) is not int or width<1:
        raise ValueError('Invalid archive boundary')
    if start is not None and end is not None and start>end: raise ValueError('Invalid date range')
    records=[]; seen=set(); batches=set(); covered=set()
    for item in sorted(ledger['published_snapshots'], key=lambda x:x['sequence']):
        seq, batch = item['sequence'], item['batch_id']
        if type(seq) is not int or seq<1: raise ValueError('Invalid sequence')
        if seq>limit: continue
        if seq in seen or batch in batches or not isinstance(batch,str) or not BATCH_ID.fullmatch(batch): raise ValueError('Duplicate or invalid snapshot')
        seen.add(seq); batches.add(batch)
        days=[date.fromisoformat(x) for x in item['window_days_included']]
        if not days or len(days)>width or any(b-a!=timedelta(days=1) for a,b in zip(days,days[1:])): raise ValueError('Invalid snapshot window')
        if seq==limit and batch!=cp['batch_id']: raise ValueError('Checkpoint mismatch')
        if (start and days[-1]<start) or (end and days[0]>end):
            if seq!=limit: continue
        raw=(events_dir/'history'/batch/'events.json').read_bytes()
        digest=hashlib.sha256(raw).hexdigest(); rows=json.loads(raw); validate_events(rows)
        if seq==limit and (digest!=cp['events_sha256'] or len(rows)!=cp['event_count']): raise ValueError('Checkpoint archive mismatch')
        if (start and days[-1]<start) or (end and days[0]>end): continue
        prov_path=adapter_state_dir/'provenance'/f'{batch}.provenance.json'
        prov=read_json(prov_path) if prov_path.is_file() else None
        packages=None
        if prov is not None:
            if prov['batch_id']!=batch or prov['sequence']!=seq or prov['window_days_included']!=item['window_days_included'] or set(prov['packages'])!=set(item['window_days_included']): raise ValueError('Provenance scope mismatch')
            packages={d:{k:p.get(k) for k in ('run_id','package_digest','era5_region','revision','git_commit')} for d,p in prov['packages'].items()}
        records.append({'sequence':seq,'batch_id':batch,'days':item['window_days_included'],'event_count':len(rows),'sha256':digest,'integrity':'CHECKPOINT_VERIFIED' if seq==limit else 'COMPUTED_NOT_INDEPENDENTLY_ATTESTED','packages':packages})
        covered.update(d for d in days if (not start or d>=start) and (not end or d<=end))
    if limit not in seen: raise ValueError('Checkpoint absent from ledger')
    if read_json(cp_path)!=cp or read_json(ledger_path)!=ledger: raise ValueError('Archive changed during read; retry')
    return {'semantics':'SNAPSHOT_CATALOG_NOT_UNIQUE_EVENTS','window_days':width,'covered_days':[d.isoformat() for d in sorted(covered)],'snapshots':records}
