"""Read-only acceptance probe for N07 10F.11A. Run from repository root with -m."""
import json
from pathlib import Path
from collections import Counter
from src.common.validation import read_json, validate_events
from src.dashboard.services.daily_archive import load_daily_archive
from src.events.handoff import sha

EXPECTED = {'2024-11-13': 'run_gha_46313084282_1', '2024-11-14': 'run_gha_46393392430_1'}

def check(root=Path('.'), artifact_digest=None):
    result = {'status': 'PASS', 'checks': {}, 'limitations': ['Historical older snapshots have no independent checkpoint checksum', 'UI filters require browser acceptance']}
    def section(name, fn):
        try:
            result['checks'][name] = fn()
        except (OSError, ValueError, KeyError, TypeError, AssertionError) as exc:
            result['status'] = 'PARTIAL_PASS_OR_BLOCKED'
            result['checks'][name] = {'status': 'BLOCKED', 'reason': str(exc)}
    def historical():
        base = root / 'data/operational_historical_2024'
        ev, ad = base/'events', base/'adapter_state'
        cp = read_json(ev/'checkpoint.json')
        ledger = read_json(ad/'ledger.json')
        archive = load_daily_archive(ev, ad)
        coverage = {x['day_utc']: x for x in archive['coverage']}
        days = {}
        for day, run in EXPECTED.items():
            if day not in coverage:
                raise ValueError(f'{day}: no committed daily snapshot')
            row = coverage[day]
            prov = read_json(ad/'provenance'/f"{row['batch_id']}.provenance.json")
            package = prov['packages'][day]
            if prov['sequence'] != row['sequence'] or prov['batch_id'] != row['batch_id'] or prov['window_days_included'] != [day]:
                raise ValueError(f'{day}: provenance scope mismatch')
            if package['run_id'] != run or package['era5_region'] != 'VN_BBOX':
                raise ValueError(f'{day}: unexpected package or region')
            if day == '2024-11-14' and artifact_digest and package['package_digest'] != artifact_digest:
                raise ValueError('14/11 package digest differs from supplied artifact')
            days[day] = dict(row, run_id=run, package_digest=package['package_digest'])
        if sha(ev/'events.json') != cp['events_sha256']:
            raise ValueError('Current historical events differ from checkpoint')
        if read_json(ev/'checkpoint.json') != cp or read_json(ad/'ledger.json') != ledger:
            raise ValueError('Sync changed during read; repeat probe')
        return {'status': 'PASS', 'days': days, 'two_day_event_count': sum(x['event_count'] for x in days.values()), 'archive_total': len(archive['events']), 'artifact_digest_checked': bool(artifact_digest)}
    def recent():
        ev = root/'data/operational_recent_2026/events'
        cp = read_json(ev/'checkpoint.json')
        rows = read_json(ev/'events.json')
        validate_events(rows)
        if sha(ev/'events.json') != cp['events_sha256'] or len(rows) != cp['event_count'] or read_json(ev/'checkpoint.json') != cp:
            raise ValueError('Recent checkpoint/count mismatch or concurrent sync; repeat probe')
        return {'status': 'PASS', 'event_count': len(rows), 'by_type': dict(Counter(x['event_type'] for x in rows)), 'sequence': cp['sequence']}
    section('historical', historical)
    section('recent', recent)
    return result

if __name__ == '__main__':
    import argparse
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--artifact-digest')
    args = p.parse_args()
    result = check(artifact_digest=args.artifact_digest)
    print(json.dumps(result, indent=2))
    raise SystemExit(0 if result['status'] == 'PASS' else 2)
