"""Read-only view of the isolated historical FIRMS preview, never production."""
from datetime import date, timedelta
import hashlib
import json
from pathlib import Path
import sqlite3
from contextlib import closing

from src.common.validation import timestamp, validate_events

SEMANTICS = 'INDEPENDENT_UTC_DAY_NO_CROSS_DAY_RECONCILIATION'
DB_NAME = 'n07-isolated-preview.sqlite3'


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'),
                                     allow_nan=False).encode('utf-8')).hexdigest()


def connect_readonly(db):
    path = Path(db).resolve()
    if path.name != DB_NAME or not path.is_file():
        raise ValueError('Isolated preview archive missing or invalid path')
    return sqlite3.connect(path.as_uri()+'?mode=ro', uri=True, timeout=10)


def bounds(db):
    with closing(connect_readonly(db)) as con:
        first, last = con.execute('SELECT MIN(day), MAX(day) FROM preview_revisions').fetchone()
    return (date.fromisoformat(first), date.fromisoformat(last)) if first else None


def load_range(db, start, end):
    if type(start) is not date or type(end) is not date or not 0 <= (end-start).days < 366:
        raise ValueError('Select 1–366 UTC days')
    coverage, records = [], []
    with closing(connect_readonly(db)) as con:
        query = '''SELECT day, revision, preview_sha, report_sha, payload FROM preview_revisions p
                   WHERE day BETWEEN ? AND ? AND revision=(SELECT MAX(revision)
                   FROM preview_revisions WHERE day=p.day) ORDER BY day'''
        for day, revision, checksum, report_sha, payload in con.execute(query, (start.isoformat(), end.isoformat())):
            p = json.loads(payload)
            if (digest(p) != checksum or p['schema'] != 'n07_isolated_fire_events_v1'
                    or p['day_utc'] != day or p['semantics'] != SEMANTICS
                    or p['aq_status'] != 'NOT_EVALUATED'):
                raise ValueError('Archive payload integrity/scope mismatch')
            events = p['events']; rows = p['curated_evidence_rows']
            if (digest(events) != p['events_sha256_canonical_json']
                    or digest(rows) != p['curated_rows_sha256_canonical_json']
                    or p['counts']['event_count'] != len(events)):
                raise ValueError('Archive event/evidence digest mismatch')
            validate_events(events)
            lookup = {r['hotspot_id']: r for r in rows}
            if len(lookup) != len(rows):
                raise ValueError('Duplicate evidence rows')
            seen = set()
            for event in events:
                ids = event['evidence_ids']
                if (event['event_type'] != 'FIRE_HOTSPOT_CLUSTER' or event['region_id'] != 'VN_BBOX'
                        or timestamp(event['start_time_utc']).date().isoformat() != day
                        or timestamp(event['end_time_utc']) > timestamp((date.fromisoformat(day)+timedelta(days=1)).isoformat()+'T00:00:00Z')
                        or len(set(ids)) != len(ids) or len(ids) != event['metrics']['hotspot_count']
                        or seen.intersection(ids) or not set(ids) <= lookup.keys()):
                    raise ValueError('Archive event/evidence scope mismatch')
                seen.update(ids)
                records.append({'day_utc':day, 'revision':revision, 'event':event,
                                'evidence':[lookup[i] for i in ids], 'provenance':p['provenance'],
                                'preview_sha256':checksum, 'source_report_sha256':report_sha})
            coverage.append({'day_utc':day, 'revision':revision, 'event_count':len(events),
                             'preview_sha256':checksum, 'source_report_sha256':report_sha})
    present = {r['day_utc']: r for r in coverage}
    calendar = []
    for i in range((end-start).days+1):
        day = (start+timedelta(days=i)).isoformat()
        calendar.append({'day_utc':day, 'status':'PROCESSED' if day in present else 'NOT_PROCESSED',
                         'event_count':present[day]['event_count'] if day in present else None})
    return {'coverage':coverage, 'records':records, 'calendar':calendar,
            'processed_days':len(coverage), 'daily_event_records':len(records)}
