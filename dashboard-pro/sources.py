"""Local exploratory source views. No QC promotion, no network or archive writes."""
from collections import defaultdict
from datetime import date, datetime, timezone, timedelta
from pathlib import Path
from statistics import mean
import math
import hashlib
from threading import RLock
import calendar

class SourceViews:
    def __init__(self, archive, metadata, cache):
        self.a=archive; self.metadata=Path(metadata); self.cache=Path(cache)
        self.lock=RLock(); self.aqcache={}; self.weathercache={}
    def _manifest(self):
        from scripts.bulk import n07_bulk_pilot as p
        return p.load_metadata(self.metadata)['openaq_yearly_manifest.json']
    def _path(self,pack):
        remote=pack['remote_path']
        return self.cache/hashlib.sha256(remote.encode()).hexdigest()/Path(remote).name
    def inventory(self,q):
        if not self.metadata.is_file(): return {'status':'METADATA_MISSING','packs':[]}
        doc=self._manifest(); packs=[]
        for p in sorted(doc['packs'],key=lambda p:p['year']):
            path=self._path(p)
            ready=path.is_file() and path.stat().st_size==p['archive_bytes']
            packs.append(dict(year=p['year'],manifest_rows=p['row_count'],local=ready))
        return {'status':'LOCAL_CACHE_ONLY','packs':packs}
    def aq(self,q):
        from scripts.bulk import n07_bulk_pilot as p
        year=int(q['year']); doc=self._manifest(); pack,_=p.aq_index(doc,year); path=self._path(pack)
        if not path.is_file() or path.stat().st_size!=pack['archive_bytes']:
            return {'status':'PACK_NOT_CACHED','year':year}
        with self.lock:
            stat=path.stat(); key=(year,pack['sha256'],stat.st_size,stat.st_mtime_ns)
            if key in self.aqcache and q.get('verify')!='1': return self.aqcache[key]
            counts=defaultdict(lambda:[0,0,0]); sensors={}; groups={}; geo={}
            def observe(row,day):
                d=day.isoformat(); c=counts[d[:7]];c[0]+=1
                if row.get('parameter','').strip().lower()!='pm25':return
                c[1]+=1
                try:
                    sid=row['sensors_id'].strip(); loc=row['location_id'].strip()
                    lat,lon,val=map(float,(row['lat'],row['lon'],row['value']))
                    valid=(sid.isdecimal() and int(sid)>0 and loc.isdecimal() and int(loc)>0 and -90<=lat<=90 and -180<=lon<=180 and math.isfinite(val) and val>=0 and row['units']=='µg/m³')
                except (KeyError,TypeError,ValueError,OverflowError):valid=False
                if not valid:return
                c[2]+=1; sensors.setdefault(sid,set()).add(loc)
                # Raw row-weighted statistic, never hourly-normalized or QC certified.
                g=groups.setdefault((sid,loc,d),[0,0.,val,val]);g[0]+=1;g[1]+=val;g[2]=min(g[2],val);g[3]=max(g[3],val)
                # Preserve exact coordinate variants rather than moving a sensor to an invented mean location.
                h=geo.setdefault((d,sid,loc,lat,lon),[0,0.]);h[0]+=1;h[1]+=val
            result=p.read_aq_pack(path,doc,date(year,1,1),observe=observe)
            if result['status']!='VERIFIED_BYTES_AND_ROWS':raise ValueError('AQ timestamps not verified')
            after=path.stat()
            if (after.st_size,after.st_mtime_ns)!=(stat.st_size,stat.st_mtime_ns):raise ValueError('AQ pack changed')
            series=defaultdict(list)
            for (sid,loc,d),(n,total,lo,hi) in sorted(groups.items()):
                series[sid+':'+loc].append(dict(day=d,count=n,mean=round(total/n,3),min=lo,max=hi))
            out=dict(status='RAW_LOCAL_EXPLORATION',year=year,sha256=result['sha256'],pack_rows=result['rows'],members=result['members'],monthly=[dict(month=m,all_rows=c[0],pm25_rows=c[1],preliminary_rows=c[2]) for m,c in sorted(counts.items())],series=dict(series),sensors=[dict(key=k,sensor=k.split(':')[0],location=k.split(':')[1],days=len(v)) for k,v in sorted(series.items())],aq_status='NOT_EVALUATED',quality_flags='UNKNOWN',hourly_semantics='NOT_VALIDATED',license_review_required=True)
            map_days=defaultdict(list)
            for (d,sid,loc,lat,lon),(n,total) in sorted(geo.items()):
                map_days[d].append(dict(id=sid+':'+loc,latitude=lat,longitude=lon,count=n,mean_pm25=round(total/n,3)))
            out['_map_days']=dict(map_days)
            if len(self.aqcache)>=2:self.aqcache.clear()
            self.aqcache[key]=out;return out
    def weather(self,q):
        start=date.fromisoformat(q['month']+'-01');end=start.replace(day=calendar.monthrange(start.year,start.month)[1]); refs=self.a.bulk.revision_index(self.a.db,start,end)
        with self.lock:
            days=[]
            for ref in refs:
                if ref not in self.weathercache or q.get('verify')=='1':
                    p,_=self.a.bulk._read_revision(self.a.db,ref); rows=p['curated_evidence_rows']; grid={}; rainfall={}
                    for row in rows:
                        gid=row.get('weather_grid_id'); stamp=row.get('weather_timestamp_utc')
                        if not gid or not stamp:continue
                        key=(gid,stamp); val=tuple(row.get(k) for k in ('temperature_c','wind_u_ms','wind_v_ms'))
                        if key in grid and grid[key]!=val:raise ValueError('Inconsistent weather grid-hour evidence')
                        grid[key]=val
                        # Rain uses the detection-hour upper boundary, not the nearest
                        # instantaneous weather timestamp (see fire_hotspots_context.py).
                        detection=datetime.fromisoformat(row['timestamp_utc'].replace('Z','+00:00')).astimezone(timezone.utc)
                        rain_end=(detection.replace(minute=0,second=0,microsecond=0)+timedelta(hours=1)).isoformat()
                        rain_key=(gid,rain_end); rain_val=row.get('precipitation_mm_1h')
                        if rain_key in rainfall and rainfall[rain_key]!=rain_val:raise ValueError('Inconsistent rainfall interval evidence')
                        rainfall[rain_key]=rain_val
                    def finite(v):return isinstance(v,(int,float)) and math.isfinite(v)
                    def avg(a):return round(mean(a),3) if a else None
                    temps=[v[0] for v in grid.values() if finite(v[0])];wind=[math.hypot(v[1],v[2]) for v in grid.values() if finite(v[1]) and finite(v[2])]; rain=[v for v in rainfall.values() if finite(v)]
                    self.weathercache[ref]=dict(day=ref[0],event_count=len(p['events']),hotspot_rows=len(rows),grid_hours=len(grid),temperature_c=avg(temps),wind_speed_ms=avg(wind),precipitation_mm_1h=avg(rain),temperature_samples=len(temps),wind_samples=len(wind),rain_samples=len(rain))
                days.append(self.weathercache[ref])
            if len(self.weathercache)>3000:self.weathercache={r:self.weathercache[r] for r in refs}
        return dict(status='ARCHIVED_HOTSPOT_WEATHER_CONTEXT',month=q['month'],processed_days=len(days),expected_days=end.day,days=days)

    def aq_public(self,q):
        return {k:v for k,v in self.aq(q).items() if k!='_map_days'}

    def aq_points(self,q):
        day=date.fromisoformat(q['day']);r=self.aq({'year':str(day.year)})
        if r['status']!='RAW_LOCAL_EXPLORATION':return dict(status=r['status'],day=str(day),points=[])
        points=r['_map_days'].get(str(day),[])
        return dict(status='RAW_PM25_PRELIMINARY',day=str(day),points=points,sha256=r['sha256'],aq_status='NOT_EVALUATED')

    def weather_points(self,q):
        day=date.fromisoformat(q['day']);refs=self.a.bulk.revision_index(self.a.db,day,day)
        if not refs:return dict(status='DAY_NOT_PROCESSED',day=str(day),points=[])
        ref=refs[0]
        if q.get('sha') and ref[2]!=q['sha']:raise ValueError('Revision changed')
        payload,_=self.a.bulk._read_revision(self.a.db,ref)
        grids={}
        for row in payload['curated_evidence_rows']:
            gid=row.get('weather_grid_id');stamp=row.get('weather_timestamp_utc')
            if not gid or not stamp:continue
            fields=gid.split(':')
            if len(fields)!=6 or fields[:2]!=['era5','regular_ll']:raise ValueError('Unknown weather grid format')
            dy,dx,lat,lon=map(float,fields[2:])
            if not all(map(math.isfinite,(dy,dx,lat,lon))) or not (dy>0 and dx>0 and -90<=lat<=90 and -180<=lon<=180):raise ValueError('Invalid weather grid')
            g=grids.setdefault(gid,dict(latitude=lat,longitude=lon,hours={}))
            v=tuple(row.get(k) for k in ('temperature_c','wind_u_ms','wind_v_ms'))
            if stamp in g['hours'] and g['hours'][stamp]!=v:raise ValueError('Inconsistent weather grid-hour')
            g['hours'][stamp]=v
        points=[]
        for gid,g in sorted(grids.items()):
            h=g['hours'];temps=[v[0] for v in h.values() if isinstance(v[0],(int,float)) and math.isfinite(v[0])]
            winds=[math.hypot(v[1],v[2]) for v in h.values() if all(isinstance(x,(int,float)) and math.isfinite(x) for x in v[1:])]
            points.append(dict(id=gid,latitude=g['latitude'],longitude=g['longitude'],grid_hours=len(h),temperature_c=round(mean(temps),3) if temps else None,wind_speed_ms=round(mean(winds),3) if winds else None))
        return dict(status='MATCHED_ERA5_GRID_CONTEXT',day=str(day),sha=ref[2],points=points)
