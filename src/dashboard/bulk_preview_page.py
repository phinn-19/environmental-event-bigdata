"""Scalable read-only historical view, independent of production and backfill."""
from datetime import date, timedelta
from pathlib import Path
import sqlite3
import pandas as pd

from src.dashboard.services.bulk_preview import (
    bounds, revision_index, scan_overview, day_page, event_detail, PAGE_SIZE,
)

ERRORS = (OSError, sqlite3.Error, ValueError, KeyError, TypeError, AttributeError)


def render_bulk_preview(st, db):
    st.title('Historical Bulk Preview · VN_BBOX')
    st.warning('Kho thử nghiệm FIRMS + ERA5, không phải production. AQ chưa đánh giá. '
               'Cụm điểm nóng độc lập từng ngày UTC, chưa hợp nhất xuyên ngày, không phải vụ cháy đã xác nhận.')
    st.caption('SQLite chỉ đọc · revision mới nhất tại thời điểm truy vấn · không gọi HF hoặc LLM')
    refresh = st.button('Làm mới kho preview', key='bulk_refresh')
    try:
        limits = bounds(db)
        if not limits:
            st.info('Chưa có ngày đã commit trong kho preview.')
            return
        first, last = limits
        st.caption(f'Kho đã commit từ {first} đến {last} (UTC); có thể có ngày thiếu ở giữa.')
        mode = st.radio('Phạm vi thống kê', ['Toàn bộ archive', '31 ngày gần nhất', 'Tùy chọn'],
                        horizontal=True, key='bulk_scope_v2')
        if mode == 'Toàn bộ archive':
            start, end = first, last
        elif mode == '31 ngày gần nhất':
            start, end = max(first, last-timedelta(days=30)), last
        else:
            start = st.date_input('Từ ngày UTC', max(first,last-timedelta(days=30)),
                                  min_value=first,max_value=last,key='bulk_start_v2')
            end = st.date_input('Đến ngày UTC', last,min_value=first,max_value=last,key='bulk_end_v2')
        refs = revision_index(db, start, end)
        cache_key = 'n07_verified_overview_v2'
        previous = st.session_state.get(cache_key, {})
        path = str(Path(db).resolve())
        verified = previous.get('counts', {}) if not refresh and previous.get('db') == path else {}
        with st.spinner('Đọc thống kê và xác minh các ngày mới...'):
            result = scan_overview(db, start, end, refs=refs, verified=verified)
        # Only compact counts, not payload/evidence, are cached; refresh rechecks all.
        st.session_state[cache_key] = dict(db=path, counts=result['verified'])
    except ERRORS:
        st.session_state.pop('n07_verified_overview_v2', None)
        st.error('Không đọc được kho preview hoặc checksum/schema không nhất quán. Hãy làm mới.')
        return
    a,b,c = st.columns(3)
    a.metric('Ngày đã xử lý', result['processed_days'])
    b.metric('Bản ghi sự kiện theo ngày', f"{result['daily_event_records']:,}")
    c.metric('Ngày chưa xử lý', len(result['calendar'])-result['processed_days'])
    st.caption('Ngày chưa xử lý không phải 0 events. Thống kê theo revision đã xác minh trong session; Làm mới kiểm tra lại toàn bộ khoảng chọn.')
    st.subheader('Thống kê theo tháng')
    monthly = pd.DataFrame(result['monthly'])
    monthly['missing_days'] = monthly['selected_days']-monthly['processed_days']
    st.dataframe(monthly, hide_index=True)
    # Months without any processed day appear as gaps rather than fabricated zeros.
    chart = monthly.copy()
    chart.loc[chart['processed_days']==0, 'event_count'] = float('nan')
    st.bar_chart(chart, x='month', y='event_count')
    with st.expander('Coverage từng ngày'):
        st.dataframe(result['calendar'], hide_index=True)
    if not result['coverage'] or not result['daily_event_records']:
        st.info('Không có sự kiện trong khoảng đã chọn.')
        return
    st.subheader('Bản đồ và danh sách sự kiện theo ngày')
    days = [r['day_utc'] for r in result['coverage']]
    # Keys include scope/day/revision so stale page or event selection cannot cross revisions.
    selected = st.selectbox('Ngày đã xử lý (UTC)', days, index=len(days)-1,
                            key=f'bulk_day_v2_{start}_{end}')
    ref = next(r for r in refs if r[0]==selected)
    meta = next(r for r in result['coverage'] if r['day_utc']==selected)
    try:
        if not meta['event_count']:
            st.info('Ngày đã xử lý, không có sự kiện.')
            return
        pages = (meta['event_count']+PAGE_SIZE-1)//PAGE_SIZE
        page = st.selectbox('Trang sự kiện', list(range(1,pages+1)),
                            key=f'bulk_page_v2_{selected}_{ref[2]}')
        subset = day_page(db, ref, page)
        if subset['event_count'] != meta['event_count']:
            raise ValueError('Overview count mismatch')
        events = subset['events']
        table = [dict(event_id=e['event_id'], start_time_utc=e['start_time_utc'],
                      severity=e['severity'], latitude=e['centroid_latitude'], longitude=e['centroid_longitude'],
                      hotspot_count=e['metrics']['hotspot_count'], max_frp_mw=e['metrics']['max_frp_mw']) for e in events]
        st.caption(f'Ngày {selected}: {subset["event_count"]:,} bản ghi · trang {page}/{pages} · bản đồ chỉ hiển thị {len(events)} centroid trên trang này.')
        st.map(pd.DataFrame(table), latitude='latitude',longitude='longitude',size=60)
        st.dataframe(table, hide_index=True)
        st.subheader('Chi tiết sự kiện & evidence')
        ids = [e['event_id'] for e in events]
        event_id = st.selectbox('Chọn bản ghi',ids,key=f'bulk_event_v2_{selected}_{ref[2]}_{page}')
        detail = event_detail(db, ref, event_id)
        event = detail['event']; metrics = event['metrics']
        x,y,z = st.columns(3)
        x.metric('Hotspots trong cụm', metrics['hotspot_count'])
        y.metric('FRP tối đa (MW)', metrics['max_frp_mw'] if metrics['max_frp_mw'] is not None else 'Chưa có')
        z.metric('Severity', event['severity'])
        st.write('Bắt đầu UTC:', event['start_time_utc'], '· Kết thúc UTC:', event['end_time_utc'])
        st.write('Weather context:', event['weather_context'])
        st.dataframe(detail['evidence'],hide_index=True)
        with st.expander('Event JSON, provenance và checksum'):
            st.json(event)
            st.json({k:detail[k] for k in ('day_utc','revision','preview_sha256','source_report_sha256','provenance')})
    except ERRORS:
        st.session_state.pop('n07_verified_overview_v2',None)
        st.error('Không xác minh được revision chi tiết. Hãy làm mới kho preview.')
