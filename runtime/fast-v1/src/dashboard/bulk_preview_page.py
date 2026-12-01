"""Separate Streamlit view; no production store, LLM or sync operations."""
from datetime import timedelta
import sqlite3
import pandas as pd

from src.dashboard.services.bulk_preview import bounds, load_range


def render_bulk_preview(st, db):
    st.title('Historical Bulk Preview · VN_BBOX')
    st.warning('Kho thử nghiệm độc lập FIRMS + ERA5. Không phải production. '
               'AQ chưa đánh giá; cụm độc lập từng ngày UTC, chưa hợp nhất xuyên ngày. '
               'Cụm điểm nóng không đồng nghĩa với vụ cháy đã xác nhận.')
    st.caption('SQLite chỉ đọc · revision mới nhất mỗi ngày · không gọi HF hoặc LLM')
    st.button('Làm mới kho preview', key='bulk_refresh')
    try:
        limits = bounds(db)
        if not limits:
            st.info('Chưa có ngày đã commit trong kho preview.')
            return
        first, last = limits
        start = st.date_input('Từ ngày UTC', max(first, last-timedelta(days=30)),
                              min_value=first, max_value=last, key='bulk_start')
        end = st.date_input('Đến ngày UTC', last, min_value=first, max_value=last, key='bulk_end')
        if not 0 <= (end-start).days < 366:
            st.warning('Chọn khoảng 1–366 ngày UTC hợp lệ.')
            return
        result = load_range(db, start, end)
    except (OSError, sqlite3.Error, ValueError, KeyError, TypeError, AttributeError):
        st.error('Không đọc được kho preview hoặc checksum/schema không nhất quán. Không hiển thị dữ liệu một phần.')
        return
    a,b,c = st.columns(3)
    a.metric('Ngày đã xử lý', result['processed_days'])
    b.metric('Bản ghi sự kiện theo ngày', result['daily_event_records'])
    c.metric('Ngày chưa xử lý', len(result['calendar'])-result['processed_days'])
    st.caption('Ngày chưa xử lý không phải 0 events. Số bản ghi chưa phải tổng unique events xuyên ngày.')
    st.dataframe(result['calendar'], hide_index=True)
    if result['coverage']:
        st.bar_chart(pd.DataFrame({'day_utc':[r['day_utc'] for r in result['coverage']],
                      'event_count':[r['event_count'] for r in result['coverage']]}),
                     x='day_utc', y='event_count')
    records = result['records']
    if not records:
        st.info('Không có sự kiện trong khoảng đã chọn.')
        return
    table = [dict(day_utc=r['day_utc'], event_id=r['event']['event_id'],
                  start_time_utc=r['event']['start_time_utc'],
                  latitude=r['event']['centroid_latitude'], longitude=r['event']['centroid_longitude'],
                  hotspot_count=r['event']['metrics']['hotspot_count'], max_frp_mw=r['event']['metrics']['max_frp_mw'])
             for r in records]
    st.subheader('Bản đồ centroid và danh sách sự kiện')
    st.map(pd.DataFrame(table), latitude='latitude', longitude='longitude', size=60)
    st.dataframe(table, hide_index=True)
    st.subheader('Chi tiết sự kiện & evidence')
    index = st.selectbox('Chọn bản ghi', range(len(records)),
                         format_func=lambda i: f"{records[i]['day_utc']} · {records[i]['event']['event_id']}",
                         key='bulk_event_picker')
    selected = records[index]
    st.json(selected['event'])
    st.dataframe(selected['evidence'], hide_index=True)
    with st.expander('Provenance và checksum'):
        st.json({k:selected[k] for k in ('day_utc','revision','preview_sha256','source_report_sha256','provenance')})
