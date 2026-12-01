from datetime import date
import pytest
from scripts.bulk import n07_backfill_batch as b, n07_preview_archive as a


def test_bounds():
    assert b.select_days('2024-11-18','2024-11-20') == [date(2024,11,d) for d in (18,19,20)]

@pytest.mark.parametrize('start,end',[('2024-11-17','2024-11-18'),('2024-11-18','2024-11-22'),('2024-11-20','2024-11-19'),('2024-11-22','2024-11-23')])
def test_reject_scope(start,end):
    with pytest.raises(ValueError): b.select_days(start,end)


def test_slice(tmp_path):
    src=tmp_path/'input.csv'; src.write_text('acq_date,frp\n2024-11-18,1\n2024-11-19,2\n2024-11-18,3\n')
    out=tmp_path/'out.csv'
    assert b.slice_firms(src,out,date(2024,11,18),2)==(('acq_date','frp'),2)
    assert '2024-11-19' not in out.read_text()
    with pytest.raises(ValueError): b.slice_firms(src,tmp_path/'empty.csv',date(2024,11,20),0)


def test_partial_stage(tmp_path):
    (tmp_path/f'{b.SHARD}.csv').touch()
    with pytest.raises(ValueError): b.stage_download(tmp_path)
