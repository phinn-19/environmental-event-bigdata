from datetime import date
import pytest
from scripts.bulk import n07_backfill_multishard as m


def test_scope_and_boundary():
    days=m.select_days('2024-11-23','2024-11-30')
    assert len(days)==8
    assert [m.shard_for(d) for d in days]==['2024-11-23_5d']*5+['2024-11-28_5d']*3
    assert m.window('2024-11-28_5d')==(date(2024,11,28),date(2024,12,2))

@pytest.mark.parametrize('start,end',[('2024-11-22','2024-11-23'),('2024-11-30','2024-12-01'),('2024-11-30','2024-11-23')])
def test_bounds(start,end):
    with pytest.raises(ValueError): m.select_days(start,end)


def test_inventory_size():
    assert sum(n for shard in m.SHARDS for _,n in m.remote_for(shard).values())==168414


def test_partial_stage(tmp_path):
    (tmp_path/'2024-11-23_5d.csv').touch()
    with pytest.raises(ValueError): m.stage_download(tmp_path,'2024-11-23_5d')


def test_resume_all_done(monkeypatch,tmp_path):
    days=m.select_days('2024-11-23','2024-11-30')
    db=tmp_path/'n07-isolated-preview.sqlite3'; db.touch()
    monkeypatch.setattr(m.p,'load_metadata',lambda _: {})
    monkeypatch.setattr(m.archive,'catalog',lambda *args: {'days':[{'day_utc':d.isoformat()} for d in days]})
    def forbidden(*args): raise AssertionError('completed days should skip processing')
    monkeypatch.setattr(m.p,'read_aq_pack',forbidden)
    monkeypatch.setattr(m.s,'spark_session',forbidden)
    m.run(tmp_path/'meta',tmp_path,tmp_path,db,tmp_path,days)
