import hashlib
import json
import pytest
from src.dashboard.services.daily_archive import load_daily_archive


def event(day, ident):
    return dict(event_id=ident, event_type="FIRE_HOTSPOT_CLUSTER", region_id="VN_BBOX",
                start_time_utc=day+"T06:00:00Z", end_time_utc=day+"T07:00:00Z",
                centroid_latitude=21, centroid_longitude=105, severity="undetermined",
                algorithm_version="st_dbscan_v1", metrics=dict(hotspot_count=2,
                max_frp_mw=2, sum_frp_mw=3, satellites=["N20"]),
                weather_context=None, evidence_ids=[ident+"a", ident+"b"])


def setup_archive(tmp_path, snapshots, committed=None, window=1):
    store = tmp_path / "events"
    adapter = tmp_path / "adapter"
    adapter.mkdir()
    records = []
    committed = committed or len(snapshots)
    for seq, (days, rows) in enumerate(snapshots, 1):
        batch = f"batch-{seq}"
        records.append(dict(sequence=seq, batch_id=batch, window_days_included=days))
        p = store / "history" / batch / "events.json"
        p.parent.mkdir(parents=True)
        raw = json.dumps(rows).encode()
        p.write_bytes(raw)
        if seq == committed:
            (store / "checkpoint.json").write_text(json.dumps(dict(sequence=seq, batch_id=batch,
                event_count=len(rows), events_sha256=hashlib.sha256(raw).hexdigest())))
    (adapter / "ledger.json").write_text(json.dumps(dict(protocol="hf_rolling_adapter_v1",
        window_days=window, published_snapshots=records)))
    return store, adapter


def test_two_days_and_pending(tmp_path):
    a,b,c = "2024-11-13","2024-11-14","2024-11-15"
    args=setup_archive(tmp_path,[([a],[event(a,"a")]),([b],[event(b,"b")]),([c],[event(c,"c")])],2)
    result=load_daily_archive(*args)
    assert [e["event_id"] for e in result["events"]]==["a","b"]
    assert [x["day_utc"] for x in result["coverage"]]==[a,b]


def test_revision_empty_and_gap(tmp_path):
    a,b="2024-11-13","2024-11-15"
    args=setup_archive(tmp_path,[([a],[event(a,"old")]),([b],[event(b,"new")]),([a],[])])
    result=load_daily_archive(*args)
    assert [e["event_id"] for e in result["events"]]==["new"]
    assert [(x["day_utc"],x["event_count"]) for x in result["coverage"]]==[(a,0),(b,1)]


def test_reject_rolling(tmp_path):
    a,b="2024-11-13","2024-11-14"
    args=setup_archive(tmp_path,[([a,b],[event(a,"a")])],window=2)
    with pytest.raises(ValueError): load_daily_archive(*args)


def test_reject_corrupt_latest(tmp_path):
    a="2024-11-13"
    args=setup_archive(tmp_path,[([a],[event(a,"a")])])
    (args[0]/"history/batch-1/events.json").write_text("[]")
    with pytest.raises(ValueError,match="checksum"): load_daily_archive(*args)


def test_reject_missing_prior(tmp_path):
    a,b="2024-11-13","2024-11-14"
    args=setup_archive(tmp_path,[([a],[event(a,"a")]),([b],[event(b,"b")])])
    (args[0]/"history/batch-1/events.json").unlink()
    with pytest.raises(FileNotFoundError): load_daily_archive(*args)


def test_reject_wrong_day(tmp_path):
    a,b="2024-11-13","2024-11-14"
    args=setup_archive(tmp_path,[([a],[event(b,"b")])])
    with pytest.raises(ValueError,match="scope"): load_daily_archive(*args)


def test_reject_overlap(tmp_path):
    a,b="2024-11-13","2024-11-14"
    args=setup_archive(tmp_path,[([a],[event(a,"a")]),([b],[event(b,"a")])])
    with pytest.raises(ValueError,match="overlap"): load_daily_archive(*args)
