from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from app.features import WindowAggregator, parse_timestamp
from app.parser import LogParser


REPO_ROOT = Path(__file__).resolve().parent.parent


def test_parse_timestamp_hdfs_format():
    ts = parse_timestamp("081109 203615 148 INFO dfs.X: hello")
    assert ts == datetime(2008, 11, 9, 20, 36, 15)


def test_parse_timestamp_bad_prefix_is_none():
    assert parse_timestamp("garbage line") is None
    assert parse_timestamp("") is None


def test_window_emits_after_N_events_regardless_of_timestamps():
    agg = WindowAggregator(window_size=3, rare_threshold=2)
    t0 = datetime(2025, 1, 1, 0, 0, 0)

    # Deliberately silly timestamps: three events far apart in time still
    # emit exactly one window at N=3.
    assert agg.add(1, t0) == []
    assert agg.add(1, t0 + timedelta(days=5)) == []
    closed = agg.add(2, t0 + timedelta(days=10))
    assert len(closed) == 1

    w = closed[0]
    assert w.total_events == 3
    assert w.unique_templates == 2
    assert w.template_counts == {1: 2, 2: 1}
    # window_start = timestamp of the first event in the window.
    assert w.window_start == t0


def test_flush_emits_in_progress_partial_window():
    agg = WindowAggregator(window_size=10)
    t0 = datetime(2025, 1, 1, 0, 0, 0)
    agg.add(1, t0)
    agg.add(1, t0 + timedelta(seconds=1))

    closed = agg.flush()
    assert len(closed) == 1
    assert closed[0].total_events == 2
    # A second flush with nothing pending emits nothing.
    assert agg.flush() == []


def test_rare_events_reflect_global_history():
    agg = WindowAggregator(window_size=5, rare_threshold=5)
    t0 = datetime(2025, 1, 1, 0, 0, 0)

    # First 5 events, all template 1 → closes window 1. Template 1 now has
    # global count = 5, so from here on it is NOT rare.
    for i in range(5):
        agg.add(1, t0 + timedelta(seconds=i))

    # Next window: mix of template 1 (common) and template 99 (rare).
    agg.add(1, t0 + timedelta(seconds=10))
    agg.add(99, t0 + timedelta(seconds=11))
    agg.add(99, t0 + timedelta(seconds=12))
    agg.add(1, t0 + timedelta(seconds=13))
    closed = agg.add(1, t0 + timedelta(seconds=14))

    assert len(closed) == 1
    # 5 events: 3x template 1 (not rare), 2x template 99 (rare, global=2).
    assert closed[0].rare_events == 2


def test_to_vector_stays_in_unit_interval_when_saturated():
    agg = WindowAggregator(window_size=200)
    t0 = datetime(2025, 1, 1, 0, 0, 0)
    closed = []
    for i in range(200):
        closed.extend(agg.add(7, t0 + timedelta(milliseconds=i * 10)))
    closed.extend(agg.flush())
    v = closed[-1].to_vector()

    assert set(v.keys()) == {
        "total_events",
        "unique_templates",
        "rare_share",
        "new_template_share",
        "max_template_share",
    }
    for name, val in v.items():
        assert 0.0 <= val <= 1.0, f"{name}={val} outside [0,1]"
    # 200 events / cap 50 → clipped to 1.0; one template → 1.0.
    assert v["total_events"] == 1.0
    assert v["max_template_share"] == 1.0


def test_rare_and_new_flags_fire_on_hdfs_sample(tmp_persist):
    parser = LogParser(persistence_path=tmp_persist)
    agg = WindowAggregator(window_size=50, rare_threshold=5)
    lines = (REPO_ROOT / "data/HDFS_2k.log").read_text().splitlines()

    windows = []
    for line in lines:
        ts = parse_timestamp(line)
        if ts is None:
            continue
        parsed = parser.parse(line)
        windows.extend(agg.add(parsed["template_id"], ts))
    windows.extend(agg.flush())

    assert len(windows) > 0, "no windows emitted from HDFS_2k.log"
    assert any(w.rare_events > 0 for w in windows), (
        "no window ever contained a rare-template event on the HDFS sample"
    )
    assert any(w.new_templates > 0 for w in windows), (
        "no window ever saw a newly-mined template on the HDFS sample"
    )
