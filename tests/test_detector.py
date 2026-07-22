from __future__ import annotations

from datetime import datetime, timedelta

from app.detector import AnomalyDetector
from app.features import WindowAggregator, parse_timestamp
from app.parser import LogParser


def test_score_returns_float_and_warmup_flag():
    d = AnomalyDetector(warmup=3)
    for i in range(5):
        s, warm = d.score({"a": 0.1, "b": 0.1})
        assert isinstance(s, float)
        assert 0.0 <= s <= 1.0
    # First 3 samples are warmup, 4th and 5th are not.
    assert d.n_seen == 5


def test_warmup_flag_transitions_correctly():
    d = AnomalyDetector(warmup=2)
    _, w1 = d.score({"x": 0.0})
    _, w2 = d.score({"x": 0.0})
    _, w3 = d.score({"x": 0.0})
    assert w1 is True
    assert w2 is True
    assert w3 is False


def _run_pipeline(lines, warmup, tmp_persist, hst_window_size=25, event_window=5):
    parser = LogParser(persistence_path=tmp_persist)
    aggregator = WindowAggregator(window_size=event_window, rare_threshold=5)
    detector = AnomalyDetector(warmup=warmup, window_size=hst_window_size)
    scored: list[tuple[float, bool]] = []
    for line in lines:
        ts = parse_timestamp(line)
        if ts is None:
            continue
        parsed = parser.parse(line)
        for w in aggregator.add(parsed["template_id"], ts):
            scored.append(detector.score(w.to_vector()))
    for w in aggregator.flush():
        scored.append(detector.score(w.to_vector()))
    return scored


def test_detector_flags_injected_anomaly(tmp_persist):
    base_ts = datetime(2025, 1, 1, 0, 0, 0)
    benign_lines = [
        f"{base_ts + timedelta(seconds=i):%y%m%d %H%M%S} "
        f"148 INFO dfs.X: PacketResponder {i % 2} for block blk_{i} terminating"
        for i in range(300)
    ]

    injected_lines = [
        f"{base_ts + timedelta(seconds=500 + i):%y%m%d %H%M%S} 999 INFO dfs.X: "
        f"CRITICAL kernel panic module TEST_NOVEL_{i} 0xdeadbeef alpha omega gamma"
        for i in range(5)
    ]

    scored = _run_pipeline(
        benign_lines + injected_lines,
        warmup=15,
        tmp_persist=tmp_persist,
        event_window=5,
    )

    post_warmup = [s for s, warm in scored if not warm]
    assert len(post_warmup) >= 30, f"got only {len(post_warmup)} post-warmup windows"

    # Last emitted window is the injected one (5 novel-template events).
    injected_score = post_warmup[-1]
    benign_mean = sum(post_warmup[:-1]) / len(post_warmup[:-1])

    assert injected_score > benign_mean, (
        f"injected {injected_score:.3f} did not exceed benign mean {benign_mean:.3f}"
    )
    assert injected_score > 0.5, f"injected {injected_score:.3f} not above 0.5"
