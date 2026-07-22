from __future__ import annotations

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from app.detector import AnomalyDetector
from app.features import WindowAggregator, parse_timestamp
from app.parser import LogParser


def main(log_path: str = "data/HDFS_2k.log", passes: int = 5) -> None:
    parser = LogParser(persistence_path="data/drain3_state.bin")
    aggregator = WindowAggregator()
    detector = AnomalyDetector()

    scored: list[tuple[float, bool, object]] = []
    skipped = 0
    lines = Path(log_path).read_text().splitlines()

    for _ in range(passes):
        for line in lines:
            ts = parse_timestamp(line)
            if ts is None:
                skipped += 1
                continue
            parsed = parser.parse(line)
            for window in aggregator.add(parsed["template_id"], ts):
                score, warm = detector.score(window.to_vector())
                scored.append((score, warm, window))

    for window in aggregator.flush():
        score, warm = detector.score(window.to_vector())
        scored.append((score, warm, window))

    parser.save()
    templates = parser.templates

    post_warmup = [t for t in scored if not t[1]]
    print(f"Templates learned: {len(templates)}")
    print(f"Passes:            {passes}")
    print(f"Windows scored:    {len(scored)} total, {len(post_warmup)} post-warmup")
    print(f"Lines skipped:     {skipped}\n")

    post_warmup.sort(key=lambda t: t[0], reverse=True)

    header = (
        f"{'score':>7}  {'window_start':<19}  "
        f"{'evts':>4}  {'uniq':>4}  {'rare':>4}  {'new':>3}  top_template"
    )
    print(header)
    print("-" * len(header))
    for score, _warm, w in post_warmup[:15]:
        top_tid = max(w.template_counts, key=w.template_counts.get) if w.template_counts else None
        tmpl = (templates.get(top_tid, "?") if top_tid is not None else "?")[:70]
        print(
            f"{score:7.4f}  {w.window_start.isoformat()}  "
            f"{w.total_events:4d}  {w.unique_templates:4d}  "
            f"{w.rare_events:4d}  {w.new_templates:3d}  {tmpl}"
        )


if __name__ == "__main__":
    main()
