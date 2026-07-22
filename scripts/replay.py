from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

import httpx
from scipy.stats import mannwhitneyu

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from app.detector import AnomalyDetector
from app.features import WindowAggregator, WindowFeatures, parse_timestamp
from app.parser import LogParser


BURST_MSG = "PacketResponder 999 for block blk_INJECTED_BURST terminating"
BURST_COUNT = 60
NOVEL_MSGS = [
    "CRITICAL kernel panic in module INJECTED_NOVEL_A at address 0xdeadbeef",
    "unknown protocol handshake failed with peer INJECTED_NOVEL_B alpha omega",
    "unrecognized opcode 0xfeed in payload from client INJECTED_NOVEL_C",
]
NOVEL_REPEAT = 8  # per novel message → 24 novel events per novel injection point


def _stamp(ts: datetime, msg: str) -> str:
    return f"{ts:%y%m%d %H%M%S} 999 INFO INJECTED.marker: {msg}"


def build_stream(lines: list[str], inject: bool):
    parsed_lines = [(ln, parse_timestamp(ln)) for ln in lines]

    if not inject:
        for ln, ts in parsed_lines:
            yield ln, ts, False, None
        return

    n = len(parsed_lines)
    # Four injection points per pass, alternating burst/novel across the file.
    injections = {
        n // 5: "burst",
        (2 * n) // 5: "novel",
        (3 * n) // 5: "burst",
        (4 * n) // 5: "novel",
    }

    for idx, (ln, ts) in enumerate(parsed_lines):
        yield ln, ts, False, None
        kind = injections.get(idx)
        if kind is None or ts is None:
            continue
        if kind == "burst":
            for j in range(BURST_COUNT):
                yield _stamp(ts + timedelta(milliseconds=j), BURST_MSG), ts, True, kind
        else:
            for j, msg in enumerate(NOVEL_MSGS * NOVEL_REPEAT):
                yield _stamp(ts + timedelta(milliseconds=j), msg), ts, True, kind


class PipelineSink:
    def __init__(self, window_size: int, warmup: int, quiet: bool = False):
        self.parser = LogParser(persistence_path="data/drain3_state.bin")
        self.aggregator = WindowAggregator(window_size=window_size, rare_threshold=5)
        self.detector = AnomalyDetector(warmup=warmup)
        self.quiet = quiet
        self.scored: list[tuple[float, bool, WindowFeatures, bool]] = []
        # Flipped True when any injected event enters the current window.
        # Reset when a window closes. Event-count windows close inside
        # aggregator.add() (the closing event IS in the emitted window), so
        # this correctly captures "did any injected event land here".
        self._pending_injected = False

    def send(self, line: str, ts: datetime | None, is_injected: bool, kind: str | None) -> None:
        if ts is None:
            return
        parsed = self.parser.parse(line)
        if is_injected:
            self._pending_injected = True
        for w in self.aggregator.add(parsed["template_id"], ts):
            self._record(w, self._pending_injected)
            self._pending_injected = False

    def flush(self) -> None:
        for w in self.aggregator.flush():
            self._record(w, self._pending_injected)
            self._pending_injected = False
        self.parser.save()

    def _record(self, w: WindowFeatures, was_injected: bool) -> None:
        score, warm = self.detector.score(w.to_vector())
        self.scored.append((score, warm, w, was_injected))
        if not self.quiet:
            tag = "INJ " if was_injected else "    "
            warm_tag = "WARM" if warm else "    "
            print(
                f"[{tag}{warm_tag}] {w.window_start.isoformat()}  "
                f"score={score:.4f}  evts={w.total_events:3d}  "
                f"uniq={w.unique_templates:2d}  rare={w.rare_events:3d}  "
                f"new={w.new_templates:2d}"
            )


class HttpSink:
    def __init__(self, url: str, batch: int = 50, flush_after: float = 1.0, quiet: bool = False):
        self.url = url
        self.batch = batch
        self.flush_after = flush_after
        self.quiet = quiet
        self._buf: list[str] = []
        self._last_flush = time.monotonic()
        self._client = httpx.Client(timeout=10.0)
        self.sent = 0

    def send(self, line: str, ts: datetime | None, is_injected: bool, kind: str | None) -> None:
        self._buf.append(line)
        if len(self._buf) >= self.batch or (time.monotonic() - self._last_flush) >= self.flush_after:
            self._flush_now()

    def flush(self) -> None:
        if self._buf:
            self._flush_now()
        self._client.close()

    def _flush_now(self) -> None:
        batch, self._buf = self._buf, []
        self._last_flush = time.monotonic()
        try:
            resp = self._client.post(self.url, json={"lines": batch})
            resp.raise_for_status()
        except httpx.HTTPError as e:
            print(f"POST {self.url} failed: {e}", file=sys.stderr)
            return
        self.sent += len(batch)
        if not self.quiet:
            body = resp.json()
            windows = body.get("windows_closed", [])
            if windows:
                top = max(windows, key=lambda w: w["score"])
                print(
                    f"POST batch={len(batch)} ingested={body['ingested']} "
                    f"windows={len(windows)} top_score={top['score']:.3f}"
                )
            else:
                print(f"POST batch={len(batch)} ingested={body['ingested']} windows=0")


# Minimum sample sizes for the assertion to be honest. Below these, we don't
# have enough data to distinguish shift from noise regardless of the p-value.
MIN_INJECTED = 15
MIN_CLEAN = 50
# Effect size thresholds (Vargha & Delaney, 2000).
DELTA_LARGE = 0.43
DELTA_TARGET = 0.40


def _cliffs_delta(a: list[float], b: list[float]) -> float:
    wins = sum(1 for x in a for y in b if x > y)
    losses = sum(1 for x in a for y in b if x < y)
    return (wins - losses) / (len(a) * len(b))


def _quantile(sorted_xs: list[float], q: float) -> float:
    if not sorted_xs:
        return float("nan")
    idx = min(int(q * (len(sorted_xs) - 1)), len(sorted_xs) - 1)
    return sorted_xs[idx]


def verify(scored: list[tuple[float, bool, WindowFeatures, bool]]) -> int:
    post_warmup = [(s, w, inj) for s, warm, w, inj in scored if not warm]
    injected = [s for s, _, inj in post_warmup if inj]
    clean = [s for s, _, inj in post_warmup if not inj]

    print("\n=== verify ===")
    print(f"post-warmup windows: n_clean={len(clean)}  n_injected={len(injected)}")

    if len(injected) < MIN_INJECTED:
        print(f"FAIL: only {len(injected)} injected windows post-warmup, "
              f"need >= {MIN_INJECTED}. Increase --passes.")
        return 1
    if len(clean) < MIN_CLEAN:
        print(f"FAIL: only {len(clean)} clean windows post-warmup, "
              f"need >= {MIN_CLEAN}. Increase --passes.")
        return 1

    inj_sorted = sorted(injected)
    clean_sorted = sorted(clean)
    print(
        f"injected: min={inj_sorted[0]:.3f}  "
        f"p25={_quantile(inj_sorted, 0.25):.3f}  "
        f"median={_quantile(inj_sorted, 0.5):.3f}  "
        f"p75={_quantile(inj_sorted, 0.75):.3f}  "
        f"max={inj_sorted[-1]:.3f}"
    )
    print(
        f"clean:    min={clean_sorted[0]:.3f}  "
        f"p25={_quantile(clean_sorted, 0.25):.3f}  "
        f"median={_quantile(clean_sorted, 0.5):.3f}  "
        f"p75={_quantile(clean_sorted, 0.75):.3f}  "
        f"max={clean_sorted[-1]:.3f}"
    )

    u, p_value = mannwhitneyu(injected, clean, alternative="greater")
    delta = _cliffs_delta(injected, clean)
    print(f"Mann-Whitney U (greater): U={u:.0f}  p={p_value:.3g}")
    print(f"Cliff's delta:           {delta:+.3f}  (large >= {DELTA_LARGE})")

    if p_value >= 0.01:
        print(f"FAIL: p={p_value:.3g} >= 0.01 — shift not statistically significant")
        return 1
    if delta < DELTA_TARGET:
        print(f"FAIL: delta={delta:.3f} < {DELTA_TARGET} — effect size too small; "
              "distributions overlap heavily")
        return 1

    print(f"OK: injected distribution significantly higher (p={p_value:.3g}, delta={delta:+.3f})")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--file", default="data/HDFS_2k.log")
    ap.add_argument("--rate", type=float, default=50.0, help="lines/sec (0 = unthrottled)")
    ap.add_argument("--loop", action="store_true", help="repeat file forever (no verify)")
    ap.add_argument("--inject", action="store_true", help="splice synthetic anomalies")
    ap.add_argument("--passes", type=int, default=5,
                    help="passes over the file in --inject mode (needs data for statistics)")
    ap.add_argument("--window", type=int, default=100,
                    help="events per tumbling window")
    ap.add_argument("--warmup", type=int, default=30, help="HST warmup samples (windows)")
    ap.add_argument("--target", default="pipeline",
                    help='"pipeline" (in-process) or an HTTP URL, e.g. http://localhost:8000/ingest')
    ap.add_argument("--batch", type=int, default=50, help="HTTP sink: batch size before flush")
    ap.add_argument("--quiet", action="store_true", help="suppress per-window / per-batch output")
    args = ap.parse_args()

    lines = Path(args.file).read_text().splitlines()

    sink: PipelineSink | HttpSink
    if args.target == "pipeline":
        sink = PipelineSink(window_size=args.window, warmup=args.warmup, quiet=args.quiet)
    elif args.target.startswith("http://") or args.target.startswith("https://"):
        sink = HttpSink(url=args.target, batch=args.batch, quiet=args.quiet)
    else:
        print(f"unrecognized --target: {args.target!r}", file=sys.stderr)
        return 2

    interval = (1.0 / args.rate) if args.rate > 0 else 0.0

    if args.inject and not args.loop:
        # Verify mode: fixed number of passes so the assertion sees enough data.
        n_iterations = args.passes
        loop_forever = False
    elif args.loop:
        n_iterations = 0
        loop_forever = True
    else:
        n_iterations = 1
        loop_forever = False

    try:
        i = 0
        while loop_forever or i < n_iterations:
            for item in build_stream(lines, args.inject):
                sink.send(*item)
                if interval:
                    time.sleep(interval)
            i += 1
    except KeyboardInterrupt:
        print("\ninterrupted", file=sys.stderr)
    finally:
        sink.flush()

    if args.inject and not args.loop:
        if isinstance(sink, PipelineSink):
            return verify(sink.scored)
        print("--inject verify is only supported with --target pipeline "
              "(HTTP target owns the state on the server)", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
