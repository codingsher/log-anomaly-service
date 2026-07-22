from __future__ import annotations

from river import anomaly


class AnomalyDetector:
    def __init__(
        self,
        warmup: int = 30,
        n_trees: int = 25,
        height: int = 10,
        window_size: int = 30,
        seed: int = 42,
    ):

        self.hst = anomaly.HalfSpaceTrees(
            n_trees=n_trees,
            height=height,
            window_size=window_size,
            seed=seed,
        )
        self.warmup = warmup
        self.n_seen = 0

    def score(self, x: dict[str, float]) -> tuple[float, bool]:
        """Score, then learn. Returns (score, is_warmup)."""
        s = float(self.hst.score_one(x))
        self.hst.learn_one(x)
        self.n_seen += 1
        return s, self.n_seen <= self.warmup
