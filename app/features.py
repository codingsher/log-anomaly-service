from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime


def parse_timestamp(line: str) -> datetime | None:
    parts = line.strip().split(" ", 2)
    if len(parts) < 2:
        return None
    try:
        return datetime.strptime(f"{parts[0]} {parts[1]}", "%y%m%d %H%M%S")
    except ValueError:
        return None


@dataclass
class WindowFeatures:
    window_start: datetime
    total_events: int
    unique_templates: int
    rare_events: int
    new_templates: int
    max_template_share: float
    template_counts: dict[int, int] = field(default_factory=dict)

    def to_vector(
        self,
        max_events: int = 50,
        max_templates: int = 20,
        max_new: int = 3,
    ) -> dict[str, float]:
        total = max(self.total_events, 1)
        return {
            "total_events": min(self.total_events / max_events, 1.0),
            "unique_templates": min(self.unique_templates / max_templates, 1.0),
            "rare_share": min(self.rare_events / total, 1.0),
            "new_template_share": min(self.new_templates / max_new, 1.0),
            "max_template_share": min(self.max_template_share, 1.0),
        }


class WindowAggregator:
    def __init__(self, window_size: int = 100, rare_threshold: int = 5):
        if window_size < 1:
            raise ValueError("window_size must be >= 1")
        self.window_size = window_size
        self.rare_threshold = rare_threshold
        self.global_template_counts: Counter[int] = Counter()
        self.seen_templates: set[int] = set()
        self._cur_start: datetime | None = None
        self._cur_counts: Counter[int] = Counter()
        self._cur_new: int = 0
        self._cur_events: int = 0

    def _emit(self) -> WindowFeatures:
        total = sum(self._cur_counts.values())
        rare = sum(
            c for tid, c in self._cur_counts.items()
            if self.global_template_counts[tid] < self.rare_threshold
        )
        max_share = (max(self._cur_counts.values()) / total) if total else 0.0
        assert self._cur_start is not None
        return WindowFeatures(
            window_start=self._cur_start,
            total_events=total,
            unique_templates=len(self._cur_counts),
            rare_events=rare,
            new_templates=self._cur_new,
            max_template_share=max_share,
            template_counts=dict(self._cur_counts),
        )

    def _reset(self) -> None:
        self._cur_start = None
        self._cur_counts = Counter()
        self._cur_new = 0
        self._cur_events = 0

    def add(self, template_id: int, ts: datetime) -> list[WindowFeatures]:
        if self._cur_start is None:
            self._cur_start = ts

        if template_id not in self.seen_templates:
            self.seen_templates.add(template_id)
            self._cur_new += 1
        self.global_template_counts[template_id] += 1
        self._cur_counts[template_id] += 1
        self._cur_events += 1

        if self._cur_events >= self.window_size:
            w = self._emit()
            self._reset()
            return [w]
        return []

    def flush(self) -> list[WindowFeatures]:
        if self._cur_start is None or self._cur_events == 0:
            return []
        w = self._emit()
        self._reset()
        return [w]
