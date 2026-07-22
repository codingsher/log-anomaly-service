from __future__ import annotations

from pathlib import Path
from typing import TypedDict

from drain3 import TemplateMiner
from drain3.file_persistence import FilePersistence
from drain3.template_miner_config import TemplateMinerConfig


def extract_message(line: str) -> str:
    return line.strip().split(" ", 5)[-1]


class ParseResult(TypedDict):
    template_id: int
    template: str
    cluster_size: int
    change_type: str
    message: str


class LogParser:
    def __init__(self, persistence_path: str | Path = "data/drain3_state.bin"):
        path = Path(persistence_path)
        path.parent.mkdir(parents=True, exist_ok=True)

        config = TemplateMinerConfig()
        config.profiling_enabled = False
        # Save state on every add so short runs still persist.
        config.snapshot_interval_minutes = 0

        self._persistence = FilePersistence(str(path))
        self.miner = TemplateMiner(persistence_handler=self._persistence, config=config)

    def parse(self, line: str) -> ParseResult:
        msg = extract_message(line)
        result = self.miner.add_log_message(msg)
        return {
            "template_id": int(result["cluster_id"]),
            "template": result["template_mined"],
            "cluster_size": int(result["cluster_size"]),
            "change_type": result["change_type"],
            "message": msg,
        }

    @property
    def templates(self) -> dict[int, str]:
        return {c.cluster_id: c.get_template() for c in self.miner.drain.clusters}

    def save(self) -> None:
        self.miner.save_state("manual")
