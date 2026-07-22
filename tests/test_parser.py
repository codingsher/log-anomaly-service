from __future__ import annotations

from app.parser import LogParser, extract_message


def test_extract_message_strips_prefix():
    line = "081109 203615 148 INFO dfs.DataNode$PacketResponder: PacketResponder 1 for block blk_x terminating"
    assert extract_message(line) == "PacketResponder 1 for block blk_x terminating"


def test_extract_message_short_line_returns_whatever_is_there():
    assert extract_message("short") == "short"


def test_parser_learns_expected_templates(tmp_persist, hdfs_sample):
    parser = LogParser(persistence_path=tmp_persist)
    for line in hdfs_sample:
        parser.parse(line)
    # 6 PacketResponder events collapse to one template; the addStoredBlock line
    # is a different template.
    assert len(parser.templates) == 2


def test_parser_template_ids_are_stable_across_runs(tmp_persist, hdfs_sample):
    def run() -> list[int]:
        p = LogParser(persistence_path=tmp_persist + ".run")
        return [p.parse(line)["template_id"] for line in hdfs_sample]

    ids_a = run()
    ids_b = run()
    assert ids_a == ids_b
    # And they should not all be the same id — there are two distinct templates.
    assert len(set(ids_a)) == 2


def test_parser_persistence_survives_restart(tmp_persist, hdfs_sample):
    p1 = LogParser(persistence_path=tmp_persist)
    for line in hdfs_sample:
        p1.parse(line)
    p1.save()
    templates_before = dict(p1.templates)

    p2 = LogParser(persistence_path=tmp_persist)
    assert dict(p2.templates) == templates_before
