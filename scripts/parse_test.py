from drain3 import TemplateMiner
from drain3.template_miner_config import TemplateMinerConfig

config = TemplateMinerConfig()
miner = TemplateMiner(config=config)

with open("data/HDFS_2k.log") as f:
    for line in f:
        # HDFS format: strip date/time/pid, parse the message part
        msg = line.strip().split(" ", 5)[-1]
        result = miner.add_log_message(msg)

print(f"Templates found: {len(miner.drain.clusters)}\n")
for cluster in sorted(miner.drain.clusters, key=lambda c: c.size, reverse=True)[:15]:
    print(f"[{cluster.size:5d}] {cluster.get_template()}")
