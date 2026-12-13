import argparse
import csv
import datetime as dt
import time
from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient
from common import BOOT, TOPIC_VAC, TOPIC_ANS, GROUP_MODEL, GROUP_SINK

ap = argparse.ArgumentParser()
ap.add_argument("--interval", type=int, default=10)
ap.add_argument("--out", default="/app/results/metrics_run.csv")
args = ap.parse_args()

probe = Consumer({"bootstrap.servers": BOOT, "group.id": "monitor-probe", "enable.auto.commit": False})
admin = AdminClient({"bootstrap.servers": BOOT})


def end_offset(topic):
    return probe.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)[1]


def committed(group, topic):
    try:
        res = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(group, [TopicPartition(topic, 0)])])[group].result(timeout=10)
        for tp in res.topic_partitions:
            return max(tp.offset, 0)
    except Exception:
        pass
    return 0


cols = ["time_utc", "elapsed_s", "vac_end", "model_committed", "lag_model", "ans_end", "sink_committed", "lag_sink", "lag_e2e"]
t0 = time.time()
f = open(args.out, "w", encoding="utf-8", newline="")
w = csv.writer(f)
w.writerow(cols)
print(" ".join("%-15s" % c for c in cols), flush=True)
try:
    while True:
        ve, mc = end_offset(TOPIC_VAC), committed(GROUP_MODEL, TOPIC_VAC)
        ae, sc = end_offset(TOPIC_ANS), committed(GROUP_SINK, TOPIC_ANS)
        row = [dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"), int(time.time() - t0), ve, mc, ve - mc, ae, sc, ae - sc, ve - sc]
        w.writerow(row)
        f.flush()
        print(" ".join("%-15s" % x for x in row), flush=True)
        time.sleep(args.interval)
except KeyboardInterrupt:
    pass
f.close()