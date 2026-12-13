import argparse
import json
import signal
import time
import pyarrow as pa
from confluent_kafka import Consumer, TopicPartition
from spark_common import get_pyiceberg
from common import BOOT, TOPIC_ANS, GROUP_SINK, TABLE, load_validator, setup_logging

ap = argparse.ArgumentParser()
ap.add_argument("--batch", type=int, default=10)
ap.add_argument("--flush-sec", type=float, default=10.0)
ap.add_argument("--idle-exit", type=int, default=0)
args = ap.parse_args()

log = setup_logging("sink")
validate = load_validator("answers")
SCHEMA = pa.schema([("vacancy_id", pa.int64()), ("grade", pa.string()), ("work_format", pa.string()),
                    ("model", pa.string()), ("answered_at", pa.string()), ("grade_confidence", pa.float64()),
                    ("n_chunks", pa.int64()), ("latency_ms", pa.int64())])
running = True


def stop(*_):
    global running
    running = False


signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGTERM, stop)

cat = get_pyiceberg()
if cat.table_exists(TABLE):
    table = cat.load_table(TABLE)
else:
    table = cat.create_table(TABLE, schema=SCHEMA, properties={"write.format.default": "parquet", "write.parquet.compression-codec": "zstd"})
    log.info("создана таблица %s", TABLE)
known = set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
log.info("таблица %s: уже строк %d", TABLE, len(known))


def on_assign(c, parts):
    for tp in c.committed(parts, timeout=15):
        log.info("назначен раздел %s[%d]: закоммиченный offset группы = %s", tp.topic, tp.partition, tp.offset if tp.offset >= 0 else "нет (чтение с начала)")


cons = Consumer({"bootstrap.servers": BOOT, "group.id": GROUP_SINK, "enable.auto.commit": False, "auto.offset.reset": "earliest"})
cons.subscribe([TOPIC_ANS], on_assign=on_assign)
buf, last_flush, last_msg, total_new, total_skip = [], time.time(), time.time(), 0, 0


def flush():
    global buf, total_new, total_skip
    rows, seen, skipped = [], set(), 0
    for _, _, r in buf:
        if r["vacancy_id"] in known or r["vacancy_id"] in seen:
            skipped += 1
            continue
        seen.add(r["vacancy_id"])
        rows.append(r)
    if rows:
        table.append(pa.Table.from_pylist(rows, schema=SCHEMA))
        known.update(seen)
    part, off, _ = buf[-1]
    cons.commit(offsets=[TopicPartition(TOPIC_ANS, part, off + 1)], asynchronous=False)
    total_new += len(rows)
    total_skip += skipped
    log.info("записано строк %d, пропущено дублей %d, offset закоммичен до %d | в таблице всего %d", len(rows), skipped, off + 1, len(known))
    buf = []


while running:
    msg = cons.poll(1.0)
    if msg is not None and not msg.error():
        last_msg = time.time()
        row = json.loads(msg.value().decode("utf-8"))
        validate.validate(row)
        buf.append((msg.partition(), msg.offset(), row))
    elif msg is not None:
        log.error("ошибка Kafka: %s", msg.error())
    if buf and (len(buf) >= args.batch or time.time() - last_flush >= args.flush_sec):
        flush()
        last_flush = time.time()
    if args.idle_exit and not buf and time.time() - last_msg > args.idle_exit:
        log.info("новых сообщений нет %d с, выходим", args.idle_exit)
        break
if buf:
    flush()
cons.close()
log.info("остановлен, за этот запуск записано %d, дублей пропущено %d", total_new, total_skip)