import argparse
import json
import sys
import time
from confluent_kafka import Consumer, Producer, TopicPartition
from common import BOOT, TOPIC_VAC, now_iso, load_validator, setup_logging

ap = argparse.ArgumentParser()
ap.add_argument("--file", default="/app/data/batch.jsonl")
ap.add_argument("--limit", type=int, default=0)
ap.add_argument("--delay", type=float, default=0.0, help="пауза между сообщениями, с")
ap.add_argument("--force", action="store_true", help="слать, даже если в топике уже есть сообщения")
args = ap.parse_args()

log = setup_logging("producer")
validate = load_validator("vacancies")

probe = Consumer({"bootstrap.servers": BOOT, "group.id": "probe-producer"})
lo, hi = probe.get_watermark_offsets(TopicPartition(TOPIC_VAC, 0), timeout=15)
probe.close()
if hi > lo and not args.force:
    log.error("в топике %s уже %d сообщений; повторная отправка создаст дубли (ключ --force, если так надо)", TOPIC_VAC, hi - lo)
    sys.exit(1)

rows = [json.loads(x) for x in open(args.file, encoding="utf-8")]
if args.limit:
    rows = rows[:args.limit]

stats = {"ok": 0, "err": 0}


def on_delivery(err, msg):
    stats["err" if err else "ok"] += 1
    if err:
        log.error("не доставлено: %s", err)


p = Producer({"bootstrap.servers": BOOT, "enable.idempotence": True, "acks": "all", "linger.ms": 5})
log.info("старт отправки: %d вакансий в топик %s, пауза %.2f с", len(rows), TOPIC_VAC, args.delay)
t0 = time.time()
for i, r in enumerate(rows, 1):
    msg = {"vacancy_id": r["vacancy_id"], "name": r["name"], "description": r["description"], "sent_at": now_iso()}
    validate.validate(msg)
    p.produce(TOPIC_VAC, key=str(msg["vacancy_id"]).encode(), value=json.dumps(msg, ensure_ascii=False).encode("utf-8"), on_delivery=on_delivery)
    p.poll(0)
    log.info("отправлена вакансия %d/%d vacancy_id=%d", i, len(rows), msg["vacancy_id"])
    if args.delay:
        time.sleep(args.delay)
left = p.flush(60)
log.info("готово за %.1f с: доставлено %d, ошибок %d, не отправлено %d", time.time() - t0, stats["ok"], stats["err"], left)
sys.exit(0 if stats["ok"] == len(rows) and not left else 1)