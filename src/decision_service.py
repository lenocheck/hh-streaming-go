import argparse
import json
import signal
import sys
import time
from confluent_kafka import Consumer, Producer
import decide as D
from common import BOOT, TOPIC_VAC, TOPIC_ANS, GROUP_MODEL, now_iso, load_validator, setup_logging

ap = argparse.ArgumentParser()
ap.add_argument("--idle-exit", type=int, default=0, help="выйти, если новых сообщений нет столько секунд")
args = ap.parse_args()

log = setup_logging("decision_service")
v_in, v_out = load_validator("vacancies"), load_validator("answers")
running = True


def stop(*_):
    global running
    running = False


signal.signal(signal.SIGINT, stop)
signal.signal(signal.SIGTERM, stop)


def on_assign(c, parts):
    for tp in c.committed(parts, timeout=15):
        log.info("назначен раздел %s[%d]: закоммиченный offset группы = %s", tp.topic, tp.partition, tp.offset if tp.offset >= 0 else "нет (чтение с начала топика)")


cons = Consumer({"bootstrap.servers": BOOT, "group.id": GROUP_MODEL, "enable.auto.commit": False,
                 "auto.offset.reset": "earliest", "session.timeout.ms": 30000,
                 "max.poll.interval.ms": 900000})
cons.subscribe([TOPIC_VAC], on_assign=on_assign)
prod = Producer({"bootstrap.servers": BOOT, "enable.idempotence": True, "acks": "all"})
errors = []


def on_delivery(err, msg):
    if err:
        errors.append(err)


log.info("старт: модель=%s, группа=%s, %s -> %s, кусок=%d симв.", D.MODEL, GROUP_MODEL, TOPIC_VAC, TOPIC_ANS, D.CHUNK_CHARS)
done, t_start, last_msg = 0, time.time(), time.time()
while running:
    msg = cons.poll(1.0)
    if msg is None:
        if args.idle_exit and time.time() - last_msg > args.idle_exit:
            log.info("новых сообщений нет %d с, выходим", args.idle_exit)
            break
        continue
    if msg.error():
        log.error("ошибка Kafka: %s", msg.error())
        continue
    last_msg = time.time()
    v = json.loads(msg.value().decode("utf-8"))
    v_in.validate(v)

    res = None
    for attempt in range(1, 4):
        try:
            res = D.analyze(v["name"], v["description"])
            break
        except Exception as e:
            log.error("vacancy_id=%d попытка %d: %s: %s", v["vacancy_id"], attempt, type(e).__name__, e)
            time.sleep(5 * attempt)
    if res is None:
        log.error("модель не ответила, выходим без коммита offset (вакансия обработается при перезапуске)")
        sys.exit(2)

    out = {"vacancy_id": v["vacancy_id"], "grade": res["grade"], "work_format": res["work_format"],
           "model": D.MODEL_LABEL, "answered_at": now_iso(), "grade_confidence": res["grade_confidence"],
           "n_chunks": res["n_chunks"], "latency_ms": res["latency_ms"]}
    v_out.validate(out)
    prod.produce(TOPIC_ANS, key=str(out["vacancy_id"]).encode(),
                 value=json.dumps(out, ensure_ascii=False).encode("utf-8"), on_delivery=on_delivery)
    if prod.flush(30) > 0 or errors:
        raise RuntimeError("ответ не доставлен в %s: %s" % (TOPIC_ANS, errors))
    cons.commit(message=msg, asynchronous=False)
    done += 1
    log.info("offset=%d vacancy_id=%d grade=%s (%.2f) format=%s кусков=%d время=%d мс | обработано %d, %.1f вак./мин",
             msg.offset(), out["vacancy_id"], out["grade"], out["grade_confidence"], out["work_format"],
             out["n_chunks"], out["latency_ms"], done, done / ((time.time() - t_start) / 60))
cons.close()
log.info("остановлен штатно, обработано в этом запуске: %d", done)