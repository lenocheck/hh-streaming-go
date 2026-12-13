import collections
import datetime as dt
import json
import statistics
from confluent_kafka import Consumer, TopicPartition
from common import BOOT, TOPIC_VAC, TOPIC_ANS

FMT = "%Y-%m-%dT%H:%M:%S"


def dump(topic):
    c = Consumer({"bootstrap.servers": BOOT, "group.id": "audit-" + topic, "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    lo, hi = c.get_watermark_offsets(TopicPartition(topic, 0), timeout=15)
    c.assign([TopicPartition(topic, 0, lo)])
    out = []
    while len(out) < hi - lo:
        m = c.poll(5.0)
        if m is None:
            break
        if m.error():
            continue
        out.append((m.offset(), json.loads(m.value().decode("utf-8"))))
    c.close()
    return lo, hi, out


sent = [json.loads(x)["vacancy_id"] for x in open("/app/data/batch.jsonl", encoding="utf-8")]
lo, hi, vac = dump(TOPIC_VAC)
ids_v = [v["vacancy_id"] for _, v in vac]
print("топик %s: сообщений %d (offset %d..%d), уникальных id %d, совпадает с батчем: %s" % (TOPIC_VAC, len(vac), lo, hi - 1, len(set(ids_v)), sorted(ids_v) == sorted(sent)))

lo, hi, ans = dump(TOPIC_ANS)
ids_a = [a["vacancy_id"] for _, a in ans]
cnt = collections.Counter(ids_a)
dups = {k: v for k, v in cnt.items() if v > 1}
print("топик %s: сообщений %d (offset %d..%d), уникальных id %d, id с повторными сообщениями: %d" % (TOPIC_ANS, len(ans), lo, hi - 1, len(cnt), len(dups)))
for k in dups:
    print("   vacancy_id=%d, offset сообщений: %s" % (k, [o for o, a in ans if a["vacancy_id"] == k]))
missing = sorted(set(sent) - set(cnt))
print("вакансий без ответа в топике: %d %s" % (len(missing), missing[:10]))

sent_at = {v["vacancy_id"]: dt.datetime.strptime(v["sent_at"], FMT) for _, v in vac}
first = {}
for _, a in ans:
    first.setdefault(a["vacancy_id"], dt.datetime.strptime(a["answered_at"], FMT))
delays = [(first[i] - sent_at[i]).total_seconds() for i in first if i in sent_at]
if delays:
    print("отправка -> ответ (ожидание в очереди + обработка): медиана %.0f с, максимум %.0f с" % (statistics.median(delays), max(delays)))