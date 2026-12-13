import collections
import csv
import datetime as dt
import re
import statistics
from spark_common import get_pyiceberg
from common import TABLE

LOG = "/app/logs/decision_service.log"
MON = "/app/results/metrics_run.csv"
LINE = re.compile(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})Z \[decision_service\] (.*)$")
EV = re.compile(r"offset=(\d+) vacancy_id=(\d+) .* кусков=(\d+) время=(\d+) мс")


def ts(s):
    return dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%S")


segs, cur = [], None
for line in open(LOG, encoding="utf-8"):
    m = LINE.match(line.rstrip("\n"))
    if not m:
        continue
    t, msg = ts(m.group(1)), m.group(2)
    if msg.startswith("старт:"):
        cur = {"start": t, "resume": "?", "ev": []}
        segs.append(cur)
    elif cur is None:
        continue
    elif msg.startswith("назначен раздел"):
        cur["resume"] = msg.split("=")[-1].strip()
    elif msg.startswith("offset="):
        e = EV.match(msg)
        if e:
            cur["ev"].append((t, int(e.group(1)), int(e.group(2)), int(e.group(3)), int(e.group(4))))

print("Сегменты работы сервиса модели")
tot_n, tot_active, offs, prev_last = 0, 0.0, [], None
for i, s in enumerate(segs, 1):
    ev = s["ev"]
    if not ev:
        continue
    begin = ev[0][0] - dt.timedelta(milliseconds=ev[0][4])
    active = (ev[-1][0] - begin).total_seconds()
    ok = "" if prev_last is None else (" (продолжение с места остановки: %s)" % ("да" if ev[0][1] == prev_last + 1 else "нет"))
    print("запуск %d: старт %s UTC, offset группы при старте: %s, обработано %d (offset %d..%d), активно %.0f с, %.1f вак./мин%s" % (
        i, s["start"].strftime("%H:%M:%S"), s["resume"], len(ev), ev[0][1], ev[-1][1], active, len(ev) / (active / 60), ok))
    tot_n += len(ev)
    tot_active += active
    offs += [e[1] for e in ev]
    prev_last = ev[-1][1]
allev = [e for s in segs for e in s["ev"]]
first = segs[0]["ev"][0]
wall = (allev[-1][0] - (first[0] - dt.timedelta(milliseconds=first[4]))).total_seconds()
print("\nвсего обработано: %d, уникальных offset: %d, обработано повторно: %d" % (
    tot_n, len(set(offs)), tot_n - len(set(offs))))
print("средняя скорость (только время работы сервиса): %.1f вак./мин" % (tot_n / (tot_active / 60)))
print("скорость по общему времени (с простоем): %.1f вак./мин, общее время %.0f с" % (tot_n / (wall / 60), wall))

per = collections.Counter(e[0].replace(second=0) for e in allev)
m0, m1 = min(per), max(per)
print("\nвакансий по минутам:")
m = m0
while m <= m1:
    print("  %s  %2d %s" % (m.strftime("%H:%M"), per.get(m, 0), "#" * per.get(m, 0)))
    m += dt.timedelta(minutes=1)

lat = [e[4] for e in allev]
print("\nвремя ответа на вакансию, мс: среднее %.0f, медиана %.0f, p90 %.0f, макс %.0f; кусков в среднем %.2f" % (
    statistics.mean(lat), statistics.median(lat), sorted(lat)[int(len(lat) * 0.9)], max(lat), statistics.mean(e[3] for e in allev)))

rows = list(csv.DictReader(open(MON, encoding="utf-8")))
lag = [int(r["lag_model"]) for r in rows]
el = [int(r["elapsed_s"]) for r in rows]
print("\nЛаг (monitor, шаг %d с, %d замеров)" % (el[1] - el[0] if len(el) > 1 else 0, len(rows)))
print("лаг сервиса модели: максимум %d, в конце %d" % (max(lag), lag[-1]))
best, run_start = (0, 0, 0), None
for i in range(1, len(rows)):
    if lag[i] == lag[i - 1] and lag[i] > 0:
        run_start = i - 1 if run_start is None else run_start
        d = el[i] - el[run_start]
        if d > best[0]:
            best = (d, lag[i], run_start)
    else:
        run_start = None
if best[0] >= 30:
    print("лаг стоял на %d около %d с (сервис был остановлен)" % (best[1], best[0]))
zero = next((r for r in rows if int(r["lag_e2e"]) == 0 and int(r["vac_end"]) > 0), None)
if zero:
    print("сквозной лаг (отправлено - записано в Iceberg) стал 0 через %s с от начала мониторинга" % zero["elapsed_s"])
print("лаг приёмника в конце: %s" % rows[-1]["lag_sink"])

tab = get_pyiceberg().load_table(TABLE).scan().to_arrow().to_pylist()
lat2 = [r["latency_ms"] for r in tab]
print("\nТаблица %s: строк %d, latency_ms из таблицы: среднее %.0f, медиана %.0f" % (TABLE, len(tab), statistics.mean(lat2), statistics.median(lat2)))