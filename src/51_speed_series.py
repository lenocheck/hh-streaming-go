import csv

rows = list(csv.DictReader(open("/app/results/metrics_run.csv", encoding="utf-8")))
out = []
for i, r in enumerate(rows):
    j = max(0, i - 6)
    dt_s = int(r["elapsed_s"]) - int(rows[j]["elapsed_s"])
    dn = int(r["model_committed"]) - int(rows[j]["model_committed"])
    r["speed_per_min"] = round(dn * 60 / dt_s, 1) if dt_s else 0.0
    out.append(r)
with open("/app/results/metrics_speed.csv", "w", encoding="utf-8", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(out[0]))
    w.writeheader()
    w.writerows(out)
work = [r["speed_per_min"] for r in out if r["speed_per_min"] > 0]
idle = sum(1 for r in out[6:] if r["speed_per_min"] == 0 and 0 < int(r["lag_model"]) < 150)
print("замеров со скоростью > 0: %d, средняя по окнам %.1f вак./мин, максимум %.1f" % (len(work), sum(work) / len(work), max(work)))
print("замеров простоя (скорость 0, лаг > 0): %d (по 10 с)" % idle)
print("сохранено: results/metrics_speed.csv")