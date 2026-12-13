import json
import os
import statistics
from pyiceberg.expressions import In
from spark_common import get_pyiceberg

N = int(os.environ.get("BATCH_N", "150"))
OUT = "/app/data/batch.jsonl"
OUT_LONG = "/app/data/longest20.jsonl"

cat = get_pyiceberg()
silver = cat.load_table("silver.go_vacancies").scan(selected_fields=("vacancy_id", "published_at", "name")).to_arrow()
print("вакансий в silver:", silver.num_rows)

silver = silver.sort_by([("published_at", "descending"), ("vacancy_id", "descending")])
rows = silver.to_pylist()
ids = [str(r["vacancy_id"]) for r in rows]

bronze = cat.load_table("bronze.vacancies_raw").scan(row_filter=In("vacancy_id", ids), selected_fields=("vacancy_id", "description")).to_arrow()
desc = dict(zip(bronze["vacancy_id"].to_pylist(), bronze["description"].to_pylist()))
missing = [i for i in ids if i not in desc]
print("описаний найдено в bronze: %d из %d" % (len(desc), len(ids)))
if missing:
    raise SystemExit("нет описания в bronze для %d вакансий, например %s" % (len(missing), missing[:5]))

empty_all = sum(1 for i in ids if not (desc[i] or "").strip())
unique_all = len({desc[i] or "" for i in ids})
print("пустых описаний среди всех: %d; уникальных описаний: %d из %d" % (empty_all, unique_all, len(ids)))

seen, batch, dups, scanned = set(), [], 0, 0
for r in rows:
    scanned += 1
    d = desc[str(r["vacancy_id"])] or ""
    if d in seen:
        dups += 1
        continue
    seen.add(d)
    batch.append({"vacancy_id": int(r["vacancy_id"]), "name": r["name"], "description": d,
                  "published_at": r["published_at"].isoformat()})
    if len(batch) == N:
        break

print("\nпросмотрено вакансий: %d, пропущено дублей описания: %d, отобрано: %d" % (scanned, dups, len(batch)))
print("пустых описаний в батче:", sum(1 for b in batch if not b["description"].strip()))
print("период публикации батча: %s ... %s (дней: %d)" % (
    batch[-1]["published_at"], batch[0]["published_at"], len({b["published_at"] for b in batch})))

lens = sorted(len(b["description"]) for b in batch)
print("длина описания, символов: min %d, медиана %d, p90 %d, max %d" % (lens[0], statistics.median(lens), lens[int(len(lens) * 0.9)], lens[-1]))
for thr in (1000, 2000, 4000, 8000):
    print("  длиннее %d симв.: %d" % (thr, sum(1 for x in lens if x > thr)))

with open(OUT, "w", encoding="utf-8") as f:
    for b in batch:
        f.write(json.dumps(b, ensure_ascii=False) + "\n")

longest = sorted(batch, key=lambda b: len(b["description"]), reverse=True)[:20]
with open(OUT_LONG, "w", encoding="utf-8") as f:
    for b in longest:
        f.write(json.dumps(b, ensure_ascii=False) + "\n")

print("\nпервые 5 вакансий батча:")
for b in batch[:5]:
    print("  %s  %d  %s" % (b["published_at"], b["vacancy_id"], b["name"][:60]))
print("\n20 самых длинных вакансий батча (для проверки модели):")
for b in longest:
    print("  %d  %6d симв.  %s" % (b["vacancy_id"], len(b["description"]), b["name"][:55]))
print("\nзаписано: %s (%d), %s (%d)" % (OUT, len(batch), OUT_LONG, len(longest)))