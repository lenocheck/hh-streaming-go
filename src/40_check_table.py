import argparse
import collections
import csv
import json
import os
from spark_common import get_pyiceberg
from common import TABLE

ap = argparse.ArgumentParser()
ap.add_argument("--export", default="")
ap.add_argument("--expected-n", type=int, default=0, help="сколько вакансий отправляли (0 = весь батч)")
args = ap.parse_args()

rows = get_pyiceberg().load_table(TABLE).scan().to_arrow().to_pylist()
ids = [r["vacancy_id"] for r in rows]
sent = [json.loads(x)["vacancy_id"] for x in open("/app/data/batch.jsonl", encoding="utf-8")]
if args.expected_n:
    sent = sent[:args.expected_n]
dups = sorted(k for k, v in collections.Counter(ids).items() if v > 1)
missing, extra = sorted(set(sent) - set(ids)), sorted(set(ids) - set(sent))
print("таблица %s: строк %d, уникальных vacancy_id %d, отправлено %d" % (TABLE, len(ids), len(set(ids)), len(sent)))
print("дубли по vacancy_id: %d %s" % (len(dups), dups[:10]))
print("потеряно (отправлено, но нет в таблице): %d %s" % (len(missing), missing[:10]))
print("лишних (есть в таблице, но не отправляли): %d %s" % (len(extra), extra[:10]))
print("grade:", dict(collections.Counter(r["grade"] for r in rows)))
print("work_format:", dict(collections.Counter(r["work_format"] for r in rows)))
print("model:", dict(collections.Counter(r["model"] for r in rows)))
print("Итог:", "ок" if not dups and not missing and not extra else "есть проблемы")
if args.export:
    rows.sort(key=lambda r: r["vacancy_id"], reverse=True)
    with open(args.export, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print("выгружено в", args.export)