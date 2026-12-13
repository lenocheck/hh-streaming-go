import collections
import csv
import json
import re

ans = {int(r["vacancy_id"]): r for r in csv.DictReader(open("/app/results/vacancy_answers.csv", encoding="utf-8-sig"))}
batch = [json.loads(x) for x in open("/app/data/batch.jsonl", encoding="utf-8")]

TITLE = {"lead": r"\blead\b|тимлид|team ?lead|техлид|tech ?lead",
         "senior": r"senior|сеньор|\bsr\b",
         "middle": r"middle|\bmid\b|миддл",
         "junior": r"junior|джуниор|\bjr\b|стажер|стажёр"}
cm, ok, tot, bad = collections.Counter(), 0, 0, []
for b in batch:
    t = b["name"].lower()
    labels = [g for g, p in TITLE.items() if re.search(p, t)]
    if len(labels) != 1:
        continue
    got = ans[b["vacancy_id"]]["grade"]
    cm[(labels[0], got)] += 1
    tot += 1
    ok += labels[0] == got
    if labels[0] != got:
        bad.append((b["vacancy_id"], b["name"][:55], labels[0], got))
print("Грейд: в названии ровно одно слово грейда у %d вакансий, модель совпала у %d (%.0f%%)" % (tot, ok, 100 * ok / tot))
for (a, g), n in sorted(cm.items()):
    print("  в названии %-7s -> модель %-7s : %d" % (a, g, n))
for x in bad[:15]:
    print("  расхождение:", x)

RU = {"office": "офис", "hybrid": "гибрид", "remote": "удалённо", "unspecified": "не указано"}


def ref_format(text):
    t = text.lower()
    hy = re.search(r"гибрид|hybrid", t)
    rem = re.search(r"удал[её]нн|remote|дистанционн", t)
    off = re.search(r"офис|office|on-?site", t)
    if hy or (rem and off):
        return "hybrid"
    return "remote" if rem else "office" if off else "unspecified"


fm, same, dis = collections.Counter(), 0, []
for b in batch:
    ref = RU[ref_format(b["description"])]
    got = ans[b["vacancy_id"]]["work_format"]
    fm[(ref, got)] += 1
    same += ref == got
    if ref != got:
        dis.append((b["vacancy_id"], b["name"][:45], ref, got))
print("\nФормат: совпадение с грубым эталоном по словам %d из %d (%.0f%%)" % (same, len(batch), 100 * same / len(batch)))
for (r_, g), n in sorted(fm.items(), key=lambda kv: -kv[1]):
    print("  эталон %-10s -> модель %-10s : %d" % (r_, g, n))
print("расхождения (для ручного просмотра), первые 20:")
for x in dis[:20]:
    print("  ", x)
low = sum(1 for r in ans.values() if float(r["grade_confidence"]) < 0.6)
print("\nответов с уверенностью по грейду < 0.6: %d из %d" % (low, len(ans)))