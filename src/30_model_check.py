import argparse
import csv
import json
import re
import time
import decide as D

ap = argparse.ArgumentParser()
ap.add_argument("--model", default=D.MODEL)
ap.add_argument("--file", default="/app/data/longest20.jsonl")
ap.add_argument("--limit", type=int, default=0)
ap.add_argument("--grade", action="store_true", help="заодно сравнить грейд")
ap.add_argument("--chunk-chars", type=int, default=D.CHUNK_CHARS)
ap.add_argument("--min-p", type=float, default=D.MIN_P)
a = ap.parse_args()

rows = [json.loads(x) for x in open(a.file, encoding="utf-8")]
if a.limit:
    rows = rows[:a.limit]

qs = {}
if a.grade:
    qs["grade"] = D.QUESTIONS["grade"]
qs["format"] = D.QUESTIONS["format"]
order = "GF" if a.grade else "F"


def argmax(p):
    return max(p, key=p.get)


def ref_format(text):
    t = text.lower()
    hy = re.search(r"гибрид|hybrid", t)
    rem = re.search(r"удал[её]нн|remote|дистанционн", t)
    off = re.search(r"офис|office|on-?site", t)
    if hy or (rem and off):
        return "hybrid"
    return "remote" if rem else "office" if off else "unspecified"


t = time.perf_counter()
D.ask(D.make_state("тест", "Удалённая работа."), qs, a.model)
print("прогрев (загрузка модели): %.1f с" % (time.perf_counter() - t))
print("модель %s, вакансий %d, кусок %d симв., порог %.2f, вопросы: %s (порядок %s)\n" % (a.model, len(rows), a.chunk_chars, a.min_p, ", ".join(qs), order))

res = []
for i, r in enumerate(rows, 1):
    name, text = r["name"], r["description"]
    t0 = time.perf_counter()
    try:
        w = D.ask(D.make_state(name, text), qs, a.model)
        wp = w["format"]["probabilities"]
        w_fmt, w_p = argmax(wp), wp[argmax(wp)]
        w_grade = argmax(w["grade"]["probabilities"]) if a.grade else ""
    except D.ContextTooLong:
        w_fmt, w_p, w_grade = "ошибка: контекст", 0.0, ""
    t_w = time.perf_counter() - t0

    t0 = time.perf_counter()
    answers = []
    for ch in D.split_chunks(text, a.chunk_chars):
        answers += D.ask_chunk(name, ch, a.model, qs)
    c_fmt = D.merge_format(answers, a.min_p)
    c_grade = D.merge_grade(answers)[0] if a.grade else ""
    t_c = time.perf_counter() - t0

    ref = ref_format(text)
    res.append(dict(vacancy_id=r["vacancy_id"], chars=len(text), chunks=len(answers), whole_fmt=w_fmt,
                    whole_p=round(w_p, 3), t_whole=round(t_w, 1), chunk_fmt=c_fmt, t_chunks=round(t_c, 1),
                    ref=ref, whole_grade=w_grade, chunk_grade=c_grade))
    print("%2d | %6d симв | кусков %2d | целиком: %-11s p=%.2f %6.1f с | части: %-11s %6.1f с | слова: %-11s %s" % (
        i, len(text), len(answers), w_fmt, w_p, t_w, c_fmt, t_c, ref,
        "<- изменился" if w_fmt != c_fmt else ""), flush=True)

ok = [x for x in res if not x["whole_fmt"].startswith("ошибка")]
tw, tc = sum(x["t_whole"] for x in res), sum(x["t_chunks"] for x in res)
print("\nИтог (%s, порядок вопросов %s)" % (a.model, order))
print("вакансий: %d, не влезло в контекст целиком: %d" % (len(res), len(res) - len(ok)))
print("формат: ответ изменился при нарезке в %d из %d" % (sum(1 for x in ok if x["whole_fmt"] != x["chunk_fmt"]), len(ok)))
print("совпадение с грубым эталоном по словам: целиком %d, по частям %d (из %d)" % (sum(1 for x in ok if x["whole_fmt"] == x["ref"]), sum(1 for x in ok if x["chunk_fmt"] == x["ref"]), len(ok)))
if a.grade:
    print("грейд: ответ изменился при нарезке в %d из %d" % (sum(1 for x in ok if x["whole_grade"] != x["chunk_grade"]), len(ok)))
print("время: целиком %.0f с, по частям %.0f с, отношение (части/целиком) = %.2f" % (tw, tc, tc / tw if tw else 0))
print("среднее число кусков: %.1f" % (sum(x["chunks"] for x in res) / len(res)))

safe = a.model.replace(":", "_").replace("/", "_")
path = "/app/results/model_check_%s_c%d_%s.csv" % (safe, a.chunk_chars, order)
try:
    with open(path, "w", encoding="utf-8-sig", newline="") as f:
        wr = csv.DictWriter(f, fieldnames=list(res[0]))
        wr.writeheader()
        wr.writerows(res)
    print("сохранено:", path)
except PermissionError:
    print("файл занят, не перезаписан:", path)