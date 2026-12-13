import argparse
import json
import re
import decide as D

ap = argparse.ArgumentParser()
ap.add_argument("ids", nargs="+", type=int)
ap.add_argument("--file", default="/app/data/batch.jsonl")
ap.add_argument("--model", default=D.MODEL)
ap.add_argument("--chunk-chars", type=int, default=D.CHUNK_CHARS)
a = ap.parse_args()

rows = {}
for x in open(a.file, encoding="utf-8"):
    r = json.loads(x)
    rows[r["vacancy_id"]] = r
KW = re.compile(r"удал[её]нн\w*|дистанц\w*|remote|гибрид\w*|hybrid|офис\w*|office|on-?site|формат\w* работы|график\w*", re.I)
VARIANTS = {"F": ["format"], "FG": ["format", "grade"], "GF": ["grade", "format"]}


def fmt_line(ans):
    p = ans["format"]["probabilities"]
    best = max(p, key=p.get)
    return "%s(%.2f) [office %.2f hybrid %.2f remote %.2f unspec %.2f]" % (best, p[best], p.get("office", 0), p.get("hybrid", 0), p.get("remote", 0), p.get("unspecified", 0))


def run(name, text, keys):
    return D.ask(D.make_state(name, text), {k: D.QUESTIONS[k] for k in keys}, a.model)


for vid in a.ids:
    r = rows[vid]
    text = r["description"]
    print("vacancy_id=%d | %s | %d симв." % (vid, r["name"], len(text)))
    print("   где в тексте говорится про формат/график (контекст +-90 симв.):")
    for m in KW.finditer(text):
        s, e = max(0, m.start() - 90), min(len(text), m.end() + 90)
        print("  [%5d] ...%s..." % (m.start(), text[s:e].replace("\n", " ")))
    print("   по целому тексту:")
    for v, keys in VARIANTS.items():
        print("  %-3s %s" % (v, fmt_line(run(r["name"], text, keys))), flush=True)
    chunks = D.split_chunks(text, a.chunk_chars)
    for i, ch in enumerate(chunks, 1):
        kws = sorted({w.lower() for w in KW.findall(ch)})
        print("   кусок %d/%d (%d симв.), слова: %s" % (i, len(chunks), len(ch), ", ".join(kws) or "-"))
        for v, keys in VARIANTS.items():
            print("  %-3s %s" % (v, fmt_line(run(r["name"], ch, keys))), flush=True)