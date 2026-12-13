import os
import re
import time
import requests

OLLAMA_URL = os.environ.get("OLLAMA_URL", "http://host.docker.internal:11434").rstrip("/")
MODEL = os.environ.get("MODEL", "hf.co/zaharinea/T-Decision-1-2B-SystemOne-GGUF:Q4_K_M")
MODEL_LABEL = os.environ.get("MODEL_LABEL", MODEL)
CHUNK_CHARS = int(os.environ.get("CHUNK_CHARS", "2000"))
MIN_P = float(os.environ.get("MIN_P", "0.6"))
KEEP_ALIVE = os.environ.get("KEEP_ALIVE", "60m")

GRADES = ["junior", "middle", "senior", "lead"]
FORMAT_RU = {"office": "офис", "hybrid": "гибрид", "remote": "удалённо", "unspecified": "не указано"}

QUESTIONS = {
    "grade": {
        "type": "choice",
        "instructions": ("Какой уровень (грейд) специалиста нужен на этой вакансии? "
                         "Если грейд не назван прямо, оцени его по требуемому опыту и ответственности."),
        "criteria": {
            "junior": "Начинающий специалист: junior, стажёр, без опыта или опыт до 1 года",
            "middle": "Специалист среднего уровня: middle, работает самостоятельно, опыт примерно 2-4 года",
            "senior": "Опытный специалист: senior, ведущий разработчик, опыт от 5 лет, принимает архитектурные решения",
            "lead": "Руководитель: lead, team lead, тимлид, технический лидер или руководитель группы",
        },
    },
    "format": {
        "type": "choice",
        "instructions": ("Какой формат работы предлагает работодатель: офис, гибрид или удалённо? "
                         "Если формат в тексте не указан, выбери unspecified."),
        "criteria": {
            "office": "Работа только в офисе, удалённой работы нет",
            "hybrid": "Гибридный формат: часть времени в офисе, часть удалённо, либо можно выбирать",
            "remote": "Полностью удалённая работа из любого места",
            "unspecified": "Формат работы в тексте не указан",
        },
    },
}

QUESTIONS = {k: QUESTIONS[k] for k in ("grade", "format")}


class ContextTooLong(Exception):
    pass


def make_state(name, text):
    return "Название вакансии: %s\n\nОписание: %s" % (name, text)


def ask(state, questions=None, model=None):
    body = {"model": model or MODEL, "state": state, "questions": questions or QUESTIONS, "keep_alive": KEEP_ALIVE}
    r = requests.post(OLLAMA_URL + "/v1/systemone", json=body, timeout=900)
    if r.status_code == 400 and "context" in r.text.lower():
        raise ContextTooLong(r.text[:200])
    r.raise_for_status()
    return r.json()["answers"]


_SPLIT = re.compile(r"(?<=[.!?;:])\s+|\n+")


def split_chunks(text, max_chars=None):
    max_chars = max_chars or CHUNK_CHARS
    text = (text or "").strip()
    if len(text) <= max_chars:
        return [text]
    chunks, cur = [], ""
    for p in (x.strip() for x in _SPLIT.split(text) if x and x.strip()):
        while len(p) > max_chars:
            if cur:
                chunks.append(cur)
                cur = ""
            chunks.append(p[:max_chars])
            p = p[max_chars:]
        if cur and len(cur) + 1 + len(p) > max_chars:
            chunks.append(cur)
            cur = p
        else:
            cur = (cur + " " + p).strip()
    if cur:
        chunks.append(cur)
    return chunks


def ask_chunk(name, chunk, model=None, questions=None, depth=0):
    try:
        return [ask(make_state(name, chunk), questions, model)]
    except ContextTooLong:
        if depth >= 3 or len(chunk) < 400:
            raise
        h = len(chunk) // 2
        return (ask_chunk(name, chunk[:h], model, questions, depth + 1) + ask_chunk(name, chunk[h:], model, questions, depth + 1))


def merge_grade(answers):
    tot, wsum = {g: 0.0 for g in GRADES}, 0.0
    for a in answers:
        g = a["grade"]
        w = max(g.get("confidence", 0.0), 0.05)
        for k in GRADES:
            tot[k] += w * g["probabilities"].get(k, 0.0)
        wsum += w
    probs = {k: v / wsum for k, v in tot.items()}
    best = max(GRADES, key=lambda k: probs[k])
    return best, probs[best]


def vote_format(a, min_p=None):
    p = a["format"]["probabilities"]
    best = max(p, key=p.get)
    return best if (best != "unspecified" and p[best] >= (MIN_P if min_p is None else min_p)) else None


def merge_format(answers, min_p=None):
    if len(answers) == 1:
        p = answers[0]["format"]["probabilities"]
        return max(p, key=p.get)
    votes = {v for v in (vote_format(a, min_p) for a in answers) if v}
    if "hybrid" in votes or {"remote", "office"} <= votes:
        return "hybrid"
    if "remote" in votes:
        return "remote"
    if "office" in votes:
        return "office"
    return "unspecified"


def analyze(name, description, model=None):
    t0 = time.perf_counter()
    answers = []
    for ch in split_chunks(description):
        answers += ask_chunk(name, ch, model)
    grade, gconf = merge_grade(answers)
    return {"grade": grade, "grade_confidence": round(gconf, 4),
            "work_format": FORMAT_RU[merge_format(answers)],
            "n_chunks": len(answers), "latency_ms": int((time.perf_counter() - t0) * 1000)}