import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from jsonschema import Draft202012Validator

BOOT = os.environ.get("KAFKA_BOOTSTRAP", "kafka:19092")
SFX = os.environ.get("SFX", "")
TOPIC_VAC = "vacancies" + SFX
TOPIC_ANS = "answers" + SFX
GROUP_MODEL = "decision-service" + SFX
GROUP_SINK = "iceberg-sink" + SFX
TABLE = "gold.vacancy_answers" + SFX


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def load_validator(name):
    with open("/app/schemas/%s.schema.json" % name, encoding="utf-8") as f:
        return Draft202012Validator(json.load(f))


def setup_logging(name):
    os.makedirs("/app/logs", exist_ok=True)
    log = logging.getLogger(name)
    log.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)sZ [%(name)s] %(message)s", "%Y-%m-%dT%H:%M:%S")
    fmt.converter = time.gmtime
    for h in (logging.StreamHandler(sys.stdout), logging.FileHandler("/app/logs/%s%s.log" % (name, SFX), encoding="utf-8")):
        h.setFormatter(fmt)
        log.addHandler(h)
    return log