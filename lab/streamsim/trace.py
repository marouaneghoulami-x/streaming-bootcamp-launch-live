"""Per-record TRACES for the animation of the Overview page: what each stage of the stream job did to a message.

Each company has a fixed list of stages, written as the PySpark Structured Streaming code that would do the same
thing. For a sample of records, the job stores the output of every stage; the processor writes the last ones to
dashboard/static/feed/<company>.json after each micro-batch, and the page animates them.
"""
import json
import os
import time
from collections import deque
from pathlib import Path

try:
    from zoneinfo import ZoneInfo
    TZ = ZoneInfo("Africa/Casablanca")
except Exception:  # no time zone database: local time
    TZ = None

FEED_DIR = Path(os.environ.get("FEED_DIR", Path(__file__).resolve().parents[1] / "dashboard" / "static" / "feed"))


def hms(t):
    if TZ is None:
        return time.strftime("%H:%M:%S", time.localtime(t))
    from datetime import datetime
    return datetime.fromtimestamp(t, TZ).strftime("%H:%M:%S")


def common_stages(topic):
    return [
        ("source", "readStream", f'spark.readStream.format("kafka").option("subscribe", "{topic}").load()'),
        ("parse", "from_json", '.select(from_json(col("value").cast("string"), schema).alias("e")).select("e.*")'),
        ("watermark", "withWatermark", '.withWatermark("event_time", "15 seconds")'),
    ]


STAGES = {
    "cdm": [("state", "state per card", '.groupByKey("card").applyInPandasWithState(...)  # last 5 min per card'),
            ("rule", "fraud rules", '.withColumn("block", (tx_60s >= 4) | (tests_abroad >= 2) & (amount >= 1000))'),
            ("window", "window aggregate", '.groupBy(window("event_time", "10 seconds")).agg(count("*"), '
                                           'sum("amount_mad"))'),
            ("sink", "writeStream", '.writeStream.outputMode("update").foreachBatch(to_serving_db).start()')],
    "orange": [("state", "state per cell", '.groupByKey("cell").applyInPandasWithState(...)  # last 3 reports'),
               ("rule", "degradation rule", '.withColumn("degraded", avg_drop_3 >= 5)  # 2+ in a city: page'),
               ("window", "window aggregate", '.groupBy(window("event_time", "10 seconds"), "city")'
                                              '.agg(avg("drop_rate_pct"))'),
               ("sink", "writeStream", '.writeStream.outputMode("update").foreachBatch(to_serving_db).start()')],
    "ocp": [("state", "state per asset", '.groupByKey("asset").applyInPandasWithState(...)  # EWMA + 30 s trend'),
            ("rule", "maintenance rule", '.withColumn("status", when(ewma >= 7.1, "ALARM")'
                                         '.when(ewma >= 4.5, "WARNING"))'),
            ("window", "window aggregate", '.groupBy(window("event_time", "10 seconds"), "asset")'
                                           '.agg(avg("vibration_mm_s"))'),
            ("sink", "writeStream", '.writeStream.outputMode("update").foreachBatch(to_serving_db).start()')],
    "oncf": [("state", "state per train", '.groupByKey("train").applyInPandasWithState(...)  # latest delay'),
             ("rule", "notification rule", '.filter(col("delay_min") >= 10)  # notify passengers once'),
             ("window", "window aggregate", '.groupBy(window("event_time", "10 seconds"), "line")'
                                            '.agg(avg("delay_min"))'),
             ("sink", "writeStream", '.writeStream.outputMode("update").foreachBatch(to_serving_db).start()')],
    "marjane": [("state", "state per shelf", '.groupByKey("store", "product").applyInPandasWithState(...)  '
                                             '# stock, sales 60 s'),
                ("rule", "stock-out rule", '.withColumn("refill", stock / units_per_min < 10)'),
                ("window", "window aggregate", '.groupBy(window("event_time", "10 seconds"), "store")'
                                               '.agg(sum(qty * unit_price))'),
                ("sink", "writeStream", '.writeStream.outputMode("update").foreachBatch(to_serving_db).start()')],
}


class Tracer:
    """Keeps the traces of the last records of one company (and the last ones that raised an alert)."""

    def __init__(self, company, topic):
        self.company, self.topic = company, topic
        self.stages = common_stages(topic) + STAGES[company]
        self.recent = deque(maxlen=40)
        self.alerts = deque(maxlen=5)

    def start(self, r, columns):
        """The 3 common stages; returns the dict of steps to complete with the company stages."""
        e = r["value"]
        value = {k: v for k, v in e.items() if not k.startswith("_")}
        steps = {
            "source": {"out": f"partition {r['partition']} · offset {r['offset']} · key {r['key']}", "status": "ok"},
            "parse": {"status": "ok", "out": " · ".join(f"{c}={_short(e.get(c))}" for c in columns)
                      + f" · event_time={hms(e['event_time'])}"},
        }
        return {"p": r["partition"], "o": r["offset"], "key": str(r["key"]), "value": value, "steps": steps,
                "alert": False}

    @staticmethod
    def watermark(rec, t, info):
        if info["late"]:
            rec["steps"]["watermark"] = {"status": "warn",
                                         "out": f"LATE: event {hms(t)} is older than the watermark {hms(info['wm'])} "
                                                f"→ ignored by the window aggregate"}
        else:
            rec["steps"]["watermark"] = {"status": "ok",
                                         "out": f"on time: event {hms(t)} ≥ watermark {hms(info['wm'])}"}

    @staticmethod
    def window(rec, info, label, unit=""):
        if info["late"]:
            rec["steps"]["window"] = {"status": "skip", "out": "skipped: the window is already closed (late event)"}
        else:
            v = info["value"]
            txt = f"{v:,.2f}" if isinstance(v, float) and not v.is_integer() else f"{v:,.0f}"
            rec["steps"]["window"] = {"status": "ok",
                                      "out": f"window [{hms(info['ws'])}, {hms(info['ws'] + 10)})"
                                             + (f" · {info['dim']}" if info["dim"] != "all" else "")
                                             + f" → {label} = {txt}{unit}"}

    def done(self, rec, alert_text=None):
        if alert_text:
            rec["alert"] = True
            rec["steps"]["sink"] = {"status": "alert", "out": f"window row upserted + ALERT written: {alert_text}"}
            self.alerts.append(rec)
        else:
            rec["steps"]["sink"] = {"status": "ok", "out": "window row upserted in the serving DB (update mode)"}
        self.recent.append(rec)

    def write(self, extra):
        FEED_DIR.mkdir(parents=True, exist_ok=True)
        payload = {"company": self.company, "topic": self.topic,
                   "stages": [{"id": i, "label": lab, "code": code} for i, lab, code in self.stages],
                   "records": list(self.recent), "alert_records": list(self.alerts), **extra}
        path = FEED_DIR / f"{self.company}.json"
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, default=str), encoding="utf-8")
        os.replace(tmp, path)


def _short(v):
    if isinstance(v, float):
        return f"{v:,.2f}"
    s = str(v)
    return s if len(s) <= 22 else s[:20] + "…"
