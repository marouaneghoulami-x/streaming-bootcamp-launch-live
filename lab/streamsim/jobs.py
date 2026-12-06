"""The STREAM PROCESSING jobs, one per company: what Spark Structured Streaming would run, written in plain Python.

Each job receives the records of one micro-batch and keeps STATE between batches (per card, per cell, per asset...).
Aggregates use tumbling event-time windows of 10 s with a WATERMARK: an event older than (latest event time - 15 s)
is too late for its window and is counted as dropped, exactly like withWatermark() in Spark.
The `_truth` field of the simulated events is NEVER used by the rules: only to measure how well they did.
"""
import math
from collections import defaultdict, deque

from streamsim.catalog import COMPANIES
from streamsim.sink import Sink
from streamsim.trace import Tracer

WINDOW, WATERMARK = 10.0, 15.0


class Windows:
    """Tumbling event-time windows with a watermark (update mode: changed windows are re-written each batch)."""

    def __init__(self, company):
        self.company, self.max_t, self.late = company, 0.0, 0
        self.acc = defaultdict(lambda: [0.0, 0])  # (metric, dim, window_start) -> [sum, count]
        self.dirty = set()

    def watermark(self):
        return self.max_t - WATERMARK

    def add(self, t, metric, dim, value, how="sum"):
        self.max_t = max(self.max_t, t)
        ws = math.floor(t / WINDOW) * WINDOW
        info = {"late": ws + WINDOW < self.watermark(), "wm": self.watermark(), "ws": ws, "dim": dim}
        if info["late"]:
            self.late += 1
            return info
        a = self.acc[(metric, dim, ws, how)]
        a[0] += value
        a[1] += 1
        self.dirty.add((metric, dim, ws, how))
        info["value"] = a[0] / a[1] if how == "avg" else a[0]
        return info

    def flush(self, sink: Sink):
        for metric, dim, ws, how in self.dirty:
            s, n = self.acc[(metric, dim, ws, how)]
            sink.window(self.company, metric, dim, ws, s / n if how == "avg" else s)
        self.dirty.clear()
        old = self.watermark() - 120
        for k in [k for k in self.acc if k[2] < old]:
            del self.acc[k]


class CardFraudJob:
    company = "cdm"

    def __init__(self):
        self.w = Windows(self.company)
        self.tr = Tracer(self.company, COMPANIES[self.company]["topic"])
        self.recent = defaultdict(deque)  # card -> deque of (event_time, amount, country, channel)
        self.blocked = {}  # card -> block time
        self.k = defaultdict(float)
        self.incident_starts = {}

    def process(self, records, now, sink):
        for r in records:
            e = r["value"]
            t, card, amount = e["event_time"], e["card"], e["amount_mad"]
            fraud = e.get("_truth") == "fraud"
            rec = self.tr.start(r, ["card", "amount_mad", "merchant", "country", "channel"])
            info = self.w.add(t, "transactions", "all", 1)
            self.w.add(t, "volume_mad", "all", amount)
            self.tr.watermark(rec, t, info)
            self.tr.window(rec, info, "transactions")
            self.k["transactions"] += 1
            self.k["volume_mad"] += amount
            if fraud:
                self.k["fraud_total_mad"] += amount
                self.incident_starts.setdefault(card, e["_incident_start"])
            if card in self.blocked:
                self.w.add(t, "blocked_mad", "all", amount)
                self.k["blocked_mad"] += amount
                self.k["fraud_blocked_mad"] += amount if fraud else 0
                rec["steps"]["state"] = {"status": "alert", "out": f"card ****{card[-4:]} is BLOCKED since "
                                                                  f"{now - self.blocked[card]:.0f} s"}
                rec["steps"]["rule"] = {"status": "alert", "out": f"payment REFUSED: {amount:,.0f} MAD"}
                self.tr.done(rec, f"refused {amount:,.0f} MAD on a blocked card")
                continue
            if fraud:
                self.k["fraud_passed_mad"] += amount
            q = self.recent[card]
            q.append((t, amount, e["country"], e["channel"]))
            while q and q[0][0] < t - 300:
                q.popleft()
            last_minute = [x for x in q if x[0] >= t - 60]
            small_tests = [x for x in q if x[1] < 30 and x[2] != "MA"]
            rec["steps"]["state"] = {"status": "ok", "out": f"card ****{card[-4:]}: {len(last_minute)} tx in the "
                                                            f"last 60 s, {len(small_tests)} small test(s) abroad"}
            reason = None
            if len(last_minute) >= 4:
                reason = f"{len(last_minute)} transactions in 60 s (velocity)"
            elif len(small_tests) >= 2 and amount >= 1000 and e["country"] != "MA":
                reason = "small online tests abroad, then a large amount abroad"
            if reason:
                self.blocked[card] = now
                self.k["cards_blocked"] += 1
                start = self.incident_starts.get(card)
                if start:
                    self.k["last_latency_s"] = now - start
                sink.alert(self.company, t, "high", f"Card ****{card[-4:]} blocked",
                           f"{reason}: {e['merchant']}, {e['country']}, {amount:,.0f} MAD", amount)
                rec["steps"]["rule"] = {"status": "alert", "out": f"BLOCK the card: {reason}"}
                self.tr.done(rec, f"card ****{card[-4:]} blocked")
            else:
                rec["steps"]["rule"] = {"status": "ok", "out": "no rule matched → payment approved"}
                self.tr.done(rec)
        for card in [c for c, q in self.recent.items() if not q or q[-1][0] < now - 600]:
            del self.recent[card]
        self.w.flush(sink)
        k = self.k
        sink.kpis(self.company, {
            "transactions": k["transactions"], "volume_mad": k["volume_mad"], "cards_blocked": k["cards_blocked"],
            "fraud_blocked_mad": k["fraud_blocked_mad"], "fraud_passed_mad": k["fraud_passed_mad"],
            "fraud_total_mad": k["fraud_total_mad"], "last_latency_s": k["last_latency_s"],
            "late_dropped": self.w.late})
        return self.tr


class NetworkJob:
    company = "orange"

    def __init__(self):
        self.w = Windows(self.company)
        self.tr = Tracer(self.company, COMPANIES[self.company]["topic"])
        self.cells = {}  # cell -> latest record + history
        self.hist = defaultdict(lambda: deque(maxlen=3))
        self.city_alerted = {}
        self.first_bad = {}
        self.k = defaultdict(float)

    def process(self, records, now, sink):
        for r in records:
            e = r["value"]
            t = e["event_time"]
            rec = self.tr.start(r, ["cell", "city", "tech", "drop_rate_pct", "throughput_mbps", "users"])
            info = self.w.add(t, "drop_rate_pct", e["city"], e["drop_rate_pct"], "avg")
            self.w.add(t, "throughput_mbps", e["city"], e["throughput_mbps"], "avg")
            self.tr.watermark(rec, t, info)
            self.tr.window(rec, info, "avg dropped calls", " %")
            self.k["reports"] += 1
            self.hist[e["cell"]].append(e["drop_rate_pct"])
            avg = sum(self.hist[e["cell"]]) / len(self.hist[e["cell"]])
            e["status"] = "DEGRADED" if avg >= 5 else "ok"
            n_rep = len(self.hist[e["cell"]])
            rec["steps"]["state"] = {"status": "ok",
                                     "out": f"cell {e['cell']}: last {n_rep} reports average {avg:.1f} % dropped"}
            if e["status"] == "DEGRADED":
                rec["steps"]["rule"] = {"status": "alert", "out": f"cell DEGRADED (≥ 5 %) in {e['city']}: "
                                                                  "2+ degraded cells in a city → page the on-call"}
                self.tr.done(rec, f"{e['cell']} degraded")
            else:
                rec["steps"]["rule"] = {"status": "ok", "out": "cell healthy (< 5 % dropped calls)"}
                self.tr.done(rec)
            if e["drop_rate_pct"] >= 5:
                self.first_bad.setdefault(e["city"], t)
            self.cells[e["cell"]] = e
        by_city = defaultdict(list)
        for c in self.cells.values():
            by_city[c["city"]].append(c)
        for city, cells in by_city.items():
            bad = [c for c in cells if c["status"] == "DEGRADED"]
            if len(bad) >= 2 and city not in self.city_alerted:
                self.city_alerted[city] = now
                users = sum(c["users"] for c in bad)
                self.k["incidents"] += 1
                self.k["last_mttd_s"] = now - self.first_bad.get(city, now)
                sink.alert(self.company, self.first_bad.get(city, now), "high", f"Cell cluster degraded in {city}",
                           f"{len(bad)} cells, dropped calls {max(c['drop_rate_pct'] for c in bad):.0f}%, "
                           f"{users:,} users affected: on-call engineer paged", users)
            if not bad and city in self.city_alerted:
                del self.city_alerted[city]
                self.first_bad.pop(city, None)
        bad_all = [c for c in self.cells.values() if c["status"] == "DEGRADED"]
        self.w.flush(sink)
        sink.live(self.company, {c["cell"]: {k: c[k] for k in ("cell", "city", "tech", "users", "drop_rate_pct",
                                                                "throughput_mbps", "status")}
                                 for c in self.cells.values()})
        sink.kpis(self.company, {"cells": len(self.cells), "cells_degraded": len(bad_all),
                                 "users_affected": sum(c["users"] for c in bad_all), "incidents": self.k["incidents"],
                                 "last_mttd_s": self.k["last_mttd_s"], "reports": self.k["reports"],
                                 "late_dropped": self.w.late})
        return self.tr


class MaintenanceJob:
    company = "ocp"
    FAIL = 11.0  # mm/s: illustrative breakdown level for the demo

    def __init__(self):
        self.w = Windows(self.company)
        self.tr = Tracer(self.company, COMPANIES[self.company]["topic"])
        self.assets = {}
        self.hist = defaultdict(lambda: deque(maxlen=15))  # last 30 s of (t, ewma)
        self.level = {}
        self.k = defaultdict(float)

    def process(self, records, now, sink):
        for r in records:
            e = r["value"]
            a, t = e["asset"], e["event_time"]
            prev = self.assets.get(a, {}).get("ewma", e["vibration_mm_s"])
            ewma = 0.4 * e["vibration_mm_s"] + 0.6 * prev
            self.hist[a].append((t, ewma))
            h = self.hist[a]
            slope = 0.0
            if len(h) >= 5:
                mt = sum(x for x, _ in h) / len(h)
                mv = sum(v for _, v in h) / len(h)
                den = sum((x - mt) ** 2 for x, _ in h)
                slope = sum((x - mt) * (v - mv) for x, v in h) / den if den else 0.0
            ttf = (self.FAIL - ewma) / slope if slope > 0.02 and ewma < self.FAIL else None
            status = "ALARM" if ewma >= 7.1 else ("WARNING" if ewma >= 4.5 else "ok")
            rec = self.tr.start(r, ["asset", "site", "vibration_mm_s", "temperature_c", "pressure_bar"])
            info = self.w.add(t, "vibration_mm_s", a, e["vibration_mm_s"], "avg")
            self.tr.watermark(rec, t, info)
            self.tr.window(rec, info, "avg vibration", " mm/s")
            rec["steps"]["state"] = {"status": "ok", "out": f"{a}: EWMA {ewma:.2f} mm/s, trend "
                                                            f"{slope * 60:+.2f} mm/s per min"}
            rec["steps"]["rule"] = {"status": "ok" if status == "ok" else ("warn" if status == "WARNING" else "alert"),
                                    "out": f"status {status}" + (f" · breakdown predicted in {ttf:.0f} s" if ttf
                                                                 else "")}
            self.assets[a] = {"site": e["site"], "asset": a, "vibration_mm_s": round(e["vibration_mm_s"], 2),
                              "ewma": round(ewma, 2), "temperature_c": e["temperature_c"],
                              "trend_mm_s_per_min": round(slope * 60, 2), "status": status,
                              "predicted_failure_s": round(ttf) if ttf else None}
            old = self.level.get(a, "ok")
            if status != old and status != "ok":
                self.k["alerts"] += 1
                if status == "WARNING":
                    self.k["warnings"] += 1
                    self.k["last_lead_s"] = ttf or 0
                sink.alert(self.company, t, "medium" if status == "WARNING" else "high",
                           f"{a} ({e['site']}): vibration {status.lower()}",
                           f"{ewma:.1f} mm/s, rising {slope * 60:.1f} mm/s per min"
                           + (f", breakdown predicted in {ttf:.0f} s: plan the intervention" if ttf else ""), ttf or 0)
                self.tr.done(rec, f"{a}: vibration {status.lower()}")
            else:
                self.tr.done(rec)
            self.level[a] = status
        self.w.flush(sink)
        sink.live(self.company, self.assets)
        sink.kpis(self.company, {"assets": len(self.assets),
                                 "assets_at_risk": sum(1 for v in self.assets.values() if v["status"] != "ok"),
                                 "warnings": self.k["warnings"], "alerts": self.k["alerts"],
                                 "last_lead_s": self.k["last_lead_s"], "late_dropped": self.w.late})
        return self.tr


class TrainJob:
    company = "oncf"

    def __init__(self):
        self.w = Windows(self.company)
        self.tr = Tracer(self.company, COMPANIES[self.company]["topic"])
        self.trains = {}
        self.notified = set()
        self.line_alerted = set()
        self.k = defaultdict(float)

    def process(self, records, now, sink):
        for r in records:
            e = r["value"]
            t = e["event_time"]
            rec = self.tr.start(r, ["train", "line", "next_station", "delay_min", "passengers"])
            info = self.w.add(t, "avg_delay_min", e["line"], e["delay_min"], "avg")
            self.tr.watermark(rec, t, info)
            self.tr.window(rec, info, "avg delay", " min")
            prev = self.trains.get(e["train"], {}).get("delay_min")
            rec["steps"]["state"] = {"status": "ok", "out": f"{e['train']}: delay {e['delay_min']:.1f} min"
                                                            + (f" (was {prev:.1f})" if prev is not None else "")}
            self.trains[e["train"]] = e
            alert_text = None
            if e["delay_min"] >= 10 and e["train"] not in self.notified:
                alert_text = f"notify {e['passengers']} passengers of {e['train']}"
                rec["steps"]["rule"] = {"status": "alert", "out": f"delay ≥ 10 min → {alert_text}"}
            elif e["train"] in self.notified:
                rec["steps"]["rule"] = {"status": "warn", "out": "still delayed, passengers already notified"}
            else:
                rec["steps"]["rule"] = {"status": "ok", "out": "delay < 10 min: nothing to notify"}
            self.tr.done(rec, alert_text)
            if e["delay_min"] >= 10 and e["train"] not in self.notified:
                self.notified.add(e["train"])
                self.k["passengers_notified"] += e["passengers"]
                self.k["notifications"] += 1
                self.k["last_notify_s"] = now - t
                sink.alert(self.company, t, "medium", f"{e['train']} delayed {e['delay_min']:.0f} min",
                           f"{e['line']}, next stop {e['next_station']}: push notification to "
                           f"{e['passengers']} passengers + station boards updated", e["passengers"])
            if e["delay_min"] < 5:
                self.notified.discard(e["train"])
        by_line = defaultdict(list)
        for tr in self.trains.values():
            by_line[tr["line"]].append(tr)
        for line, trs in by_line.items():
            late = [x for x in trs if x["delay_min"] >= 10]
            if len(late) >= 3 and line not in self.line_alerted:
                self.line_alerted.add(line)
                sink.alert(self.company, max(x["event_time"] for x in late), "high", f"Disruption on {line}",
                           f"{len(late)} trains delayed 10+ min: activate the incident plan, inform connections",
                           sum(x["passengers"] for x in late))
            if not late:
                self.line_alerted.discard(line)
        self.w.flush(sink)
        on_time = [x for x in self.trains.values() if x["delay_min"] < 5]
        sink.live(self.company, {k: {f: v[f] for f in ("train", "line", "next_station", "delay_min", "passengers")}
                                 for k, v in self.trains.items()})
        sink.kpis(self.company, {"trains": len(self.trains),
                                 "on_time_pct": 100 * len(on_time) / max(1, len(self.trains)),
                                 "passengers_notified": self.k["passengers_notified"],
                                 "notifications": self.k["notifications"], "last_notify_s": self.k["last_notify_s"],
                                 "late_dropped": self.w.late})
        return self.tr


class StockJob:
    company = "marjane"
    DEMO_SPEED = 60  # the demo store sells ~60x faster than a real one, so that a promo empties a shelf in minutes
    MINUTES_EMPTY_BATCH, MINUTES_EMPTY_STREAMING = 120, 15  # assumption: shelf empty until noticed vs refilled

    def __init__(self):
        self.w = Windows(self.company)
        self.tr = Tracer(self.company, COMPANIES[self.company]["topic"])
        self.stock = {}  # (store, product) -> {"count": units at the last count, "sold": units sold since}
        self.sales = defaultdict(deque)  # (store, product) -> (event_time, qty) over the last 60 s
        self.price = {}
        self.alerted = set()
        self.k = defaultdict(float)

    def process(self, records, now, sink):
        for r in records:
            e = r["value"]
            key, t = (e["store"], e["product"]), e["event_time"]
            if e["type"] == "stock_count":
                self.stock[key] = {"count": e["units"], "sold": 0}
                self.alerted.discard(key)
                rec = self.tr.start(r, ["type", "store", "product", "units"])
                rec["steps"]["watermark"] = {"status": "ok", "out": f"stock count at {e['store']}"}
                rec["steps"]["state"] = {"status": "ok", "out": f"state RESET: stock = {e['units']} units, sold = 0"}
                rec["steps"]["rule"] = {"status": "ok", "out": "not a sale: no rule to apply"}
                rec["steps"]["window"] = {"status": "skip", "out": "not a sale: no window update"}
                self.tr.done(rec)
                continue
            amount = e["qty"] * e["unit_price"]
            rec = self.tr.start(r, ["store", "product", "qty", "unit_price"])
            info = self.w.add(t, "sales_mad", e["store"], amount)
            self.w.add(t, "sales_mad", "All stores", amount)
            self.tr.watermark(rec, t, info)
            self.tr.window(rec, info, "sales", " MAD")
            self.k["sales_mad"] += amount
            self.k["lines"] += 1
            self.price[key] = e["unit_price"]
            if key in self.stock:
                self.stock[key]["sold"] += e["qty"]
            q = self.sales[key]
            q.append((t, e["qty"]))
            st = self.stock.get(key)
            per_min = sum(x[1] for x in q if x[0] >= t - 60)
            left = max(0, st["count"] - st["sold"]) if st else None
            if left is None:
                rec["steps"]["state"] = {"status": "warn", "out": "no stock count yet for this shelf"}
                rec["steps"]["rule"] = {"status": "skip", "out": "cannot predict without a stock count"}
            else:
                minutes = left / per_min if per_min else None
                rec["steps"]["state"] = {"status": "ok", "out": f"{left} left · {per_min} units sold in the last 60 s"}
                if minutes is not None and minutes < 10 and per_min >= 20:
                    rec["steps"]["rule"] = {"status": "alert", "out": f"stock-out in {minutes:.1f} min → refill now"}
                else:
                    rec["steps"]["rule"] = {"status": "ok",
                                            "out": "enough stock" + (f" ({minutes:.0f} min)" if minutes else "")}
            self.tr.done(rec, "refill request" if rec["steps"]["rule"]["status"] == "alert" else None)
        board = {}
        for key, st in self.stock.items():
            q = self.sales[key]
            while q and q[0][0] < now - 60:
                q.popleft()
            per_min = sum(x[1] for x in q)  # units sold in the last 60 s
            left = max(0, st["count"] - st["sold"])
            minutes = left / per_min if per_min else None
            if minutes is not None and minutes < 10 and per_min >= 20 and key not in self.alerted:
                self.alerted.add(key)
                real_per_min = per_min / self.DEMO_SPEED
                lost = real_per_min * (self.MINUTES_EMPTY_BATCH - self.MINUTES_EMPTY_STREAMING) * self.price.get(key, 0)
                self.k["stockout_alerts"] += 1
                self.k["lost_sales_avoided_mad"] += lost
                sink.alert(self.company, now, "high", f"Stock-out in {minutes:.1f} min: {key[1]}",
                           f"{key[0]}: {per_min} units/min, {left} left: replenish from the back store now", lost)
            if per_min >= 20 or left < 300:
                board[f"{key[0]}|{key[1]}"] = {"store": key[0], "product": key[1], "units_left": left,
                                               "units_per_min": per_min,
                                               "minutes_left": round(minutes, 1) if minutes is not None else None}
        self.w.flush(sink)
        sink.live(self.company, board, replace=True)
        sink.kpis(self.company, {"sales_mad": self.k["sales_mad"], "lines": self.k["lines"],
                                 "stockout_alerts": self.k["stockout_alerts"],
                                 "lost_sales_avoided_mad": self.k["lost_sales_avoided_mad"],
                                 "late_dropped": self.w.late})
        return self.tr


JOBS = {j.company: j for j in (CardFraudJob, NetworkJob, MaintenanceJob, TrainJob, StockJob)}
