"""The PRODUCERS: the systems of the 5 companies publish their events into the (simulated) topics, forever.

    python -m streamsim.producer            (STREAM_DIR=data by default)

Incidents: one company at a time, every AUTO_INCIDENT_SECONDS (0 = off), or on demand from the dashboard
(the "Inject an incident" button writes data/control/<company>.inject).
"""
import json
import os
import time

from streamsim.catalog import COMPANIES
from streamsim.log import DATA, Producer, Topic
from streamsim.sources import make_sources

TICK = 0.25
AUTO = float(os.environ.get("AUTO_INCIDENT_SECONDS", "70"))


def main():
    sources = make_sources()
    topics = {c: Topic(COMPANIES[c]["topic"], partitions=3) for c in sources}
    control = DATA / "control"
    control.mkdir(parents=True, exist_ok=True)
    prod = Producer()
    order, next_auto, k = list(sources), time.time() + 20, 0
    sent, last_report, last = 0, time.time(), time.time()
    print(f"producing to {DATA / 'topics'}: {', '.join(t.name for t in topics.values())}", flush=True)
    while True:
        now = time.time()
        dt, last = now - last, now
        for f in control.glob("*.inject"):
            c = f.stem
            f.unlink(missing_ok=True)
            if c in sources:
                sources[c].inject(now)
                print(f"incident injected on demand: {COMPANIES[c]['name']}", flush=True)
        if AUTO and now >= next_auto:
            c = order[k % len(order)]
            k += 1
            sources[c].inject(now)
            next_auto = now + AUTO
            print(f"automatic incident: {COMPANIES[c]['name']}", flush=True)
        for c, src in sources.items():
            for key, event in src.tick(now, dt):
                prod.send(topics[c], key, event)
                sent += 1
        prod.flush(topics.values())
        if now - last_report >= 5:
            rate = sent / (now - last_report)
            (DATA / "producer.json").write_text(json.dumps({"events_per_s": round(rate, 1), "ts": now}))
            print(f"{rate:6.1f} events/s", flush=True)
            sent, last_report = 0, now
        time.sleep(max(0.0, TICK - (time.time() - now)))


if __name__ == "__main__":
    main()
