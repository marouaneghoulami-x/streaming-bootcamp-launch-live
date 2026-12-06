"""The STREAM PROCESSOR: a micro-batch loop, the way Spark Structured Streaming works.

    python -m streamsim.processor           (TRIGGER_SECONDS=2 by default)

Every trigger: read the new records of each topic from the committed offsets -> run the job of the company
(stateful rules + event-time windows) -> write the results to the serving DB -> THEN commit the offsets.
Commit after the write = at-least-once: if the processor crashes in between, the batch is replayed on restart.
"""
import os
import time

from streamsim.catalog import COMPANIES
from streamsim.jobs import JOBS
from streamsim.log import Consumer, Topic
from streamsim.sink import Sink, connect
from streamsim.trace import hms

TRIGGER = float(os.environ.get("TRIGGER_SECONDS", "2"))
GROUP = "stream-processor"


def main():
    con = connect()
    jobs = {c: JOBS[c]() for c in COMPANIES}
    topics = {c: Topic(COMPANIES[c]["topic"], partitions=3) for c in COMPANIES}
    consumers = {c: Consumer(topics[c], GROUP) for c in COMPANIES}
    batch_id = (con.execute("SELECT max(batch_id) FROM batches").fetchone()[0] or 0)
    print(f"processing every {TRIGGER}s, consumer group '{GROUP}'", flush=True)
    while True:
        start = time.time()
        batch_id += 1
        sink, n, per_topic, tracers = Sink(), 0, {}, {}
        for c, job in jobs.items():
            records = consumers[c].poll()
            n += len(records)
            per_topic[c] = len(records)
            tracers[c] = job.process(records, start, sink)
        late = sum(j.w.late for j in jobs.values())
        duration = (time.time() - start) * 1000
        sink.batch(batch_id, n, duration, late)
        sink.write(con)                       # 1. results are safely stored...
        for c, cons in consumers.items():     # 2. ...then the offsets are committed
            cons.commit()
            ends = topics[c].end_offsets()
            tail = Sink()
            tail.offsets(topics[c].name, ends, cons.committed())
            tail.write(con)
            tracers[c].write({                # 3. the feed of the animation (Overview page)
                "name": COMPANIES[c]["name"], "icon": COMPANIES[c]["icon"], "domain": COMPANIES[c]["domain"],
                "batch_id": batch_id, "batch_records": per_topic[c], "trigger_s": TRIGGER, "ts": time.time(),
                "end_offsets": ends, "committed": cons.committed(),
                "watermark": hms(jobs[c].w.watermark()) if jobs[c].w.max_t else None})
        if batch_id % 30 == 0:  # retention: the dashboard only shows the last minutes
            with con:
                con.execute("DELETE FROM windows WHERE window_start < ?", (start - 1800,))
                con.execute("DELETE FROM batches WHERE batch_id < ?", (batch_id - 300,))
                con.execute("DELETE FROM alerts WHERE id NOT IN (SELECT id FROM alerts ORDER BY id DESC LIMIT 1000)")
        print(f"batch {batch_id}: {n} records in {duration:.0f} ms", flush=True)
        time.sleep(max(0.0, TRIGGER - (time.time() - start)))


if __name__ == "__main__":
    main()
