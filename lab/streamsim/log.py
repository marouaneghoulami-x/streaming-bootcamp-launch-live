"""A tiny, file-based stand-in for Kafka: topics, partitions, offsets, consumer groups, lag.

This is a SIMULATION for a laptop demo, not a broker. It keeps the ideas that matter:
  - a topic is split into partitions; each partition is an append-only log (here: one JSON line per record)
  - a record with the same key always lands in the same partition (so per-key order is kept)
  - a record's offset is its position in its partition
  - a consumer group remembers, per partition, the next offset to read (the committed offset)
  - lag = end offset - committed offset: how far behind the consumer is
"""
import json
import os
import zlib
from pathlib import Path

DATA = Path(os.environ.get("STREAM_DIR", "data"))


class Topic:
    def __init__(self, name, partitions=3):
        self.name = name
        self.partitions = partitions
        self.dir = DATA / "topics" / name
        self.dir.mkdir(parents=True, exist_ok=True)
        self._last = {}
        meta = self.dir / "meta.json"
        if meta.exists():
            self.partitions = json.loads(meta.read_text())["partitions"]
        else:
            meta.write_text(json.dumps({"partitions": partitions}))

    def path(self, p):
        return self.dir / f"partition-{p}.log"

    def partition_for(self, key):
        return zlib.crc32(str(key).encode()) % self.partitions

    def end_offsets(self):
        out = {}
        for p in range(self.partitions):
            try:
                out[p] = int((self.dir / f"partition-{p}.end").read_text())
            except (OSError, ValueError):  # not created yet, or being replaced right now
                out[p] = self._last.get(p, 0)
        self._last = out
        return out


class Producer:
    """Appends records; keeps the end offset of each partition in a small side file (what a broker would track)."""

    def __init__(self):
        self.files, self.ends = {}, {}

    def send(self, topic, key, value):
        p = topic.partition_for(key)
        k = (topic.name, p)
        if k not in self.files:
            self.files[k] = open(topic.path(p), "a", encoding="utf-8")
            end = topic.dir / f"partition-{p}.end"
            self.ends[k] = int(end.read_text()) if end.exists() else 0
        self.files[k].write(json.dumps({"key": key, "value": value}, separators=(",", ":")) + "\n")
        self.ends[k] += 1

    def flush(self, topics):
        by_name = {t.name: t for t in topics}
        for (name, p), f in self.files.items():
            f.flush()
            end = by_name[name].dir / f"partition-{p}.end"
            tmp = end.with_suffix(".tmp")
            tmp.write_text(str(self.ends[(name, p)]))
            os.replace(tmp, end)  # atomic: a reader never sees a half-written file


class Consumer:
    """Reads new records of a topic from the committed position; commit() saves the position (after the sink)."""

    def __init__(self, topic, group):
        self.topic = topic
        self.ckpt = DATA / "checkpoints" / group / f"{topic.name}.json"
        self.ckpt.parent.mkdir(parents=True, exist_ok=True)
        self.pos = json.loads(self.ckpt.read_text()) if self.ckpt.exists() else {}
        self.pending = None

    def poll(self, max_records=5000):
        records, new_pos = [], {}
        for p in range(self.topic.partitions):
            st = self.pos.get(str(p), {"offset": 0, "byte": 0})
            offset, byte = st["offset"], st["byte"]
            path = self.topic.path(p)
            if path.exists():
                with open(path, "rb") as f:
                    f.seek(byte)
                    for raw in f:
                        if not raw.endswith(b"\n") or len(records) >= max_records:
                            break  # a half-written line: read it next time
                        rec = json.loads(raw)
                        rec.update(partition=p, offset=offset)
                        records.append(rec)
                        offset += 1
                        byte += len(raw)
            new_pos[str(p)] = {"offset": offset, "byte": byte}
        self.pending = new_pos
        return records

    def commit(self):
        if self.pending is not None:
            self.pos = self.pending
            tmp = self.ckpt.with_suffix(".tmp")
            tmp.write_text(json.dumps(self.pos))
            os.replace(tmp, self.ckpt)

    def committed(self):
        return {int(p): v["offset"] for p, v in self.pos.items()}
