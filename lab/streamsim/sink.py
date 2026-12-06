"""The SERVING layer: results of the stream jobs in a SQLite file read by the dashboard (one writer, many readers)."""
import json
import sqlite3
import time

from streamsim.log import DATA

SCHEMA = """
CREATE TABLE IF NOT EXISTS windows (company TEXT, metric TEXT, dim TEXT, window_start REAL, value REAL,
                                    PRIMARY KEY (company, metric, dim, window_start));
CREATE TABLE IF NOT EXISTS alerts (id INTEGER PRIMARY KEY AUTOINCREMENT, company TEXT, detected_at REAL,
                                   event_time REAL, severity TEXT, title TEXT, detail TEXT, impact REAL);
CREATE TABLE IF NOT EXISTS kpis (company TEXT, name TEXT, value REAL, PRIMARY KEY (company, name));
CREATE TABLE IF NOT EXISTS live (company TEXT, key TEXT, payload TEXT, PRIMARY KEY (company, key));
CREATE TABLE IF NOT EXISTS offsets (topic TEXT, partition INTEGER, end_offset INTEGER, committed INTEGER,
                                    PRIMARY KEY (topic, partition));
CREATE TABLE IF NOT EXISTS batches (batch_id INTEGER PRIMARY KEY, ts REAL, records INTEGER, duration_ms REAL,
                                    late_dropped INTEGER);
"""


def connect(readonly=False):
    path = DATA / "serving.db"
    if readonly:
        con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5, check_same_thread=False)
    else:
        con = sqlite3.connect(path, timeout=10)
        con.execute("PRAGMA journal_mode=WAL")
        con.executescript(SCHEMA)
    return con


class Sink:
    """Collects the writes of one micro-batch; write() applies them in ONE transaction."""

    def __init__(self):
        self.ops = []

    def window(self, company, metric, dim, ws, value):
        self.ops.append(("INSERT OR REPLACE INTO windows VALUES (?,?,?,?,?)", (company, metric, dim, ws, value)))

    def alert(self, company, event_time, severity, title, detail, impact=0.0):
        self.ops.append(("INSERT INTO alerts (company, detected_at, event_time, severity, title, detail, impact) "
                         "VALUES (?,?,?,?,?,?,?)", (company, time.time(), event_time, severity, title, detail, impact)))

    def kpis(self, company, values):
        for k, v in values.items():
            self.ops.append(("INSERT OR REPLACE INTO kpis VALUES (?,?,?)", (company, k, float(v or 0))))

    def live(self, company, rows, replace=False):
        if replace:
            self.ops.append(("DELETE FROM live WHERE company = ?", (company,)))
        for k, v in rows.items():
            self.ops.append(("INSERT OR REPLACE INTO live VALUES (?,?,?)", (company, k, json.dumps(v))))

    def offsets(self, topic, ends, committed):
        for p, end in ends.items():
            self.ops.append(("INSERT OR REPLACE INTO offsets VALUES (?,?,?,?)", (topic, p, end, committed.get(p, 0))))

    def batch(self, batch_id, records, duration_ms, late):
        self.ops.append(("INSERT OR REPLACE INTO batches VALUES (?,?,?,?,?)",
                         (batch_id, time.time(), records, duration_ms, late)))

    def write(self, con):
        with con:
            for sql, args in self.ops:
                con.execute(sql, args)
        self.ops = []
