import json
import os
import sqlite3
import time


from sources import resolve


SCHEMA = """
CREATE TABLE IF NOT EXISTS sources (
 name TEXT, version INTEGER, spec TEXT NOT NULL, PRIMARY KEY(name,version));
CREATE TABLE IF NOT EXISTS subscriptions (name TEXT PRIMARY KEY, config TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS jobs (
 id INTEGER PRIMARY KEY, subscription TEXT, day TEXT, config TEXT, state TEXT DEFAULT 'queued',
 report TEXT, priority INTEGER DEFAULT 0, UNIQUE(subscription, day));
CREATE TABLE IF NOT EXISTS units (
 id INTEGER PRIMARY KEY, job INTEGER, role TEXT, paper TEXT DEFAULT '', state TEXT DEFAULT 'queued',
 attempt INTEGER DEFAULT 0, failures INTEGER DEFAULT 0, ready REAL DEFAULT 0, result TEXT,
 error TEXT, UNIQUE(job,role,paper));
CREATE TABLE IF NOT EXISTS attempts (
 unit INTEGER, number INTEGER, pid INTEGER, started REAL, deadline REAL, ended REAL,
 exit_code INTEGER, note TEXT, PRIMARY KEY(unit,number));
CREATE TABLE IF NOT EXISTS history (
 subscription TEXT, paper TEXT, job INTEGER, PRIMARY KEY(subscription,paper));
CREATE TABLE IF NOT EXISTS audit (
 id INTEGER PRIMARY KEY, job INTEGER, unit INTEGER, attempt INTEGER, op TEXT,
 target TEXT, outcome TEXT, elapsed_ms REAL, reason TEXT, created REAL);
"""


def encode(value):
    return json.dumps(value, ensure_ascii=False)


def connect(folder):
    db = sqlite3.connect(folder / "state.sqlite")
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript(SCHEMA)
    columns = {row[1] for row in db.execute("PRAGMA table_info(jobs)")}
    if "priority" not in columns:
        db.execute("ALTER TABLE jobs ADD COLUMN priority INTEGER DEFAULT 0")
    return db


def enqueue(db, config, day, priority=0):
    with db:
        version, _ = resolve(db, config["source"])
        config = dict(config, source_version=version)
        db.execute("INSERT OR IGNORE INTO jobs(subscription,day,config,priority) VALUES(?,?,?,?)",
                   (config["id"], day, encode(config), priority))
        job = db.execute("SELECT id FROM jobs WHERE subscription=? AND day=?", (config["id"], day)).fetchone()[0]
        db.execute("UPDATE jobs SET priority=MAX(priority,?) WHERE id=?", (priority, job))
        add_unit(db, job, "collect")
    return job


def add_unit(db, job, role, paper=""):
    db.execute("INSERT OR IGNORE INTO units(job,role,paper) VALUES(?,?,?)", (job, role, paper))


def refresh(db, job):
    states = {r[0] for r in db.execute("SELECT state FROM units WHERE job=?", (job,))}
    if "failed" in states:
        state = "failed"
    elif "running" in states:
        state = "running"
    elif "queued" in states:
        state = "queued"
    elif "retry" in states:
        state = "retry"
    else:
        state = "done"
    db.execute("UPDATE jobs SET state=? WHERE id=?", (state, job))


def recover(db):
    now = time.time()
    with db:
        db.execute("UPDATE attempts SET ended=?,note='主管重启，原退出码不可用' WHERE ended IS NULL", (now,))
        db.execute("UPDATE units SET state='queued',ready=0 WHERE state='running'")
        for row in db.execute("SELECT id FROM jobs WHERE state!='done'").fetchall():
            refresh(db, row[0])


def atomic_report(path, markdown):
    path.parent.mkdir(exist_ok=True)
    # Stable staging name allows the next attempt to reclaim a crash-left file.
    temp = path.with_suffix(".md.tmp")
    with temp.open("w", encoding="utf-8") as out:
        out.write(markdown)
        out.flush()
        os.fsync(out.fileno())
    os.replace(temp, path)
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def checkpoint(db, unit, result, data, folder):
    job, role = unit["job"], unit["role"]
    with db:
        updated = db.execute("""UPDATE units SET state='done',result=?,error=NULL
                                WHERE id=? AND attempt=? AND state='running'""",
                             (encode(result), unit["id"], unit["attempt"])).rowcount
        if not updated:
            raise ValueError("过期尝试")
        if role == "collect":
            add_unit(db, job, "select")
        elif role == "select":
            for p in result["selected"]:
                add_unit(db, job, "read", p["key"])
            if not result["selected"]:
                add_unit(db, job, "write")
        elif role == "read":
            pending = db.execute("SELECT 1 FROM units WHERE job=? AND role='read' AND state!='done'", (job,)).fetchone()
            if not pending:
                add_unit(db, job, "write")
        elif role == "write":
            path = folder / result["path"]
            atomic_report(path, result["markdown"])
            db.execute("UPDATE jobs SET report=? WHERE id=?", (result["path"], job))
            db.executemany("INSERT INTO history VALUES(?,?,?)",
                           [(data["subscription"], p["key"], job) for p in data["papers"]])
        refresh(db, job)
