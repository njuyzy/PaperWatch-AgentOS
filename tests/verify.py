"""Run real-source acceptance; --recovery also exercises process restarts."""
import argparse
import asyncio
import contextlib
import json
import os
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from papers import ROOT, validate_card
from sources import prepare, register
from storage import connect, enqueue
from supervisor import Supervisor
from .verify_sources import CASES, DAY, subscription


async def permissions(folder):
    db = connect(folder)
    cfg = subscription("arxiv", "scheduling", 3)
    register(db, "arxiv", prepare("https://arxiv.org"))
    job = enqueue(db, cfg, "2026-12-17")
    witness = folder / "witness"
    witness.write_text("原内容")
    with (folder / "lock").open("a") as lock:
        supervisor = Supervisor(db, folder, lock.fileno())
        for role, attempt in (("collect", 1), ("write", 1), ("write", 0)):
            with db:
                db.execute("UPDATE units SET role=?,state='running',attempt=1", (role,))
            unit = dict(db.execute("SELECT * FROM units").fetchone())
            msg = dict(job=job, unit=unit["id"], attempt=attempt, op="publish",
                       args={"target": str(witness), "markdown": "改写"})
            try:
                await supervisor.dispatch(unit, {"target": "reports/authorized.md"}, msg, {})
            except PermissionError:
                pass
            else:
                raise AssertionError("应拒绝请求")
        assert witness.read_text() == "原内容"
        assert db.execute("SELECT count(*) FROM audit WHERE outcome='denied'").fetchone()[0] == 3
    db.close()


def cli(folder, *args):
    return [sys.executable, str(ROOT / "paperwatch.py"), "--state", str(folder), "--config", str(folder / "subscriptions.json"), *args]


def wait_for(check, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(.01)
    raise AssertionError("等待状态超时")


def recovery(folder, kill_parent):
    cfg = subscription("arxiv", "scheduling", 3)
    (folder / "subscriptions.json").write_text(json.dumps([cfg]))
    subprocess.run(cli(folder, "source", "add", "https://arxiv.org", "--name", "arxiv"), check=True)
    cmd = cli(folder, "run", cfg["id"], "--date", DAY)
    with subprocess.Popen(cmd, stdout=subprocess.DEVNULL) as proc:
        try:
            wait_for(lambda: (folder / "control.sock").exists(), 15)
            with contextlib.closing(sqlite3.connect(folder / "state.sqlite")) as db:
                def third_pid():
                    if db.execute("SELECT count(*) FROM units WHERE role='read' AND state='done'").fetchone()[0] != 2:
                        return None
                    row = db.execute("""SELECT pid FROM attempts JOIN units ON units.id=unit
                                        WHERE role='read' AND state='running' AND ended IS NULL""").fetchone()
                    return row and row[0]
                pid = wait_for(third_pid, 180)
                if kill_parent:
                    proc.kill()
                    proc.wait()
                    subprocess.run(cmd, check=True, timeout=180, stdout=subprocess.DEVNULL)
                else:
                    os.kill(pid, signal.SIGKILL)
                    assert proc.wait(timeout=240) == 0
                tries = db.execute("SELECT attempt FROM units WHERE role='read' ORDER BY id").fetchall()
                assert sorted(tries) == [(1,), (1,), (2,)], tries
                assert db.execute("SELECT count(*) FROM history").fetchone()[0] == 3
                assert len(list((folder / "reports").glob("*.md"))) == 1
                first_two = db.execute("""SELECT count(*) FROM audit JOIN units ON unit=units.id
                        WHERE op='model' AND units.attempt=1""").fetchone()[0]
                assert first_two == 2
                if not kill_parent:
                    times = db.execute("""SELECT a.started,a.ended FROM attempts a JOIN units u
                            ON u.id=a.unit WHERE u.role='read' AND u.attempt=2 ORDER BY a.number""").fetchall()
                    assert times[1][0] - times[0][1] >= 30
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()



def published(folder):
    configs = [subscription(name, topic, limit) for name, _, topic, limit in CASES]
    (folder / "subscriptions.json").write_text(json.dumps(configs))
    with contextlib.closing(connect(folder)) as db:
        def source(*args):
            return subprocess.check_output(cli(folder, "source", *args), text=True).strip()
        assert source("list") == ""
        for cfg, (name, site, _, _) in zip(configs, CASES):
            assert source("add", site, "--name", name) == name + "@1"
            assert source("add", site, "--name", name) == name + "@1"
            assert name + "@1" in source("list").splitlines()
            cmd = cli(folder, "run", cfg["id"], "--date", DAY)
            subprocess.run(cmd, check=True, timeout=300)
            job = db.execute("SELECT id,report,state FROM jobs WHERE subscription=?", (cfg["id"],)).fetchone()
            assert job["state"] == "done" and (folder / job["report"]).is_file()
            selected = json.loads(db.execute("SELECT result FROM units WHERE job=? AND role='select'",
                                             (job["id"],)).fetchone()[0])["selected"]
            assert selected
            for paper in selected:
                card = json.loads(db.execute("SELECT result FROM units WHERE job=? AND role='read' AND paper=?",
                                             (job["id"], paper["key"])).fetchone()[0])
                validate_card(card, paper)
            def calls():
                return db.execute("SELECT count(*) FROM audit WHERE job=? AND op='model' AND outcome='ok'",
                                  (job["id"],)).fetchone()[0]
            before = calls()
            assert before == sum(bool(p["abstract"]) for p in selected)
            subprocess.run(cmd, check=True, timeout=30)
            assert calls() == before
            print(cfg["source"], "已验证简报、逐字证据和同日重放", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--recovery", action="store_true")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(dir="/tmp") as folder:
        asyncio.run(permissions(Path(folder)))
    with tempfile.TemporaryDirectory(dir="/tmp") as folder:
        published(Path(folder))
    if args.recovery:
        for kill_parent in (True, False):
            with tempfile.TemporaryDirectory(dir="/tmp") as folder:
                recovery(Path(folder), kill_parent)
                print("通过主管重启恢复" if kill_parent else "通过阅读进程重试", flush=True)
