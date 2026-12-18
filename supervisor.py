import asyncio
import heapq
import json
import os
import socket
import sys
import time
from dataclasses import dataclass, field
from urllib.error import HTTPError, URLError

from sources import resolve
from papers import FIELDS, MISSING, ROOT, fetch, read_card, report, select_by_model, validate_card
from storage import checkpoint, encode, refresh


class PriorityGate:
    def __init__(self, slots):
        self.slots = slots
        self.used = 0
        self.waiters = []
        self.seq = 0

    async def acquire(self, priority=0):
        if self.used < self.slots and not self.waiters:
            self.used += 1
            return
        fut = asyncio.get_running_loop().create_future()
        heapq.heappush(self.waiters, (-priority, self.seq, fut))
        self.seq += 1
        try:
            await fut
        except BaseException:
            if fut.done() and not fut.cancelled():
                self.release()
            raise

    def release(self):
        while self.waiters:
            _, _, fut = heapq.heappop(self.waiters)
            if fut.done():
                continue
            fut.set_result(True)
            return
        self.used -= 1


@dataclass
class AgentPCB:
    unit: int
    attempt: int
    pgdir_id: str
    pgdir: dict
    handles: dict = field(default_factory=dict)
    state: str = "READY"
    continuation: str = "START"
    pid: int | None = None


class Supervisor:
    def __init__(self, db, folder, lock_fd, slots=1, model_slots=2, backoff=(30, 120), process_limit=3):
        self.db = db
        self.folder = folder
        self.lock_fd = lock_fd
        self.permits = PriorityGate(slots)
        self.process_limit = process_limit
        self.pcbs = {}
        self.models = PriorityGate(model_slots)
        self.source_lock = asyncio.Lock()
        self.next_fetch = 0
        self.backoff = backoff
        self.cursor = 0
        self.active = {}
        self.preempted = set()

    def inputs(self, unit):
        job, role = unit["job"], unit["role"]
        row = self.db.execute("SELECT * FROM jobs WHERE id=?", (job,)).fetchone()
        config = json.loads(row["config"])

        def saved(stage):
            return json.loads(self.db.execute("SELECT result FROM units WHERE job=? AND role=?",
                                              (job, stage)).fetchone()[0])
        if role == "collect":
            return {"config": config, "day": row["day"]}
        if role == "select":
            return {"papers": saved("collect"), "config": config}
        papers = saved("select")["selected"]
        if role == "read":
            return {"paper": next(p for p in papers if p["key"] == unit["paper"])}
        cards = {r["paper"]: json.loads(r["result"]) for r in self.db.execute(
            "SELECT paper,result FROM units WHERE job=? AND role='read'", (job,))}
        return dict(topic=config["topic"], day=row["day"], papers=papers,
                    cards=[cards[p["key"]] for p in papers], subscription=config["id"],
                    target=f'reports/{config["id"]}-{row["day"]}.md')

    def runnable(self):
        return self.db.execute("""
            SELECT u.*,j.config,j.priority AS priority FROM units u JOIN jobs j ON j.id=u.job
            WHERE u.state IN ('queued','retry') AND u.ready<=? AND j.state!='failed'
            AND NOT EXISTS (SELECT 1 FROM jobs prior WHERE prior.subscription=j.subscription
                            AND prior.id<j.id AND prior.state!='done')
            ORDER BY j.priority DESC,(u.job<=?),u.job,u.id""", (time.time(), self.cursor)).fetchall()

    def schedule(self):
        while len(self.active) < self.process_limit:
            rows = self.runnable()
            for r in rows:
                readers = sum(1 for info in self.active.values()
                              if info["job"] == r["job"] and info["role"] == "read")
                if r["role"] != "read" or readers < 2:
                    break
            else:
                break
            unit = dict(r)
            unit["attempt"] += 1
            start = time.time()
            with self.db:
                self.db.execute("UPDATE units SET state='running',attempt=? WHERE id=?", (unit["attempt"], unit["id"]))
                self.db.execute("INSERT INTO attempts(unit,number,started,deadline) VALUES(?,?,?,?)",
                                (unit["id"], unit["attempt"], start, start + 120))
                refresh(self.db, unit["job"])
            self.cursor = unit["job"]
            config = json.loads(unit["config"])
            name = config["source"]
            version = config.get("source_version", 1)
            pcb = AgentPCB(unit["id"], unit["attempt"], f"{name}@{version}", {})
            self.pcbs[pcb.unit] = pcb
            task = asyncio.create_task(self.execute(unit))
            self.active[task] = {"job": unit["job"], "role": unit["role"], "unit": unit["id"],
                                 "priority": unit.get("priority", 0), "attempt": unit["attempt"]}

    def maybe_preempt(self):
        rows = self.runnable()
        pending = None
        for r in rows:
            if r["role"] != "read":
                pending = r
                break
            readers = sum(1 for info in self.active.values()
                          if info["job"] == r["job"] and info["role"] == "read")
            if readers < 2:
                pending = r
                break
        if pending is None or not self.active:
            return
        permit_full = self.permits.used >= self.permits.slots
        process_full = len(self.active) >= self.process_limit
        if not (permit_full or process_full):
            return
        victims = [(task, info) for task, info in self.active.items()
                   if not task.done() and info["priority"] < pending["priority"]]
        if not victims:
            return

        def rank(item):
            task, info = item
            pcb = self.pcbs.get(info["unit"])
            state = pcb.state if pcb else "READY"
            order = ({"RUNNING": 0, "BLOCKED": 1, "READY": 2} if permit_full
                     else {"READY": 0, "BLOCKED": 1, "RUNNING": 2})
            return (info["priority"], order.get(state, 3), info["unit"])

        victims.sort(key=rank)
        task, info = victims[0]
        self.preempted.add(info["unit"])
        with self.db:
            self.db.execute("""INSERT INTO audit(job,unit,attempt,op,target,outcome,elapsed_ms,reason,created)
                               VALUES(?,?,?,?,?,'ok',0,?,?)""",
                            (info["job"], info["unit"], info["attempt"], "preempt",
                             encode({"by_priority": pending["priority"]}), "被高优先级任务抢占", time.time()))
        task.cancel()

    async def tick(self):
        for task in list(self.active):
            if task.done():
                del self.active[task]
                if not task.cancelled():
                    task.result()
        self.maybe_preempt()
        self.schedule()
        await asyncio.sleep(.02)

    async def close(self):
        for task in self.active:
            task.cancel()
        await asyncio.gather(*self.active, return_exceptions=True)

    async def model_call(self, priority, fn, *args):
        await self.models.acquire(priority)
        loop = asyncio.get_running_loop()
        future = loop.run_in_executor(None, fn, *args)
        try:
            value = await asyncio.shield(future)
        except asyncio.CancelledError:
            future.add_done_callback(lambda _: loop.call_soon_threadsafe(self.models.release))
            raise
        except BaseException:
            self.models.release()
            raise
        else:
            self.models.release()
            return value

    def trace(self, unit, op, pcb):
        with self.db:
            self.db.execute("""INSERT INTO audit(job,unit,attempt,op,target,outcome,elapsed_ms,reason,created)
                               VALUES(?,?,?,?,?,'ok',0,'',?)""",
                            (unit["job"], pcb.unit, pcb.attempt, op,
                             encode({"pgdir": pcb.pgdir_id, "continuation": pcb.continuation}), time.time()))

    def ps(self):
        lines = ["UNIT  HOST_PID  JOB  ROLE     PRIO  STATE     PGDIR            CONTINUATION"]
        rows = self.db.execute("""SELECT u.*,j.config,j.priority AS priority FROM units u JOIN jobs j ON u.job=j.id
                                  WHERE u.state IN ('queued','running','retry') ORDER BY u.id""")
        for row in rows:
            cfg = json.loads(row["config"])
            pcb = self.pcbs.get(row["id"])
            state = pcb.state if pcb else ("RETRY" if row["state"] == "retry" else "READY")
            ref = pcb.pgdir_id if pcb else f'{cfg["source"]}@{cfg.get("source_version", 1)}'
            lines.append(f'{row["id"]:4}  {str(pcb.pid if pcb and pcb.pid else "-"):>8}  {row["job"]:3}  '
                         f'{row["role"]:<7}  {row["priority"]:<4}  {state:<8}  {ref:<16} '
                         f'{pcb.continuation if pcb else "START"}')
        return "\n".join(lines) if len(lines) > 1 else lines[0] + "\n当前无活动工作单元"

    async def tool(self, unit, data, op, args, issued):
        role = unit["role"]
        if op == "fetch" and role == "collect" and args == {"resource": "papers.search"}:
            spec = self.pcbs[unit["id"]].pgdir["papers.search"]
            if spec["driver"] == "arxiv":
                async with self.source_lock:
                    await asyncio.sleep(max(0, self.next_fetch - time.monotonic()))
                    try:
                        value = await asyncio.to_thread(fetch, data["config"], data["day"], spec)
                    finally:
                        self.next_fetch = time.monotonic() + 3
            else:
                value = await asyncio.to_thread(fetch, data["config"], data["day"], spec)
        elif op == "history" and role == "select" and args == {"subscription": data["config"]["id"]}:
            value = [r[0] for r in self.db.execute("SELECT paper FROM history WHERE subscription=?",
                                                   (args["subscription"],))]
        elif op == "select_model" and role == "select" and args == {}:
            history = [r[0] for r in self.db.execute("SELECT paper FROM history WHERE subscription=?",
                                                     (data["config"]["id"],))]
            value = await self.model_call(unit.get("priority", 0), select_by_model,
                                          data["papers"], data["config"], history)
        elif op in ("read_abstract", "model") and role == "read" and args == {"fd": 3}:
            paper = self.pcbs[unit["id"]].handles[3]
            if op == "read_abstract":
                issued[op] = paper["abstract"]
                return issued[op]
            if "read_abstract" not in issued:
                raise PermissionError("请先读取本进程的摘要句柄")
            value = await self.model_call(unit.get("priority", 0), read_card, paper)
            validate_card(value, paper)
        elif op == "publish" and role == "write" and set(args) == {"target", "markdown"} and args["target"] == data["target"]:
            if args["markdown"] != report(data):
                raise ValueError("报告与已提交的阅读卡不一致")
            checkpoint(self.db, unit, {"path": data["target"], "markdown": args["markdown"]}, data, self.folder)
            return True
        elif op == "commit" and role in ("collect", "select", "read") and set(args) == {"result"}:
            dependency = {"collect": "fetch", "select": "select_model", "read": "model"}[role]
            if role == "read" and issued.get("read_abstract") == "":
                issued["model"] = {f: {"text": MISSING, "quote": ""} for f in FIELDS}
            if dependency not in issued:
                raise ValueError("缺少工具结果")
            expected = issued[dependency]
            if args["result"] != expected:
                raise ValueError("提交结果与输入不符")
            checkpoint(self.db, unit, expected, data, self.folder)
            return True
        else:
            raise PermissionError("角色、目标或参数不在此工作单元的授权范围")
        issued[op] = value
        return value

    async def dispatch(self, unit, data, msg, issued):
        start = time.monotonic()
        op, args = msg.get("op", ""), msg.get("args", {})
        reason, outcome = "", "ok"
        try:
            current = self.db.execute("SELECT state,attempt FROM units WHERE id=?", (unit["id"],)).fetchone()
            if (msg.get("job"), msg.get("unit"), msg.get("attempt")) != (unit["job"], unit["id"], unit["attempt"]) or tuple(current) != ("running", unit["attempt"]):
                raise PermissionError("身份或尝试号过期")
            return await self.tool(unit, data, op, args, issued)
        except Exception as exc:
            outcome = "denied" if isinstance(exc, PermissionError) else "error"
            reason = str(exc)
            raise
        finally:
            target = {k: args[k] for k in ("resource", "source", "subscription", "paper", "target", "fd") if k in args}
            if unit["id"] in self.pcbs:
                target["pgdir"] = self.pcbs[unit["id"]].pgdir_id
                if unit.get("paper"):
                    target["paper"] = unit["paper"]
            with self.db:
                self.db.execute("INSERT INTO audit(job,unit,attempt,op,target,outcome,elapsed_ms,reason,created) VALUES(?,?,?,?,?,?,?,?,?)",
                                (unit["job"], unit["id"], unit["attempt"], op, encode(target), outcome,
                                 round((time.monotonic()-start)*1000, 2), reason, time.time()))

    async def execute(self, unit):
        proc = writer = parent = child = None
        error, code, transient = "", None, True
        number, uid = unit["attempt"], unit["id"]
        pcb = self.pcbs[uid]

        async def resume(continuation):
            pcb.state, pcb.continuation = "READY", continuation
            await self.permits.acquire(unit.get("priority", 0))
            pcb.state = "RUNNING"
            self.trace(unit, "resume", pcb)

        try:
            config = json.loads(unit["config"])
            _, spec = resolve(self.db, config["source"], config.get("source_version", 1))
            pcb.pgdir["papers.search"] = spec
            data = self.inputs(unit)
            if unit["role"] == "read":
                pcb.handles[3] = data["paper"]
            parent, child = socket.socketpair()
            # The shared lock also prevents another supervisor starting before orphan agents exit.
            proc = await asyncio.create_subprocess_exec(
                sys.executable, str(ROOT / "agent.py"), str(child.fileno()), str(os.getpid()),
                pass_fds=(child.fileno(), self.lock_fd), env={"PYTHONDONTWRITEBYTECODE": "1"},
                stdin=asyncio.subprocess.DEVNULL)
            child.close()
            pcb.pid = proc.pid
            with self.db:
                self.db.execute("UPDATE attempts SET pid=? WHERE unit=? AND number=?", (proc.pid, uid, number))
            reader, writer = await asyncio.open_connection(sock=parent, limit=8*1024*1024)
            async def conversation():
                await resume("START")
                user_data = {} if unit["role"] in ("collect", "read") else data
                intro = dict(job=unit["job"], unit=uid, attempt=number, role=unit["role"], data=user_data)
                writer.write(encode(intro).encode() + b'\n')
                await writer.drain()
                issued = {}
                while line := await reader.readline():
                    msg = json.loads(line)
                    op = msg.get("op")
                    blocking = op in ("fetch", "model")
                    if blocking:
                        pcb.state, pcb.continuation = "BLOCKED", "WAIT_" + op.upper()
                        self.trace(unit, "block", pcb)
                        self.permits.release()
                    value = await self.dispatch(unit, data, msg, issued)
                    if blocking:
                        await resume("RETURN_" + op.upper())
                        current = self.db.execute("SELECT state,attempt FROM units WHERE id=?", (uid,)).fetchone()
                        if tuple(current) != ("running", number) or proc.returncode is not None:
                            raise ConnectionError("原尝试已退出，丢弃返回值")
                    writer.write(encode({"value": value}).encode() + b'\n')
                    await writer.drain()
                return await proc.wait()
            code = await asyncio.wait_for(conversation(), 120)
            error = f"Agent 退出码 {code}，未提交结果"
        except asyncio.CancelledError:
            error = "被高优先级任务抢占" if uid in self.preempted else "主管停止"
            raise
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
            transient = isinstance(exc, (OSError, TimeoutError, asyncio.TimeoutError, URLError))
            if isinstance(exc, HTTPError):
                transient = exc.code in (408, 429) or exc.code >= 500
        finally:
            if pcb.state == "RUNNING":
                self.permits.release()
            self.pcbs.pop(uid, None)
            self.preempted.discard(uid)
            if proc and proc.returncode is None:
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
                await proc.wait()
            if proc:
                code = proc.returncode
            if writer:
                writer.close()
            elif parent:
                parent.close()
            if child:
                child.close()
            with self.db:
                state = self.db.execute("SELECT state FROM units WHERE id=?", (uid,)).fetchone()[0]
                self.db.execute("UPDATE attempts SET ended=?,exit_code=?,note=? WHERE unit=? AND number=?",
                                (time.time(), code, "" if state == "done" else error, uid, number))
                if state != "done" and error in ("主管停止", "被高优先级任务抢占"):
                    self.db.execute("UPDATE units SET state='queued',ready=0,error=? WHERE id=?", (error, uid))
                elif state != "done":
                    failures = unit["failures"]
                    retry = transient and failures < len(self.backoff)
                    ready = time.time() + self.backoff[failures] if retry else 0
                    self.db.execute("UPDATE units SET state=?,ready=?,failures=failures+1,error=? WHERE id=?",
                                    ("retry" if retry else "failed", ready, error, uid))
                refresh(self.db, unit["job"])
            print(f'job={unit["job"]} {unit["role"]:<7} unit={uid} try={number} pid={proc.pid if proc else "-"} '
                  f'exit={code} {"已提交" if state == "done" else error}', flush=True)

