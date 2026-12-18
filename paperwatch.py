#!/usr/bin/env python3
import argparse
import asyncio
import errno
import fcntl
import json
import os
import re
import signal
import stat
import sqlite3
import sys
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from papers import ROOT
from storage import connect, encode, enqueue, recover, refresh
from supervisor import Supervisor
from sources import NAME, prepare, register, resolve


def validate_config(row):
    cfg = {"days": 7, "limit": 5, "timezone": "Asia/Shanghai", "at": "08:00", **row}
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,48}", cfg["id"]):
        raise ValueError("订阅 ID 必须唯一且由字母、数字、下划线或连字符组成")
    if not NAME.fullmatch(cfg["source"]) or not 1 <= cfg["days"] <= 365 or not 1 <= cfg["limit"] <= 5:
        raise ValueError("订阅源、回溯天数或收录上限无效")
    if not re.fullmatch(r"[\w一-龥 -]{1,100}", cfg["topic"]) or not cfg["topic"].strip():
        raise ValueError("主题须为 1 至 100 字的检索短语")
    if not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", cfg["at"]):
        raise ValueError("触发时间须为 HH:MM")
    ZoneInfo(cfg["timezone"])
    return cfg


def configs(path):
    result = {}
    for row in json.loads(path.read_text()):
        cfg = validate_config(row)
        if cfg["id"] in result:
            raise ValueError("订阅 ID 重复")
        result[cfg["id"]] = cfg
    return result


def request(db, subscriptions, cmd):
    kind = cmd["kind"]
    if kind == "run":
        cfg = subscriptions[cmd["name"]]
        day = cmd.get("day") or datetime.now(ZoneInfo(cfg["timezone"])).date().isoformat()
        return [enqueue(db, cfg, date.fromisoformat(day).isoformat(), priority=10)]
    if kind == "retry":
        job = int(cmd["job"])
        with db:
            if not db.execute("SELECT 1 FROM jobs WHERE id=? AND state='failed'", (job,)).fetchone():
                raise ValueError("只能人工重试已失败作业")
            db.execute("UPDATE units SET state='queued',failures=0,ready=0 WHERE job=? AND state='failed'", (job,))
            db.execute("UPDATE jobs SET priority=MAX(priority,10) WHERE id=?", (job,))
            refresh(db, job)
        return [job]
    raise ValueError("未知命令")


def show(folder, job, audit):
    path = folder / "state.sqlite"
    if not path.exists():
        print("尚无作业")
        return
    db = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    try:
        rows = db.execute("SELECT * FROM jobs WHERE ? IS NULL OR id=? ORDER BY id", (job, job)).fetchall()
        if not rows:
            print("没有匹配的作业")
        for row in rows:
            report_path = folder / row["report"] if row["report"] else ""
            print(f'#{row["id"]}  {row["subscription"]:<12} {row["day"]}  {row["state"]:<7} {report_path}')
        if job:
            for r in db.execute("""SELECT u.role,u.paper,u.state,a.* FROM units u LEFT JOIN attempts a ON u.id=a.unit
                                   WHERE u.job=? ORDER BY u.id,a.number""", (job,)):
                print(f'  {r["role"]:<7} {r["paper"]:<14} {r["state"]:<7} try={r["number"]} '
                      f'pid={r["pid"]} exit={r["exit_code"]} {r["note"] or ""}')
        if audit:
            for r in db.execute("SELECT * FROM audit WHERE ? IS NULL OR job=? ORDER BY id", (job, job)):
                print(f'  job={r["job"]} unit={r["unit"]}/{r["attempt"]} {r["op"]:<8} {r["outcome"]:<6} '
                      f'{r["elapsed_ms"]}ms {r["target"]} {r["reason"]}')
    finally:
        db.close()


def save_configs(path, rows):
    temp = path.with_name(path.name + ".tmp")
    temp.write_text(json.dumps(rows, ensure_ascii=False, indent=2) + "\n")
    temp.replace(path)


def update_config_file(path, cfg):
    if path is None or not path.exists():
        return
    try:
        rows = json.loads(path.read_text())
    except (OSError, ValueError):
        return
    if not isinstance(rows, list):
        return
    for index, row in enumerate(rows):
        if isinstance(row, dict) and row.get("id") == cfg["id"]:
            rows[index] = cfg
            save_configs(path, rows)
            return


def remove_config_file(path, name):
    if path is None or not path.exists():
        return
    try:
        rows = json.loads(path.read_text())
    except (OSError, ValueError):
        return
    if not isinstance(rows, list):
        return
    kept = [row for row in rows if not (isinstance(row, dict) and row.get("id") == name)]
    if len(kept) != len(rows):
        save_configs(path, kept)


async def command(db, subscriptions, supervisor, cmd, config_path=None):
    kind = cmd["kind"]
    if kind == "ps":
        return {"text": supervisor.ps()}
    if kind == "source":
        action = cmd["action"]
        if action == "add":
            spec = await asyncio.to_thread(prepare, cmd["url"], cmd.get("manifest"))
            return {"text": register(db, cmd["name"], spec)}
        if action == "list":
            rows = db.execute("SELECT name, MAX(version) FROM sources GROUP BY name ORDER BY name")
            return {"text": "\n".join(f"{name}@{version}" for name, version in rows)}
        if action == "show":
            name = cmd["name"]
            version, spec = resolve(db, name)
            return {"text": f"{name}@{version}\n" + json.dumps(spec, ensure_ascii=False, indent=2)}
        raise ValueError("未知论文源操作")
    if kind == "subscription":
        action = cmd["action"]
        if action == "list":
            lines = []
            for name, cfg in sorted(subscriptions.items()):
                lines.append(f"{name:<16} {cfg['source']:<12} {cfg['at']} {cfg['timezone']:<16} "
                             f"days={cfg['days']:<3} limit={cfg['limit']} topic={cfg['topic']}")
            return {"text": "\n".join(lines) if lines else "尚无订阅"}
        if action == "show":
            name = cmd.get("name")
            if name not in subscriptions:
                raise ValueError(f"未知订阅：{name}")
            return {"text": json.dumps(subscriptions[name], ensure_ascii=False, indent=2)}
        if action == "set":
            name = cmd.get("name")
            if name not in subscriptions:
                raise ValueError(f"未知订阅：{name}")
            updates = {k: cmd[k] for k in ("topic", "source", "at", "timezone", "days", "limit")
                       if cmd.get(k) is not None}
            if not updates:
                raise ValueError("未指定要修改的字段")
            cfg = validate_config({**subscriptions[name], **updates, "id": name})
            resolve(db, cfg["source"])
            update_config_file(config_path, cfg)
            with db:
                db.execute("INSERT OR REPLACE INTO subscriptions VALUES(?,?)", (name, encode(cfg)))
            subscriptions[name] = cfg
            return {"text": f"订阅 {name} 已更新：limit={cfg['limit']}，每日 {cfg['at']} {cfg['timezone']}，"
                            f"回溯 {cfg['days']} 天，源 {cfg['source']}，主题 {cfg['topic']}"}
        if action == "remove":
            name = cmd.get("name")
            if name not in subscriptions:
                raise ValueError(f"未知订阅：{name}")
            with db:
                db.execute("DELETE FROM subscriptions WHERE name=?", (name,))
            remove_config_file(config_path, name)
            subscriptions.pop(name)
            return {"text": f"订阅 {name} 已删除"}
        cfg = validate_config({"id": cmd["name"], **{k: cmd[k] for k in
                              ("topic", "source", "at", "timezone", "days", "limit")}})
        resolve(db, cfg["source"])
        name = cfg["id"]
        if name in subscriptions and subscriptions[name] != cfg:
            raise ValueError("订阅名已用于不同配置")
        with db:
            db.execute("INSERT OR IGNORE INTO subscriptions VALUES(?,?)", (name, encode(cfg)))
        subscriptions[name] = cfg
        return {"text": f"订阅 {name} 已绑定 {cfg['source']}，每日 {cfg['at']} {cfg['timezone']}"}
    return {"jobs": request(db, subscriptions, cmd)}


async def start_control_server(address, receive):
    async def listen(path):
        server = await asyncio.start_unix_server(receive, path=str(path), start_serving=False)
        try:
            path.chmod(0o600)
            await server.start_serving()
        except BaseException:
            server.close()
            await server.wait_closed()
            path.unlink(missing_ok=True)
            raise
        return server

    address.unlink(missing_ok=True)  # Caller holds the state directory's instance lock.
    if len(os.fsencode(address)) <= 103:
        try:
            return await listen(address), address
        except OSError as exc:
            if exc.errno not in (errno.EINVAL, errno.EOPNOTSUPP, errno.EPERM, errno.EACCES):
                raise

    # Docker Desktop shared folders can store a symlink but reject Unix socket operations.
    state = address.parent.stat()
    runtime = Path("/tmp") / f"pw-{os.getuid()}-{state.st_dev:x}-{state.st_ino:x}"
    runtime.mkdir(mode=0o700, exist_ok=True)
    info = runtime.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise PermissionError(f"控制目录需为当前用户私有目录：{runtime}")
    actual = runtime / "control.sock"
    actual.unlink(missing_ok=True)
    try:
        server = await listen(actual)
        try:
            address.symlink_to(actual)
        except BaseException:
            server.close()
            await server.wait_closed()
            raise
    except BaseException:
        actual.unlink(missing_ok=True)
        runtime.rmdir()
        raise
    return server, actual


async def submit_remote(address, cmd):
    reader, writer = await asyncio.open_unix_connection(str(address.resolve()))
    try:
        writer.write(encode(cmd).encode() + b"\n")
        await writer.drain()
        response = json.loads(await reader.readline())
        if "error" in response:
            raise ValueError(response["error"])
        if "text" in response:
            print(response["text"])
        else:
            print("已交给运行中的主管，作业编号", *response["jobs"])
    finally:
        writer.close()
        await writer.wait_closed()


async def main(args):
    folder = args.state.resolve()
    if args.kind == "status":
        show(folder, args.job, args.audit)
        return 0
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    cmd = {k: v for k, v in vars(args).items() if k not in ("state", "config", "slots", "manifest")}
    if getattr(args, "manifest", None) is not None:
        with args.manifest.open("rb") as stream:
            contents = stream.read(16385)
        if len(contents) > 16384:
            raise ValueError("清单超过 16 KiB")
        cmd["manifest"] = json.loads(contents)
        if not isinstance(cmd["manifest"], dict):
            raise ValueError("清单须为 JSON 对象")
    address = folder / "control.sock"
    with (folder / "supervisor.lock").open("a") as lock:
        for _ in range(100):
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if args.kind != "serve":
                    try:
                        await submit_remote(address, cmd)
                        return 0
                    except (ConnectionRefusedError, FileNotFoundError):
                        pass
                await asyncio.sleep(.025)
        else:
            raise ValueError("已有主管运行或正在回收旧 Agent")
        db = connect(folder)
        subscriptions = configs(args.config)
        for row in db.execute("SELECT name,config FROM subscriptions"):
            cfg = json.loads(row["config"])
            if row["name"] in subscriptions and subscriptions[row["name"]] != cfg:
                raise ValueError(f"配置文件和已注册订阅重名：{row['name']}")
            subscriptions[row["name"]] = cfg
        recover(db)
        supervisor = Supervisor(db, folder, lock.fileno(), args.slots)
        if args.kind == "serve":
            for cfg in subscriptions.values():
                resolve(db, cfg["source"])
        handlers = set()
        received_jobs = False
        async def receive(reader, writer):
            nonlocal received_jobs
            task = asyncio.current_task()
            handlers.add(task)
            try:
                msg = json.loads(await asyncio.wait_for(reader.readline(), 5))
                response = await command(db, subscriptions, supervisor, msg, args.config)
                if response.get("jobs"):
                    received_jobs = True
            except Exception as exc:
                response = {"error": str(exc)}
            try:
                writer.write(encode(response).encode() + b"\n")
                await writer.drain()
            finally:
                writer.close()
                handlers.discard(task)
        server, actual = await start_control_server(address, receive)
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)
        try:
            requested = []
            if args.kind != "serve":
                result = await command(db, subscriptions, supervisor, cmd, args.config)
                if "text" in result:
                    print(result["text"])
                requested = result.get("jobs", [])
            if args.kind == "serve":
                print("主管已启动，可用 run 手动触发或 status 查看进度", flush=True)
            checked = {}
            while not stop.is_set():
                if args.kind == "serve":
                    for cfg in subscriptions.values():
                        local = datetime.now(ZoneInfo(cfg["timezone"]))
                        day = local.date().isoformat()
                        if local.strftime("%H:%M") >= cfg["at"] and checked.get(cfg["id"]) != day:
                            enqueue(db, cfg, day)
                            checked[cfg["id"]] = day
                if args.kind != "serve" and not requested and not received_jobs:
                    if handlers:
                        await asyncio.sleep(.02)
                        continue
                    break
                await supervisor.tick()
                if args.kind != "serve" and not supervisor.active:
                    runnable = db.execute("""SELECT 1 FROM jobs j WHERE j.state IN ('queued','retry','running')
                                       AND NOT EXISTS (SELECT 1 FROM jobs prior WHERE prior.subscription=j.subscription
                                       AND prior.id<j.id AND prior.state!='done')""").fetchone()
                    if not runnable and not handlers:
                        break
                if args.kind == "serve" and not supervisor.active:
                    await asyncio.sleep(.3)
            if requested:
                show(folder, None, False)
                if any(db.execute("SELECT state FROM jobs WHERE id=?", (j,)).fetchone()[0] != "done" for j in requested):
                    return 1
            return 0
        finally:
            server.close()
            await server.wait_closed()
            if handlers:
                await asyncio.gather(*handlers, return_exceptions=True)
            await supervisor.close()
            address.unlink(missing_ok=True)
            if actual != address:
                actual.unlink(missing_ok=True)
                actual.parent.rmdir()
            db.close()


def cli():
    parser = argparse.ArgumentParser(description="PaperWatch 论文订阅与简报")
    parser.add_argument("--state", type=Path, default=ROOT / ".paperwatch", help="状态与报告目录")
    parser.add_argument("--config", type=Path, default=ROOT / "subscriptions.json", help="订阅 JSON 文件")
    parser.add_argument("--slots", type=int, choices=(1, 2, 3), default=1, help="业务运行许可数，默认单核")
    sub = parser.add_subparsers(dest="kind", required=True)
    sub.add_parser("serve", help="常驻主管与每日定时触发")
    run = sub.add_parser("run", help="手动触发订阅")
    run.add_argument("name")
    run.add_argument("--date", dest="day", help="YYYY-MM-DD，默认取订阅当地日期")
    status = sub.add_parser("status", help="查询状态与进程尝试")
    status.add_argument("--job", type=int)
    status.add_argument("--audit", action="store_true")
    retry = sub.add_parser("retry", help="重新入队失败工作单元")
    retry.add_argument("job", type=int)
    sub.add_parser("ps", help="查询 Agent 进程表和当前源映射")
    sources = sub.add_parser("source", help="注册和查看论文源").add_subparsers(dest="action", required=True)
    add = sources.add_parser("add")
    add.add_argument("url")
    add.add_argument("--name", required=True)
    add.add_argument("--manifest", type=Path)
    sources.add_parser("list")
    sources.add_parser("show").add_argument("name")
    subs = sub.add_parser("subscription", help="管理每日订阅").add_subparsers(dest="action", required=True)
    add = subs.add_parser("add", help="创建订阅")
    add.add_argument("name")
    add.add_argument("--topic", required=True)
    add.add_argument("--source", required=True)
    add.add_argument("--at", default="08:00")
    add.add_argument("--timezone", default="Asia/Shanghai")
    add.add_argument("--days", type=int, default=7)
    add.add_argument("--limit", type=int, default=5)
    subs.add_parser("list", help="列出订阅")
    show_sub = subs.add_parser("show", help="查看订阅配置")
    show_sub.add_argument("name")
    set_sub = subs.add_parser("set", help="修改订阅字段（只改传入项）")
    set_sub.add_argument("name")
    set_sub.add_argument("--topic")
    set_sub.add_argument("--source")
    set_sub.add_argument("--at")
    set_sub.add_argument("--timezone")
    set_sub.add_argument("--days", type=int)
    set_sub.add_argument("--limit", type=int)
    remove_sub = subs.add_parser("remove", help="删除订阅")
    remove_sub.add_argument("name")
    return parser.parse_args()


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(main(cli())))
    except (ValueError, OSError, KeyError, RuntimeError) as exc:
        sys.exit(f"PaperWatch：{exc}")
