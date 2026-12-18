import ctypes
import json
import os
import signal
import socket
import sys

from papers import FIELDS, MISSING, report


def main():
    fd, parent = map(int, sys.argv[1:])
    if sys.platform.startswith("linux"):
        if ctypes.CDLL(None).prctl(1, signal.SIGKILL, 0, 0, 0) or os.getppid() != parent:
            return
    with socket.socket(fileno=fd) as sock, sock.makefile("rwb") as stream:
        task = json.loads(stream.readline())
        identity = {k: task[k] for k in ("job", "unit", "attempt")}
        data, role = task["data"], task["role"]

        def call(op, args=None):
            msg = dict(identity, op=op, args=args or {})
            stream.write(json.dumps(msg, ensure_ascii=False).encode() + b"\n")
            stream.flush()
            response = json.loads(stream.readline())
            if "error" in response:
                raise RuntimeError(response["error"])
            return response["value"]

        if role == "collect":
            result = call("fetch", {"resource": "papers.search"})
        elif role == "select":
            result = call("select_model")
        elif role == "read":
            abstract = call("read_abstract", {"fd": 3})
            if abstract:
                result = call("model", {"fd": 3})
            else:
                result = {field: {"text": MISSING, "quote": ""} for field in FIELDS}
        elif role == "write":
            call("publish", {"target": data["target"], "markdown": report(data)})
            return
        call("commit", {"result": result})


if __name__ == "__main__":
    try:
        main()
    except (EOFError, BrokenPipeError, ConnectionResetError):
        sys.exit(1)
