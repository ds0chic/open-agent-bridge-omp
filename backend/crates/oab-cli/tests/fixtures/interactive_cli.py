"""Real PTYs, two disposable OMP stand-ins and an in-memory loopback registry."""
import contextlib
import errno
import json
import os
from pathlib import Path
import pty
import select
import signal
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

CLI = str(Path(sys.argv[1]).resolve())


class Hub(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send_body(self, obj):
        body = json.dumps(obj).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health":
            self.send_body(dict(product="open-agent-bridge", protocolMajor=2, status="ok"))
        elif self.path == "/agents?identity=test":
            self.send_body([])  # Neither registry baseline contains a live row.
        else:
            assert self.path == "/agents?identity=test&transport=ws", self.path
            rows = []
            root = self.server.root
            if (root / "B").is_file():
                a_pid, a_sid = (root / "A").read_text().split()
                b_pid, b_sid = (root / "B").read_text().split()
                assert a_sid != b_sid
                # A registers late after B starts. Even a row claiming B's
                # expected session ID is not B's without B's process ownership.
                for name, pid, sid in [("old-A", a_pid, a_sid), ("crossed", a_pid, b_sid),
                                       ("B", b_pid, b_sid)][:3 if (root / "allow-B").exists() else 2]:
                    rows.append(dict(agentId=name, pid=int(pid), identity="test", name=name,
                                     entryType="client", sessionStatus="bound", healthy=True,
                                     wsConnected=True, lastHeartbeat=100, session=dict(client="omp", id=sid)))
                if len(rows) == 2:
                    self.server.wrong_only += 1
            self.send_body(rows)

    def do_POST(self):
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/api/v1/sessions/wake":
            self.send_body(dict(ok=True, agentId=data["target"], changed=False))
        else:
            assert self.path == "/api/v1/send?includeReceipt=true", self.path
            self.send_body(dict(ok=True, message=dict(messageId="msg-one"), deliveryState="unknown"))


class Terminal:
    def __init__(self, env, args, cwd, join_stderr=True, pipe_stdin=False):
        self.fd, slave = pty.openpty()
        try:
            self.proc = subprocess.Popen([CLI, *args], env=env, cwd=cwd, start_new_session=True,
                                         stdin=subprocess.DEVNULL if pipe_stdin else slave, stdout=slave,
                                         stderr=slave if join_stderr else subprocess.PIPE)
        finally:
            os.close(slave)
        self.out = b""

    def read_for(self, seconds):
        if select.select([self.fd], [], [], max(0, seconds))[0]:
            try:
                self.out += os.read(self.fd, 65536)
            except OSError as e:
                if e.errno != errno.EIO:  # Linux signals end of a PTY this way.
                    raise

    def expect(self, fragment, timeout=6):
        end = time.monotonic() + timeout
        while fragment not in self.out and time.monotonic() < end:
            self.read_for(end - time.monotonic())
            if self.proc.poll() is not None and fragment not in self.out:
                self.read_for(0)
                break
        assert fragment in self.out, (fragment, self.out)

    def close(self):
        if self.proc.poll() is None:
            os.killpg(self.proc.pid, signal.SIGKILL)  # only this test's process group
        self.proc.wait(timeout=4)
        if self.proc.stderr:
            self.proc.stderr.close()
        os.close(self.fd)


def until(check, timeout=6):
    end = time.monotonic() + timeout
    while not check():
        assert time.monotonic() < end, "timed out waiting for fixture"
        time.sleep(.03)


def main(root):
    with HTTPServer(("127.0.0.1", 0), Hub) as hub, contextlib.ExitStack() as stack:
        hub.root, hub.wrong_only = root, 0
        thread = threading.Thread(target=hub.serve_forever, daemon=True)
        thread.start()
        stack.callback(thread.join, 2)
        stack.callback(hub.shutdown)
        bindir = root / "bin"
        bindir.mkdir()
        mock = bindir / "omp"
        mock.write_text('#!/bin/sh\nset -eu\ntest "$1" = --session-id\n'
                        'printf "%s %s\\n" "$$" "$2" > "$HOME/$LABEL.tmp"\n'
                        '/bin/mv "$HOME/$LABEL.tmp" "$HOME/$LABEL"\n'
                        'while [ ! -f "$HOME/$LABEL.stop" ]; do /bin/sleep .1; done\n')
        mock.chmod(0o700)
        url = f"http://127.0.0.1:{hub.server_port}"
        env = dict(HOME=str(root), PATH=str(bindir), AGENT_BRIDGE_STATE_DIR=str(root / "state"),
                   OAB_BACKEND_URL=url, AGENT_BRIDGE_IDENTITY="test", OAB_PROFILE="default")

        def spawn(args, label="", **kwargs):
            t = Terminal(dict(env, LABEL=label), args, root, **kwargs)
            stack.callback(t.close)
            return t

        # Simultaneously exercise default text, explicitly requested JSON and
        # noninteractive stdin with stdout still attached to a terminal.
        for args, fragment, legacy in [
            (["wake", "exact"], b"was already active", dict(ok=True, agentId="exact", changed=False)),
            (["send", "exact", "hello"], b"Delivery not confirmed", dict(ok=True, message=dict(messageId="msg-one"))),
        ]:
            for extra, piped, machine in [([], False, False), (["--json"], False, True), ([], True, True)]:
                t = spawn(args + extra, join_stderr=False, pipe_stdin=piped)
                assert t.proc.wait(timeout=5) == 0
                t.expect(b"}" if machine else fragment)
                if machine:
                    assert json.loads(t.out) == legacy, t.out
                else:
                    assert b"{" not in t.out, t.out
        launch = ["launch", "omp"]
        a = spawn(launch, "A")
        a.expect(b"waiting for its exact")
        until(lambda: (root / "A").exists())
        blocked = spawn(launch, "blocked")
        blocked.expect(b"launch is already starting")
        assert blocked.proc.wait(timeout=4) != 0 and not (root / "blocked").exists()

        # The real production window elapses with A alive. Do not shorten it
        # through an environment flag or a special build.
        a.expect(b"OAB: pending", timeout=42)
        assert a.proc.poll() is None
        b = spawn(launch, "B")
        until(lambda: hub.wrong_only >= 2)
        assert b.proc.poll() is None and a.proc.poll() is None
        (root / "allow-B").touch()
        b.expect(b'live MCP registration verified: agentId="B"')
        assert b'agentId="crossed"' not in b.out and b'agentId="old-A"' not in b.out
        (root / "B.stop").touch()
        assert b.proc.wait(timeout=5) == 0
        assert a.proc.poll() is None
        (root / "A.stop").touch()
        a.expect(b"Exited without a verified live MCP registration")
        assert a.proc.wait(timeout=5) != 0 and b"live MCP registration verified" not in a.out


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temp:
        main(Path(temp))
