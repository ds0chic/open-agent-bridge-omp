"""Windows V4 continuity gate. Hosted CI is headless; --headed requires an
explicit, interactive, non-elevated operator on a separate reviewed run.

Run python -I -S -B scripts/v4_windows.py --manifest PATH [--headed].
The manifest maps oab, panel, A, B, omp and extension to {path, sha256}.
Only the hosted workflow obtains OMP. This runner never downloads anything,
uses configured accounts, or sends a prompt to a real model.
"""
import argparse
from contextlib import ExitStack, closing
import ctypes
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import time
import urllib.request
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parent))
from v4_owned import Ownership, StartupAudit, VisiblePanel, require, supervise, until
from v4_omp import Block, Omp, Proxy, Rpc, fixture_home, serve


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def package(root, source, relative):
    path = Path(source["path"]).resolve(strict=True)
    dest = root / relative
    dest.parent.mkdir(parents=True, exist_ok=True)
    require(not dest.exists(), "package collision")
    shutil.copyfile(path, dest)
    require(digest(dest) == source["sha256"].lower(), "input digest mismatch: " + relative)
    return dest


def check_receipts(acks, record, aid, terminal):
    states = []
    for ack in acks:
        require(ack["messageId"] == record["mid"] and ack["conversationId"] == record["conv"]
                and ack.get("attemptCount") == 1, "receipt is not for this message/attempt")
        state = ack["state"]
        require(state in {"queued", "delivered_to_bridge", "accepted", "native_inserted"},
                "negative, unknown, or overstated receipt")
        if state in {"accepted", "native_inserted"}:
            require(ack["actorId"] == aid and ack["actorType"] == "client", "wrong native actor")
            states.append(state)
    require(len(states) == len(set(states)), "duplicate adapter receipt")
    return "accepted" in states and (not terminal or "native_inserted" in states)


def verify_database(db, profile, identity, clients):
    """After shutdown, correlate transport scope, durable witness and RPC details.
    Do not print a private receipt, token, model body or complete runtime record."""
    require(db.execute("PRAGMA user_version").fetchone() == (4,)
            and db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "unexpected database")
    entries = set()
    for client in clients:
        for record in client.records:
            mid, conv = record["mid"], record["conv"]
            rows = db.execute("SELECT session_id,session_epoch FROM oab_delivery_bindings "
                              "WHERE message_id=? AND conversation_id=? AND attempt=1 AND actor_id=? AND identity=?",
                              (mid, conv, client.aid, identity)).fetchall()
            require(len(rows) == 1 and rows[0][0] == client.sid and int(rows[0][1]) > 0, "missing delivery binding")
            acks = [json.loads(r[0]) for r in db.execute("SELECT payload_json FROM channel_acks WHERE message_id=?", (mid,))]
            require(check_receipts(acks, record, client.aid, True), "incomplete durable receipts")
            proof = next(a for a in acks if a["state"] == "native_inserted")["_oabNativeInsertionV4"]
            eid = proof["nativeEntryId"]
            require(proof["nativeSessionId"] == client.sid and isinstance(eid, str) and eid
                    and (client.sid, eid) not in entries, "invalid or reused native witness")
            entries.add((client.sid, eid))
            detail = client.details[mid]
            parts = [profile, identity, client.aid, client.sid, conv, mid, 1, int(rows[0][1]), detail["oabAnchor"]]
            expected = hashlib.sha256(json.dumps(parts, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()
            require(detail["oabOrigin"] == expected, "transcript is not from the original delivery generation")
    require(db.execute("SELECT count(*) FROM channel_messages").fetchone() == (len(entries),),
            "persisted sends and actual insertions disagree")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


class Hub:
    def __init__(self, stack, root, owner, manifest, headed):
        self.root, self.owner, self.headed = root, owner, headed
        self.profile = "verify_" + uuid.uuid4().hex[:12]
        self.identity = "synthetic-" + uuid.uuid4().hex[:12]
        self.oab = package(root, manifest["oab"], "A/oab.exe")
        self.panel = package(root, manifest["panel"], "A/oab-panel.exe")
        self.extension = package(root, manifest["extension"], "A/connectors/omp/agent-bridge.ts")
        self.omp = package(root, manifest["omp"], "omp-windows-x64.exe")
        self.binary = {}
        self.sha = {}
        for label in ("A", "B"):
            folder = root / label
            self.binary[label] = package(root, manifest[label], label + "/oab-server.exe")
            self.sha[label] = digest(self.binary[label])
            if label == "B":
                shutil.copyfile(self.oab, folder / "oab.exe")
                shutil.copytree(self.extension.parents[1], folder / "connectors")
        require(self.sha["A"][:8] != self.sha["B"][:8], "A and B must be distinct builds")
        self.proxy = serve(stack, Proxy(("127.0.0.1", 0 if headed else 10808), Block))
        self.proxy_url = f"http://127.0.0.1:{self.proxy.server_port}"
        windows = Path(os.environ["SystemRoot"])
        system = windows / "System32"
        ps = system / "WindowsPowerShell/v1.0"
        self.env = fixture_home({
            "SystemRoot": str(windows), "WINDIR": str(windows), "COMSPEC": str(system / "cmd.exe"),
            "PATH": os.pathsep.join(map(str, (system, windows, ps))), "PATHEXT": ".COM;.EXE;.BAT;.CMD",
            "COMPUTERNAME": "OABV4", "OTEL_SDK_DISABLED": "true", "OMP_AUTH_ENCRYPT": "false",
            "OAB_NO_TAILSCALE": "true", "AGENT_BRIDGE_STATE_DIR": str(root / "state"),
            "AGENT_BRIDGE_IDENTITY": self.identity, "HTTP_PROXY": self.proxy_url,
            "HTTPS_PROXY": self.proxy_url, "ALL_PROXY": self.proxy_url, "NO_PROXY": "",
        }, root / "hub-home")
        self.dir = root / "state/profiles" / self.profile
        self.dir.mkdir(parents=True)
        self.db = self.dir / "registry-v2.sqlite"
        self.runtime = self.dir / "runtime.json"
        self.panel_view = None
        self.known = set()
        self.current = None
        self.client = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
        with socket.socket() as occupied:
            occupied.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            occupied.bind(("127.0.0.1", 0))
            occupied.listen()
            self.port = occupied.getsockname()[1]
            require(self.port > 1024 and self.port != 4999, "unusable fixture port")
            self.base = f"http://127.0.0.1:{self.port}"
            self.lifecycle = ["--port", str(self.port), "--db", self.db]
            # A live, unrelated listener must not allow a new DB or runtime.
            self.cli("up", *self.lifecycle, "--binary", self.binary["A"], "--sha256", self.sha["A"], ok=False)
            require(not self.runtime.exists() and not self.db.exists(), "opened state despite occupied port")

    def command(self, argv, ok=True):
        result = subprocess.run(argv, cwd=self.root, env=self.env, capture_output=True, timeout=85)
        require((result.returncode == 0) == ok, f"{Path(argv[0]).name} {argv[1]} unexpected exit {result.returncode}")
        return result.stdout

    def cli(self, *args, ok=True):
        return self.command([self.oab, *args, "--profile", self.profile], ok=ok)

    def request(self, path, data=None, key=None):
        headers = {"X-OAB-Profile": self.profile}
        if key:
            headers["X-OAB-Client-Message-Id"] = key
        if data is not None:
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(self.base + path, None if data is None else json.dumps(data).encode(), headers)
        with self.client.open(request, timeout=4) as response:
            require(response.geturl() == self.base + path and response.status == (200 if data is None else 201),
                    "unexpected Hub response")
            return json.load(response)

    def generation(self, label):
        r = json.loads(self.runtime.read_text(encoding="utf-8"))
        response = self.request("/health")
        expected = {"profile": self.profile, "port": self.port, "protocol": 4, "schema": 4,
                    "pid": r["pid"], "procStart": r["proc_start"], "pidDomain": "win32:oabv4",
                    "instanceId": r["instance_id"], "sha256": self.sha[label],
                    "databaseId": hashlib.sha256(r["database"].encode()).hexdigest(), "startedAt": r["started_at"]}
        require(response["status"] == "ok" and response["product"] == "open-agent-bridge"
                and response["httpMcpEndpoint"] == self.base + "/mcp" and response["protocolMajor"] == 2
                and response["hub"] == expected
                and r["protocol"] == r["schema"] == 4 and r["profile"] == self.profile and r["port"] == self.port
                and r["sha256"] == self.sha[label] and r["database_id"] == expected["databaseId"]
                and Path(r["database"]).samefile(self.db) and Path(r["binary"]).samefile(self.binary[label])
                and r["settings"]["no_tailscale"] is True and "admin_token" not in response,
                "wrong Hub owner, profile, package, endpoint or database")
        self.owner.process(r["pid"], self.binary[label], r["proc_start"])
        return expected

    def start(self, command, label):
        started = time.monotonic()
        self.cli(command, *self.lifecycle, "--binary", self.binary[label], "--sha256", self.sha[label])
        generation = self.generation(label)
        require(generation["instanceId"] not in self.known, "expected a fresh Hub instance")
        if self.current:
            require(generation["databaseId"] == self.current["databaseId"], "database changed")
        self.current = generation
        self.known.add(generation["instanceId"])
        print(json.dumps({"step": command, "sha256": self.sha[label], "pid": generation["pid"],
                          "elapsedMs": round((time.monotonic() - started) * 1000)}), flush=True)

    def crash(self):
        observed = self.generation("B")
        require(observed == self.current, "unrecognized crash target")
        self.owner.process(observed["pid"], self.binary["B"], observed["procStart"], crash=True)

    def start_stdio(self, stack):
        self.stdio = Rpc(stack, [self.oab, "mcp", "start", "--profile", self.profile,
                                  "--backend-url", self.base, "--project", self.root, "--identity", "probe",
                                  "--no-auto-start"], self.env, self.root)
        self.stdio.mcp("initialize", {"protocolVersion": "2024-11-05", "capabilities": {},
                                      "clientInfo": {"name": "v4-probe", "version": "1"}})
        self.stdio.write({"jsonrpc": "2.0", "method": "notifications/initialized"})
        self.schema = self.stdio.mcp("tools/list")
        require(self.schema["tools"], "no MCP tools")

    def clients(self, slots, label):
        def ready():
            rows = self.request("/agents?identity=" + self.identity + "&transport=ws")
            require(isinstance(rows, list) and len(rows) <= 2
                    and all(r["pid"] in {s.pid for s in slots} for r in rows), "non-fixture registration")
            return len(rows) == 2 and all(s.route(rows) for s in slots)
        until(ready, "two live direct OMP registrations unavailable")
        for slot in slots:
            slot.rpc.verify_startup()
        require(len({s.sid for s in slots}) == len({s.aid for s in slots}) == 2, "session collision")
        require(self.stdio.mcp("tools/list") == self.schema, "original stdio schema changed")
        probe = self.stdio.mcp("tools/call", {"name": "hub_status", "arguments": {"identity": "probe"}})
        status = json.loads(probe["content"][0]["text"].split("\n\n", 1)[1])
        require(status["httpMcpEndpoint"] == self.base + "/mcp" and status["hubSha256"] == self.sha[label],
                "stdio reached the wrong Hub")
        args = [self.panel, "--backend-url", self.base, "--identity", self.identity, "--profile", self.profile]
        checked = json.loads(self.command(args + ["--self-check"]))
        require(checked["ok"] and checked["profile"] == self.profile and checked["hubSha256"] == self.sha[label]
                and checked["sessionsCount"] == 2 and checked["httpMcpEndpoint"] == self.base + "/mcp",
                "panel HTTP self-check failed")
        if self.headed:
            if not self.panel_view:
                process = subprocess.Popen(args, env=self.env, cwd=self.root, stdout=subprocess.DEVNULL,
                                           stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL)
                self.owner.process(process.pid, self.panel)
                self.panel_view = VisiblePanel(process, self.profile)
            self.panel_view.observe(self.sha[label])
        require(self.current == self.generation(label) and not self.proxy.rejected, "generation drift or proxy leak")

    def send(self, slot, marker):
        key, conv = uuid.uuid4().hex, uuid.uuid4().hex
        request = {"identity": self.identity, "message": marker, "target": slot.aid,
                   "conversationId": conv, "expectsResponse": False}
        response = self.request("/api/v1/send?includeReceipt=true", request, key)
        message = response["message"]
        require(response["ok"] and message["toAgentId"] == slot.aid and message["content"] == marker
                and message["conversationId"] == conv and message["meta"]["targetSessionId"] == slot.sid,
                "incorrect message admission")
        slot.records.append({"mid": message["messageId"], "conv": conv, "marker": marker})

    def receipts(self, slot, terminal=True):
        for record in slot.records:
            def ready():
                snap = self.request(f'/channel/conversations/{record["conv"]}?identity={self.identity}')
                require(len(snap["messages"]) == 1 and snap["messages"][0]["messageId"] == record["mid"],
                        "message lost or duplicated")
                return check_receipts(snap["acknowledgements"], record, slot.aid, terminal)
            until(ready, "missing expected receipt")


def execute(args, owner, root):
    specs = json.loads(args.manifest.read_text(encoding="utf-8-sig"))
    with ExitStack() as stack:
        hub = Hub(stack, root, owner, specs, args.headed)
        version = hub.command([hub.omp, "--version"]).decode("utf-8").strip()
        require(re.search(r"(?<![0-9.])19\.6\.0(?![0-9.+-])", version), "expected real OMP 19.6.0")
        hub.start("up", "A")
        hub.cli("upgrade-hub", *hub.lifecycle, "--binary", hub.binary["B"], "--sha256", "0" * 64, ok=False)
        require(hub.generation("A") == hub.current, "bad digest drained the old process")
        hub.start_stdio(stack)
        markers = [["v4-" + uuid.uuid4().hex for _ in range(3)] for _ in range(2)]
        hub.audit = StartupAudit(owner)
        stack.callback(owner.close, hub.audit.port)
        slots = [Omp(stack, hub, i, markers[1-i]) for i in range(2)]
        hub.clients(slots, "A")
        for slot in slots:
            hub.send(slot, markers[slot.slot][0])
            hub.receipts(slot)
            slot.transcript()
        busy = slots[0]
        command = busy.rpc.begin("prompt", message=busy.model.marker)
        require(busy.model.busy.wait(20), "no active local model turn")
        hub.send(busy, markers[0][1])
        hub.receipts(busy, terminal=False)
        accepted = time.monotonic()
        time.sleep(3.7)
        hub.receipts(busy, terminal=False)
        hub.start("upgrade-hub", "B")
        require(Path(str(hub.db) + ".v4.bak").is_file(), "missing drain backup")
        hub.clients(slots, "B")
        time.sleep(max(0, 6.2 - (time.monotonic() - accepted)))
        hub.receipts(busy, terminal=False)
        require(not busy.model.rejected and not busy.model.release.is_set(), "busy fixture ended early")
        held_ms = round((time.monotonic() - accepted) * 1000)
        busy.model.release.set()
        busy.rpc.finish(command)
        hub.send(slots[1], markers[1][1])
        for slot in slots:
            hub.receipts(slot)
            slot.transcript()
        hub.crash()
        hub.start("up", "B")
        hub.clients(slots, "B")
        for slot in slots:
            hub.send(slot, markers[slot.slot][2])
            hub.receipts(slot)
            slot.transcript()
        for slot in slots:
            slot.transcript()  # also catch leakage to the previously checked slot
        if hub.panel_view:
            hub.panel_view.close()
        # Close adapters normally, then stop this exact generation via the CLI.
        result = {"fixedSessionCount": 2, "witnesses": 6, "busyAfterAcceptanceMs": held_ms,
                  "ompReadyMs": [s.ready_ms for s in slots], "sameStdio": True,
                  "auditedProcessStarts": [s.owned_starts for s in slots], "startupPowerShellCount": 0,
                  "sessionStartToHelloOkMs": [s.rpc.startup_ms for s in slots],
                  "panel": "same visible HWND, profile and A/B titles" if args.headed else "HTTP self-check only"}
    require(hub.generation("B") == hub.current, "last generation changed before shutdown")
    hub.cli("down", *hub.lifecycle)
    with closing(sqlite3.connect(hub.db.as_uri() + "?mode=ro", uri=True)) as db:
        verify_database(db, hub.profile, hub.identity, slots)
    print(json.dumps(result), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--headed", action="store_true")
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    require(os.name == "nt" and sys.maxsize > 2**32 and sys.flags.isolated and sys.flags.no_site
            and sys.dont_write_bytecode, "use Windows x64 Python -I -S -B")
    if args.headed:
        require(not ctypes.windll.shell32.IsUserAnAdmin(), "headed mode requires an ordinary interactive user")
    else:
        require(os.environ.get("GITHUB_ACTIONS") == "true" and os.environ.get("RUNNER_OS") == "Windows"
                and os.environ.get("OAB_CI_RUNNER_ENVIRONMENT") == "github-hosted", "use a hosted Windows runner")
    if args.worker:
        handshake = json.loads(sys.stdin.buffer.readline())
        execute(args, Ownership(handshake["job"]), Path(handshake["directory"]))
    else:
        supervise()


if __name__ == "__main__":
    main()
