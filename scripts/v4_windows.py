"""Windows V4 continuity gate. Hosted CI is headless; --headed requires an
explicit, interactive, non-elevated operator on a separate reviewed run.

Run python -I -S -B scripts/v4_windows.py --manifest PATH [--headed].
The manifest maps oab, panel, A, B, omp and extension to {path, sha256}.
Only the hosted workflow obtains OMP. This runner never downloads anything,
uses configured accounts, or sends a prompt to a real model.

execute() is the scenario, one named and timed step after another.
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
import urllib.error
import urllib.request
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parent))
from v4_checks import REPORTED, CheckFailed, capture, expect, report, require, source_versions, step, tail, until
from v4_owned import Ownership, StartupAudit, VisiblePanel, supervise
from v4_omp import Block, Omp, Proxy, Rpc, check_startup, fixture_home, serve

BACKSTOP = 420  # the whole worker; every step has its own, much shorter limit


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def package(root, source, relative):
    path = Path(source["path"]).resolve(strict=True)
    dest = root / relative
    dest.parent.mkdir(parents=True, exist_ok=True)
    require(not dest.exists(), "package collision: " + relative)
    shutil.copyfile(path, dest)
    require(digest(dest) == source["sha256"].lower(), "input digest mismatch: " + relative)
    return dest


def check_receipts(acks, record, aid, terminal):
    states = []
    for ack in acks:
        expect("receipt", ack, {"messageId": record["mid"], "conversationId": record["conv"], "attemptCount": 1})
        state = ack["state"]
        require(state in {"queued", "delivered_to_bridge", "accepted", "native_inserted"},
                f"negative, unknown or overstated receipt: {state}")
        if state in {"accepted", "native_inserted"}:
            expect(f"{state} receipt", ack, {"actorId": aid, "actorType": "client"})
            states.append(state)
    require(len(states) == len(set(states)), f"duplicate adapter receipt: {', '.join(states)}")
    return "accepted" in states and (not terminal or "native_inserted" in states)


def verify_database(db, profile, identity, clients, schema):
    """After shutdown, correlate transport scope, durable witness and RPC details.
    Do not print a private receipt, token, model body or complete runtime record."""
    expect("database", {"schema": db.execute("PRAGMA user_version").fetchone()[0],
                        "integrity": db.execute("PRAGMA integrity_check").fetchall()},
           {"schema": schema, "integrity": [("ok",)]})
    entries = set()
    for client in clients:
        for record in client.records:
            mid, conv = record["mid"], record["conv"]
            rows = db.execute("SELECT session_id,session_epoch FROM oab_delivery_bindings "
                              "WHERE message_id=? AND conversation_id=? AND attempt=1 AND actor_id=? AND identity=?",
                              (mid, conv, client.aid, identity)).fetchall()
            require(len(rows) == 1, f"{len(rows)} delivery bindings for one message")
            require(rows[0][0] == client.sid and int(rows[0][1]) > 0, "delivery bound to another session or no epoch")
            acks = [json.loads(r[0]) for r in db.execute("SELECT payload_json FROM channel_acks WHERE message_id=?", (mid,))]
            require(check_receipts(acks, record, client.aid, True),
                    f"incomplete durable receipts: {', '.join(a['state'] for a in acks) or 'none'}")
            proof = next(a for a in acks if a["state"] == "native_inserted")["_oabNativeInsertionV4"]
            eid = proof["nativeEntryId"]
            require(proof["nativeSessionId"] == client.sid and isinstance(eid, str) and eid, "invalid native witness")
            require((client.sid, eid) not in entries, "native witness used for two messages")
            entries.add((client.sid, eid))
            detail = client.details[mid]
            parts = [profile, identity, client.aid, client.sid, conv, mid, 1, int(rows[0][1]), detail["oabAnchor"]]
            expected = hashlib.sha256(json.dumps(parts, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()
            require(detail["oabOrigin"] == expected, "transcript is not from the original delivery generation")
    sent = db.execute("SELECT count(*) FROM channel_messages").fetchone()[0]
    require(sent == len(entries), f"{sent} persisted sends but {len(entries)} actual insertions")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


class Hub:
    def __init__(self, stack, root, owner, manifest, headed, versions):
        self.root, self.owner, self.headed, self.versions = root, owner, headed, versions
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

    def refuse_occupied_port(self):
        """A live, unrelated listener must not allow a new DB or runtime."""
        with socket.socket() as occupied:
            occupied.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            occupied.bind(("127.0.0.1", 0))
            occupied.listen()
            self.port = occupied.getsockname()[1]
            require(self.port > 1024 and self.port != 4999, "unusable fixture port")
            self.base = f"http://127.0.0.1:{self.port}"
            self.lifecycle = ["--port", str(self.port), "--db", self.db]
            self.cli("up", *self.lifecycle, "--binary", self.binary["A"], "--sha256", self.sha["A"],
                     refusal="could not verify local Hub endpoint")
            require(not self.runtime.exists() and not self.db.exists(), "opened state despite occupied port")

    def command(self, argv, refusal=None):
        """Expect success, or a refusal for exactly the given reason."""
        code, stdout, stderr = capture(argv, env=self.env, cwd=self.root)
        name = f"{Path(argv[0]).stem} {argv[1]}"
        if refusal is None:
            require(code == 0, f"{name} exited with code {code}{tail(stderr)}")
        else:
            require(code != 0 and refusal in stderr.decode("utf-8", "replace"),
                    f'{name} should refuse with "{refusal}", but exited with code {code}{tail(stderr)}')
        return stdout

    def cli(self, *args, refusal=None):
        return self.command([self.oab, *args, "--profile", self.profile], refusal)

    def request(self, path, data=None, key=None):
        headers = {"X-OAB-Profile": self.profile}
        if key:
            headers["X-OAB-Client-Message-Id"] = key
        if data is not None:
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(self.base + path, None if data is None else json.dumps(data).encode(), headers)
        try:
            with self.client.open(request, timeout=4) as response:
                require(response.geturl() == self.base + path and response.status == (200 if data is None else 201),
                        f"unexpected Hub response {response.status} to {path}")
                return json.load(response)
        except urllib.error.HTTPError as error:
            raise CheckFailed(f"Hub answered {error.code} to {path}") from None

    def generation(self, label):
        r = json.loads(self.runtime.read_text(encoding="utf-8"))
        health = self.request("/health")
        schema, protocol, major = self.versions
        hub = {"profile": self.profile, "port": self.port, "protocol": protocol, "schema": schema,
               "pid": r["pid"], "procStart": r["proc_start"], "pidDomain": "win32:oabv4",
               "instanceId": r["instance_id"], "sha256": self.sha[label],
               "databaseId": hashlib.sha256(r["database"].encode()).hexdigest(), "startedAt": r["started_at"]}
        expect("Hub identity in /health", health["hub"], hub, exact=True)
        expect("/health", health, {"status": "ok", "product": "open-agent-bridge", "protocolMajor": major,
                                   "httpMcpEndpoint": self.base + "/mcp"})
        require("admin_token" not in health, "/health exposes the admin token")
        expect("runtime.json", r, {"protocol": protocol, "schema": schema, "profile": self.profile, "port": self.port,
                                   "sha256": self.sha[label], "database_id": hub["databaseId"]})
        require(Path(r["database"]).samefile(self.db), "the Hub uses another database")
        require(Path(r["binary"]).samefile(self.binary[label]), f"the Hub does not run the package of build {label}")
        require(r["settings"]["no_tailscale"] is True, "the Hub lost its no-Tailscale setting")
        self.owner.process(r["pid"], self.binary[label], r["proc_start"])
        return hub

    def unchanged(self, label, reason):
        expect(reason, self.generation(label), self.current, exact=True)

    def start(self, command, label):
        self.cli(command, *self.lifecycle, "--binary", self.binary[label], "--sha256", self.sha[label])
        generation = self.generation(label)
        require(generation["instanceId"] not in self.known, "expected a fresh Hub instance")
        if self.current:
            require(generation["databaseId"] == self.current["databaseId"], "database changed")
        self.current = generation
        self.known.add(generation["instanceId"])

    def crash(self):
        self.unchanged("B", "crash target")
        self.owner.process(self.current["pid"], self.binary["B"], self.current["procStart"], crash=True)

    def start_stdio(self, stack):
        self.stdio = Rpc(stack, "oab mcp start", [self.oab, "mcp", "start", "--profile", self.profile,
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
                    and all(r["pid"] in {s.pid for s in slots} for r in rows),
                    f"a registration that is not one of the two OMP sessions, {len(rows)} in all")
            live[:] = [s.route(rows) for s in slots]
            return all(live)
        live = []
        until(ready, lambda: f"{sum(live)} of 2 OMP sessions registered, connected and healthy")
        for slot in slots:
            slot.rpc.verify_startup()
        check_startup([slot.rpc.startup_ms for slot in slots])
        require(len({s.sid for s in slots}) == len({s.aid for s in slots}) == 2, "the two sessions share an id")
        require(self.stdio.mcp("tools/list") == self.schema, "original stdio schema changed")
        probe = self.stdio.mcp("tools/call", {"name": "hub_status", "arguments": {"identity": "probe"}})
        status = json.loads(probe["content"][0]["text"].split("\n\n", 1)[1])
        reached = {"httpMcpEndpoint": self.base + "/mcp", "hubSha256": self.sha[label]}
        expect("hub_status over the original stdio", status, reached)
        args = [self.panel, "--backend-url", self.base, "--identity", self.identity, "--profile", self.profile]
        checked = json.loads(self.command(args + ["--self-check"]))
        expect("panel --self-check", checked, {"ok": True, "profile": self.profile, "sessionsCount": 2, **reached})
        if self.headed:
            if not self.panel_view:
                process = subprocess.Popen(args, env=self.env, cwd=self.root, stdout=subprocess.DEVNULL,
                                           stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL)
                self.owner.process(process.pid, self.panel)
                self.panel_view = VisiblePanel(process, self.profile)
            self.panel_view.observe(self.sha[label])
        self.unchanged(label, "Hub after its clients connected")
        self.proxy.verify()

    def send(self, slot, marker):
        key, conv = uuid.uuid4().hex, uuid.uuid4().hex
        request = {"identity": self.identity, "message": marker, "target": slot.aid,
                   "conversationId": conv, "expectsResponse": False}
        response = self.request("/api/v1/send?includeReceipt=true", request, key)
        message = response["message"]
        require(response["ok"] is True, "the Hub did not admit the message")
        expect("admitted message", message, {"toAgentId": slot.aid, "content": marker, "conversationId": conv})
        expect("admitted message", message["meta"], {"targetSessionId": slot.sid})
        slot.records.append({"mid": message["messageId"], "conv": conv, "marker": marker})

    def receipts(self, slot, terminal=True):
        for record in slot.records:
            def ready():
                snap = self.request(f'/channel/conversations/{record["conv"]}?identity={self.identity}')
                require([m["messageId"] for m in snap["messages"]] == [record["mid"]],
                        f"message lost or duplicated: {len(snap['messages'])} in its conversation")
                seen[:] = [a["state"] for a in snap["acknowledgements"]]
                return check_receipts(snap["acknowledgements"], record, slot.aid, terminal)
            seen = []
            until(ready, lambda: f"{slot.name}: no {'native_inserted' if terminal else 'accepted'} receipt "
                                 f"(receipts so far: {', '.join(seen) or 'none'})")

    def deliver(self, slot, marker):
        self.send(slot, marker)
        self.receipts(slot)
        slot.transcript()


def execute(args, owner, root):
    with step("read versions and packages", 60):
        versions = source_versions()
        print("expecting", versions, flush=True)
        stack = ExitStack()
        hub = Hub(stack, root, owner, json.loads(args.manifest.read_text(encoding="utf-8-sig")), args.headed, versions)
        omp = hub.command([hub.omp, "--version"]).decode("utf-8").strip()
        require(re.search(r"(?<![0-9.])19\.6\.0(?![0-9.+-])", omp), f"expected real OMP 19.6.0, got {omp[:40]!r}")
    with step("refuse an occupied port", 65):
        hub.refuse_occupied_port()
    with step("oab up starts Hub A", 75):
        hub.start("up", "A")
    with step("upgrade with a wrong digest leaves Hub A alone", 75):
        hub.cli("upgrade-hub", *hub.lifecycle, "--binary", hub.binary["B"], "--sha256", "0" * 64,
                refusal="Hub SHA-256 mismatch")
        hub.unchanged("A", "Hub after the refused upgrade")
    with step("start a stdio MCP client", 75):
        hub.start_stdio(stack)
        hub.audit = StartupAudit(owner)
        stack.callback(owner.close, hub.audit.port)
    markers = [["v4-" + uuid.uuid4().hex for _ in range(3)] for _ in range(2)]
    slots = []
    for i in range(2):
        with step(f"start OMP session {i}", 90):
            slots.append(Omp(stack, hub, i, markers[1-i]))
    busy, idle = slots
    with step("both sessions, stdio and panel reach Hub A", 75):
        hub.clients(slots, "A")
    for slot in slots:
        with step(f"deliver to {slot.name} on Hub A", 60):
            hub.deliver(slot, markers[slot.slot][0])
    with step("a busy session accepts a message", 60):
        command = busy.rpc.begin("prompt", message=busy.model.marker)
        require(busy.model.busy.wait(20), "no active local model turn within 20 s")
        hub.send(busy, markers[0][1])
        hub.receipts(busy, terminal=False)
        accepted = time.monotonic()
        time.sleep(3.7)
        hub.receipts(busy, terminal=False)
    with step("upgrade-hub switches to Hub B during the busy turn", 75):
        hub.start("upgrade-hub", "B")
        backup = Path(f"{hub.db}.v{versions.schema}.bak")
        require(backup.is_file(), f"missing drain backup {backup.name}")
    with step("both sessions, stdio and panel reach Hub B", 75):
        hub.clients(slots, "B")
    with step("the busy turn outlives the switch, then its message is inserted", 75):
        time.sleep(max(0, 6.2 - (time.monotonic() - accepted)))
        hub.receipts(busy, terminal=False)
        busy.model.verify()
        require(not busy.model.release.is_set(), "busy fixture ended early")
        held_ms = round((time.monotonic() - accepted) * 1000)
        busy.model.release.set()
        busy.rpc.finish(command)
        hub.send(idle, markers[1][1])
        for slot in slots:
            hub.receipts(slot)
            slot.transcript()
    with step("oab up recovers Hub B after a crash", 75):
        hub.crash()
        hub.start("up", "B")
    with step("both sessions, stdio and panel reconnect after the crash", 75):
        hub.clients(slots, "B")
    for slot in slots:
        with step(f"deliver to {slot.name} after the crash", 60):
            hub.deliver(slot, markers[slot.slot][2])
    with step("no message leaked into the other session", 60):
        for slot in slots:
            slot.transcript()
    with step("panel, OMP, stdio and fixtures close cleanly", 90):
        if hub.panel_view:
            hub.panel_view.close()
        stack.close()
    with step("oab down stops exactly this Hub", 75):
        hub.unchanged("B", "Hub before shutdown")
        hub.cli("down", *hub.lifecycle)
    with step("the database proves every delivery", 30):
        with closing(sqlite3.connect(hub.db.as_uri() + "?mode=ro", uri=True)) as db:
            verify_database(db, hub.profile, hub.identity, slots, versions.schema)
    print(json.dumps({
        "fixedSessionCount": 2, "witnesses": 6, "busyAfterAcceptanceMs": held_ms,
        "ompReadyMs": [s.ready_ms for s in slots], "sameStdio": True,
        "auditedProcessStarts": [s.owned_starts for s in slots], "startupPowerShellCount": 0,
        "sessionStartToHelloOkMs": [s.rpc.startup_ms for s in slots],
        "panel": "same visible HWND, profile and A/B titles" if args.headed else "HTTP self-check only"}), flush=True)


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
    elif not supervise(BACKSTOP):
        sys.exit(REPORTED)


if __name__ == "__main__":
    try:
        main()
    except (CheckFailed, OSError) as error:
        report(str(error))
        sys.exit(REPORTED)
