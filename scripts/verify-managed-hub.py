"""GitHub-hosted Windows smoke for the opt-in managed Hub; synthetic data only."""
import argparse
from contextlib import ExitStack
from fixtures.genuine_omp import Omp
import hashlib
import json
import os
from pathlib import Path
import queue
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import urllib.request
import uuid


def require(value, reason):
    if not value:
        raise AssertionError(reason)


def milestone(stage):
    print(f"managed-smoke: {stage}", flush=True)


def stop_owned(child):
    # Popen retains the exact Windows process handle; never terminate by
    # image name or discovery of unrelated processes on the runner.
    if child.poll() is None:
        child.kill()
    child.wait(timeout=5)


def smoke(args, root):
    milestone("fixture setup")
    root = Path(root)
    oab = root / "oab.exe"
    shutil.copy2(args.oab, oab)
    shutil.copy2(args.baseline, root / "oab-server.exe")
    db = root / "registry-v2.sqlite"
    base = "http://127.0.0.1:4999"
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    identity = "synthetic-upgrade-check"
    env = {**os.environ, "AGENT_BRIDGE_STATE_DIR": str(root), "XDG_RUNTIME_DIR": str(root),
           "OAB_BACKEND_URL": base, "OAB_DB": str(db), "OAB_NO_TAILSCALE": "true"}
    process = None
    omp_resources = ExitStack()
    known = set()

    def cli(*command):
        milestone(f"cli {command[0]} start")
        # Use files rather than capture pipes for short-lived coordinator
        # calls. Wait for its own process, not pipe EOF in Windows descendants.
        with tempfile.TemporaryFile(dir=root) as out, tempfile.TemporaryFile(dir=root) as err:
            child = subprocess.Popen([str(oab), *command], env=env, cwd=root,
                                     stdin=subprocess.DEVNULL, stdout=out, stderr=err)
            try:
                result = child.wait(timeout=35)
            except subprocess.TimeoutExpired:
                milestone(f"cli {command[0]} timeout")
                stop_owned(child)
                raise
            milestone(f"cli {command[0]} exit {result}")
            out.seek(0)
            err.seek(0)
            return subprocess.CompletedProcess(command, result, out.read(12288).decode(errors="replace"),
                                               err.read(12288).decode(errors="replace"))

    def http(path, data=None):
        headers = {"Content-Type": "application/json"} if data is not None else {}
        request = urllib.request.Request(base + path, None if data is None else json.dumps(data).encode(), headers)
        with opener.open(request, timeout=2) as response:
            return json.load(response)

    def add_stdio():
        child = subprocess.Popen(
            [str(oab), "mcp", "start", "--project", str(root), "--identity", identity, "--no-auto-start"],
            env=env, cwd=root, text=True, encoding="utf-8", stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        )
        frames = queue.Queue()

        def read():
            for line in child.stdout:
                try:
                    frames.put(json.loads(line))
                except ValueError as exc:
                    frames.put(exc)
            frames.put(None)

        threading.Thread(target=read, daemon=True).start()
        return child, frames

    try:
        enroll = ("up", "--managed-hub", "--hub-sha256", args.baseline_sha256,
                  "--backend-url", base, "--db", str(db))
        # Same port and protocol family; the blocker is an owned ordinary
        # listener, never a service or a process installed on this runner.
        milestone("occupied-port fixture")
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as blocker:
            blocker.bind(("127.0.0.1", 4999))
            blocker.listen(1)
            blocked = cli(*enroll)
            require(blocked.returncode != 0 and "could not exclusively bind IPv4 port" in blocked.stderr,
                    "occupied listener was not identified by local bind: " + blocked.stderr)
            require(not db.exists(), "occupied listener allowed the managed database to be opened")
            require(blocker.getsockname()[1] == 4999, "the owned listener was unexpectedly altered")

        milestone("free-port enrollment")
        result = cli(*enroll)
        require(result.returncode == 0, "could not enroll managed test Hub: " + result.stderr)
        milestone("baseline health")
        old = http("/health")
        old_id = old["managedHub"]["instanceId"]
        database_id = old["managedHub"]["databaseId"]
        require(len(database_id) == 64, "missing frozen database identity")
        known.add(old_id)
        message, conversation = uuid.uuid4().hex, uuid.uuid4().hex
        milestone("persist synthetic inbox record")
        initial = http("/channel/messages", {
            "messageId": message, "conversationId": conversation, "fromAgentId": "ci-fixture",
            "toAgentId": "ci-inbox-only", "content": "ordinary isolated managed Hub smoke", "identity": identity,
        })
        require(isinstance(initial, dict), "synthetic record was not accepted")

        milestone("spawn original stdio adapter")
        process, frames = add_stdio()

        def rpc(idx, method, params=None):
            milestone(f"stdio RPC {idx} {method}")
            request = {"jsonrpc": "2.0", "id": idx, "method": method, "params": params or {}}
            process.stdin.write(json.dumps(request) + "\n")
            process.stdin.flush()
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                reply = frames.get(timeout=max(0.01, deadline - time.monotonic()))
                require(isinstance(reply, dict), "MCP stdout closed or was not JSON-RPC")
                if reply.get("id") == idx:
                    require("result" in reply and "error" not in reply, "MCP call did not succeed")
                    return reply["result"]
            raise AssertionError("missing MCP response")

        rpc(1, "initialize", {"protocolVersion":"2024-11-05", "capabilities":{},
                              "clientInfo":{"name":"upgrade-ci", "version":"1"}})
        process.stdin.write('{"jsonrpc":"2.0","method":"notifications/initialized"}\n')
        process.stdin.flush()
        tools_before = rpc(2, "tools/list")
        before = rpc(3, "tools/call", {"name":"hub_status", "arguments":{"identity":identity}})
        require(not before.get("isError", False), "old Hub unavailable through the adapter")

        if args.genuine_omp:
            milestone("start pinned genuine OMP")
            markers = [f"native-before-{uuid.uuid4().hex}"]
            omp = Omp(omp_resources, root, args.genuine_omp, oab, env, identity, base, stop_owned)
            omp.route(http, first=True)
            omp.deliver(http, markers)
            milestone("genuine OMP native delivery confirmed before upgrade")

        command = ("upgrade-hub", "--binary", str(args.candidate), "--backend-url", base, "--db", str(db))
        wrong = "0" * 64 if args.candidate_sha256 != "0" * 64 else "1" * 64
        milestone("reject wrong candidate digest")
        require(cli(*command, "--sha256", wrong).returncode != 0, "bad digest was accepted")
        require(http("/health")["managedHub"]["instanceId"] == old_id, "bad digest stopped the old Hub")

        milestone("replace baseline with optimized fixture")
        begin = time.perf_counter()
        result = cli(*command, "--sha256", args.candidate_sha256)
        elapsed_ms = round((time.perf_counter() - begin) * 1000, 1)
        require(result.returncode == 0, "managed replacement failed: " + result.stderr)
        milestone("read replacement health")
        replacement = http("/health")
        new_id = replacement["managedHub"]["instanceId"]
        known.add(new_id)
        require(replacement["managedHub"]["databaseId"] == database_id, "replacement changed database identity")
        require(new_id != old_id and replacement["status"] == "ok", "instance did not change")

        require(process.poll() is None and rpc(4, "tools/list") == tools_before,
                "the original stdio process or its tool contract changed")
        after = rpc(5, "tools/call", {"name":"hub_status", "arguments":{"identity":identity}})
        require(not after.get("isError", False), "new Hub unavailable through the same adapter")
        milestone("verify durable inbox record")
        observed = http(f"/channel/conversations/{conversation}?identity={identity}")
        require([m["messageId"] for m in observed["messages"]] == [message],
                "original database record was lost or duplicated")
        if args.genuine_omp:
            markers.append(f"native-after-{uuid.uuid4().hex}")
            omp.route(http, first=False)
            omp.deliver(http, markers)
            milestone("same genuine OMP PID/SID confirmed with both unique transcript entries")
        print(json.dumps({"mode": "isolated Windows one-shot smoke", "upgradeCommandMs": elapsed_ms,
                          "sameStdio": True, "schemaPreserved": True, "newHubInstance": True}))
    finally:
        milestone("fixture cleanup start")
        try:
            omp_resources.close()
        finally:
            if process is not None:
                process.stdin.close()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    stop_owned(process)
            try:
                health = http("/health")
                instance = health.get("managedHub", {}).get("instanceId")
                if instance in known:
                    cli("down", "--backend-url", base)
                    for _ in range(30):
                        try:
                            http("/health")
                        except OSError:
                            break
                        time.sleep(0.1)
            except OSError:
                pass


def main():
    if os.name != "nt" or os.environ.get("RUNNER_OS") != "Windows" or os.environ.get("GITHUB_ACTIONS") != "true":
        raise SystemExit("Run only in the isolated Windows GitHub Actions verification job.")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oab", required=True, type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("--baseline", required=True, type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("--candidate", required=True, type=lambda value: Path(value).resolve(strict=True))
    parser.add_argument("--baseline-sha256", required=True)
    parser.add_argument("--candidate-sha256", required=True)
    parser.add_argument("--genuine-omp", type=lambda value: Path(value).resolve(strict=True))
    args = parser.parse_args()
    milestone("validate fixture digests")
    for name in ("baseline", "candidate"):
        path = getattr(args, name)
        declared = getattr(args, name + "_sha256").lower()
        require(hashlib.sha256(path.read_bytes()).hexdigest() == declared, "fixture executable digest mismatch")
        setattr(args, name + "_sha256", declared)
    require(args.baseline_sha256 != args.candidate_sha256, "use two different verified builds")
    with tempfile.TemporaryDirectory(prefix="oab-managed-ci-") as root:
        smoke(args, root)


if __name__ == "__main__":
    main()
