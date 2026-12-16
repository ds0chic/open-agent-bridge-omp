"""GitHub-hosted Windows smoke for the opt-in managed Hub; synthetic data only."""
import argparse
from contextlib import ExitStack
import ctypes as c
from ctypes import wintypes as w
from contextlib import contextmanager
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


def windows_creation_token(process_handle):
    api = c.WinDLL("kernel32", use_last_error=True)
    times = api.GetProcessTimes
    times.restype = w.BOOL
    times.argtypes = (w.HANDLE,) + (c.POINTER(w.FILETIME),) * 4
    creation, exit_time, kernel_time, user_time = (w.FILETIME() for _ in range(4))
    if not times(process_handle, c.byref(creation), c.byref(exit_time), c.byref(kernel_time), c.byref(user_time)):
        raise c.WinError(c.get_last_error())
    return str((creation.dwHighDateTime << 32) | creation.dwLowDateTime)


@contextmanager
def wait_owned_candidate(pid):
    """An observation-only handle from the nonce-attested simulated candidate."""
    assert 0 < pid < 2**32
    api = c.WinDLL("kernel32", use_last_error=True)
    signatures = {
        "OpenProcess": (w.HANDLE, (w.DWORD, w.BOOL, w.DWORD)),
        "WaitForSingleObject": (w.DWORD, (w.HANDLE, w.DWORD)),
        "GetExitCodeProcess": (w.BOOL, (w.HANDLE, c.POINTER(w.DWORD))),
        "CloseHandle": (w.BOOL, (w.HANDLE,)),
    }
    for name, (restype, args) in signatures.items():
        fn = getattr(api, name)
        fn.restype, fn.argtypes = restype, args
    handle = api.OpenProcess(0x100000 | 0x1000, False, pid)
    if not handle:
        raise c.WinError(c.get_last_error())

    def wait(ms):
        if api.WaitForSingleObject(handle, ms) != 0:
            raise RuntimeError("reserved fixture did not exit within the owned wait budget")
        code = w.DWORD()
        if not api.GetExitCodeProcess(handle, c.byref(code)):
            raise c.WinError(c.get_last_error())
        return code.value

    try:
        yield wait
    finally:
        api.CloseHandle(handle)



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

    def add_stdio(auto_start=False, stderr=subprocess.DEVNULL):
        child = subprocess.Popen(
            [str(oab), "mcp", "start", "--project", str(root), "--identity", identity]
            + ([] if auto_start else ["--no-auto-start"]),
            env=env, cwd=root, text=True, encoding="utf-8", stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=stderr,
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

        if args.start_race:
            record_dir = Path(os.environ["LOCALAPPDATA"]) / "open-agent-bridge-hub-dev" / database_id
            require(cli("down", "--backend-url", base).returncode == 0, "initial test Hub down failed")
            for _ in range(50):
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
                    probe.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
                    try:
                        probe.bind(("127.0.0.1", 4999))
                        break
                    except OSError as error:
                        if error.winerror not in (10013, 10048):
                            raise
                time.sleep(.1)
            else:
                raise AssertionError("could not prove baseline test port vacant")
            import msvcrt  # Windows-only test for the same isolated switch-lease region.
            busy = "another Hub start or upgrade is in progress"
            log_path = root / "owned-race-stdio.stderr"
            with log_path.open("wb") as log:
                race_process, race_frames = add_stdio(auto_start=True, stderr=log)
            race_result = queue.Queue(maxsize=1)
            go = threading.Barrier(2, timeout=5)

            def start_cli_racer():
                try:
                    go.wait()
                    race_result.put(cli("up", "--backend-url", base))
                except Exception as error:
                    race_result.put(error)

            cli_thread = threading.Thread(target=start_cli_racer, daemon=True)
            try:
                with Path(str(db) + ".oab-switch.lock").open("r+b", buffering=0) as lock:
                    # Region overlaps Rust File::try_lock's exclusive Windows lock.
                    # No data writes; keeping this owned handle creates a deterministic
                    # pre-ready barrier shared by both actual startup entry points.
                    msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
                    try:
                        cli_thread.start()
                        go.wait()
                        race_process.stdin.write(json.dumps({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
                            "protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"upgrade-race-ci","version":"1"}}}) + "\n")
                        race_process.stdin.flush()
                        race_reply = race_frames.get(timeout=10)
                        require(isinstance(race_reply, dict) and race_reply.get("id") == 1 and "result" in race_reply,
                                "ordinary MCP initialize failed during managed startup contention")
                        outcome = race_result.get(timeout=40)
                        require(isinstance(outcome, subprocess.CompletedProcess)
                                and outcome.returncode != 0 and busy in outcome.stderr,
                                "managed CLI startup did not acknowledge the held switch lease")
                        deadline = time.monotonic() + 10
                        while time.monotonic() < deadline:
                            with log_path.open("rb") as owned_log:
                                bounded = owned_log.read(16384)
                            if any(b"[oab-mcp] backend unavailable at startup" in line and busy.encode() in line
                                   for line in bounded.splitlines()):
                                break
                            time.sleep(.05)
                        else:
                            raise AssertionError("inconclusive: managed MCP startup did not acknowledge the held switch lease")
                        milestone("both real startup paths observed the held pre-ready switch lease")
                    finally:
                        msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
                require(cli("up", "--backend-url", base).returncode == 0, "managed startup failed after switch lease release")
                for _ in range(50):
                    try:
                        restarted = http("/health")
                    except OSError:
                        time.sleep(.1)
                        continue
                    if restarted.get("status") == "ok":
                        break
                    time.sleep(.1)
                else:
                    raise AssertionError("raced auto-start did not converge on a ready managed Hub")
                new_old = restarted["managedHub"]["instanceId"]
                if restarted["managedHub"]["databaseId"] == database_id:
                    known.add(new_old)
                record = json.loads((record_dir / "instance.json").read_bytes())
                deployment = json.loads((record_dir / "deployment.json").read_bytes())
                require(new_old != old_id and restarted["managedHub"]["databaseId"] == database_id
                        and record["id"] == new_old and record["artifact"]["sha256"] == args.baseline_sha256
                        and deployment["active_instance"] == new_old and deployment.get("pending") is None,
                        "raced auto-start did not converge on a single committed baseline owner")
                old_id = new_old
                race_process.stdin.write(json.dumps({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{
                    "name":"hub_status","arguments":{"identity":identity}}}) + "\n")
                race_process.stdin.flush()
                reply = race_frames.get(timeout=10)
                require(isinstance(reply, dict) and reply.get("id") == 2
                        and isinstance(reply.get("result"), dict) and not reply["result"].get("isError", False),
                        "the same contending MCP adapter did not reach the ready Hub")
                milestone("one committed database owner after lease release; same MCP adapter served hub_status")
            finally:
                race_process.stdin.close()
                try:
                    require(race_process.wait(5) == 0, "racing stdio adapter did not exit cleanly")
                except subprocess.TimeoutExpired:
                    stop_owned(race_process)
                    raise RuntimeError("racing stdio adapter needed forced cleanup")
                finally:
                    if cli_thread.ident is not None:
                        cli_thread.join(40)
                        require(not cli_thread.is_alive(), "owned CLI restart racer still running")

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

        if args.incompatible_candidate:
            old_instance = http("/health")["managedHub"]
            journal = Path(os.environ["LOCALAPPDATA"]) / "open-agent-bridge-hub-dev" / database_id / "deployment.json"
            before_journal = journal.read_bytes()
            unexpected_launch = root / "incompatible-launched.qa"
            result = cli("upgrade-hub", "--backend-url", base, "--db", str(db),
                         "--binary", str(args.incompatible_candidate), "--sha256", args.incompatible_sha256)
            require(result.returncode != 0 and "differs in product, protocol, database schema or architecture" in result.stderr,
                    "valid digest with incompatible declaration must be refused during package validation")
            after_reject = http("/health")
            require(after_reject["status"] == "ok" and after_reject["managedHub"] == old_instance
                    and journal.read_bytes() == before_journal and not unexpected_launch.exists(),
                    "incompatible declaration changed instance or journal or launched the candidate")
            milestone("correct digest incompatible declaration refused before replacement")

        if args.interrupt_candidate:
            record_dir = Path(os.environ["LOCALAPPDATA"]) / "open-agent-bridge-hub-dev" / database_id
            notice = root / "reserved-candidate.qa"
            release = root / "reserved-candidate-exit.qa"
            with tempfile.TemporaryFile(dir=root) as out, tempfile.TemporaryFile(dir=root) as err:
                coordinator = subprocess.Popen([str(oab), "upgrade-hub", "--backend-url", base,
                    "--db", str(db), "--binary", str(args.interrupt_candidate), "--sha256", args.interrupt_sha256],
                    env=env, cwd=root, stdin=subprocess.DEVNULL, stdout=out, stderr=err)
                try:
                    deadline = time.monotonic() + 18
                    while time.monotonic() < deadline and coordinator.poll() is None and not notice.is_file():
                        time.sleep(.05)
                    require(coordinator.poll() is None and notice.is_file(), "owned coordinator did not reach reserved fixture")
                    reservation, candidate_pid = notice.read_text(encoding="ascii").splitlines()
                    pending = json.loads((record_dir / "deployment.json").read_bytes())["pending"]
                    require(pending["instance"] == reservation and pending["coordinator"]["pid"] == coordinator.pid
                            and pending["coordinator"]["procStart"] == windows_creation_token(int(coordinator._handle))
                            and pending["artifact"]["sha256"] == args.interrupt_sha256,
                            "journal does not attest the tracked coordinator and reserved fixture")
                    with wait_owned_candidate(int(candidate_pid)) as wait_candidate:
                        stop_owned(coordinator)
                        require(coordinator.returncode == 1, "owned coordinator did not report the intended termination")
                        persisted = json.loads((record_dir / "deployment.json").read_bytes())
                        require(persisted["pending"] == pending, "pending reservation changed after coordinator interruption")
                        release.touch(exist_ok=False)
                        require(wait_candidate(8000) == 51, "reserved fixture did not exit as arranged")
                finally:
                    if not release.exists():
                        release.touch()
                    if coordinator.poll() is None:
                        stop_owned(coordinator)
            recovered = cli("upgrade-hub", "--recover", "--backend-url", base, "--db", str(db))
            restored = http("/health")
            instance = restored["managedHub"]["instanceId"]
            if restored["managedHub"]["databaseId"] == database_id:
                known.add(instance)
            record = json.loads((record_dir / "instance.json").read_bytes())
            deployment = json.loads((record_dir / "deployment.json").read_bytes())
            require(recovered.returncode == 0 and restored["status"] == "ok" and instance != old_id
                    and restored["managedHub"]["databaseId"] == database_id and deployment.get("pending") is None
                    and record["artifact"]["sha256"] == args.baseline_sha256 and record["id"] == instance,
                    "explicit recovery did not restore prior executable and database")
            saved = http(f"/channel/conversations/{conversation}?identity={identity}")
            require([m["messageId"] for m in saved["messages"]] == [message]
                    and process.poll() is None and rpc(8, "tools/list") == tools_before,
                    "coordinator recovery changed durable data or the original adapter")
            recovered_status = rpc(9, "tools/call", {"name":"hub_status","arguments":{"identity":identity}})
            require(not recovered_status.get("isError", False), "original stdio did not reach the recovered Hub")
            milestone("owned interrupted coordinator explicitly recovered onto prior digest and database")
    finally:
        milestone("fixture cleanup start")
        def stop_adapter():
            if process is not None:
                process.stdin.close()
                try:
                    rc = process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    stop_owned(process)
                    raise RuntimeError("owned stdio adapter needed forced cleanup")
                require(rc == 0, "owned stdio adapter exited abnormally")

        def stop_hub():
            try:
                health = http("/health")
            except OSError:
                health = None
            if health is not None:
                instance = health.get("managedHub", {}).get("instanceId")
                require(instance in known, "refuse to stop an unknown Hub instance")
                result = cli("down", "--backend-url", base)
                require(result.returncode == 0, "owned managed Hub down failed")
            for _ in range(30):
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
                    probe.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
                    try:
                        probe.bind(("127.0.0.1", 4999))
                        return  # No listen; the probe releases its bind here.
                    except OSError as error:
                        if error.winerror not in (10013, 10048):  # WSAEACCES, WSAEADDRINUSE
                            raise
                time.sleep(.1)
            raise RuntimeError("managed test port is not vacant after cleanup")

        with ExitStack() as cleanup:
            cleanup.callback(stop_hub)
            cleanup.callback(stop_adapter)
        milestone("fixture cleanup verified")


def main():
    if os.name != "nt" or os.environ.get("RUNNER_OS") != "Windows" or os.environ.get("GITHUB_ACTIONS") != "true":
        raise SystemExit("Run only in the isolated Windows GitHub Actions verification job.")
    parser = argparse.ArgumentParser(description=__doc__)
    def owned_path(value):
        return Path(value).resolve(strict=True)
    for name in ("oab", "baseline", "interrupt-candidate", "incompatible-candidate"):
        parser.add_argument("--"+name, type=owned_path, required=True)
    for name in ("baseline", "interrupt", "incompatible"):
        parser.add_argument(f"--{name}-sha256", required=True)
    args = parser.parse_args()
    args.start_race = True
    for path, digest in ((args.baseline, args.baseline_sha256),
                         (args.interrupt_candidate, args.interrupt_sha256),
                         (args.incompatible_candidate, args.incompatible_sha256)):
        require(hashlib.sha256(path.read_bytes()).hexdigest() == digest, "fixture executable digest mismatch")
    require(len({args.baseline_sha256, args.interrupt_sha256, args.incompatible_sha256}) == 3,
            "native baseline and two QA candidates must have distinct exact identities")
    with tempfile.TemporaryDirectory(prefix="oab-independent-ci-") as root:
        smoke(args, root)


if __name__ == "__main__":
    main()
