"""Runs the remote relay while this core session lives, including planned restarts.

Started by Herdr's status bar (colby-side/bridge/relay.js) with --detach.
Owns two children: bridge.py (127.0.0.1:47000) and the `ssh -R` tunnel to the VPS.
Blocks on the serve process and children; only after serve exits does it query for
a replacement for up to 30 seconds, keeping its children alive during handover.
Pushes connecting, connected or down to 127.0.0.1:47001; clients may send "reconnect".

Follows the PID from Windows' connect-only `hc server status --json`. If status is
unavailable, one unambiguous `hc serve` or `herdr-core serve` process is accepted.
Never follows frontend `connect`, `attach` or holder processes.

On startup it checks the configured local Hub once. Only when no listener is
present does it ask the installed CLI to bring the profile up under its switch
lock. The shared Hub is not a relay child to restart, replace or terminate.
"""
import ctypes
import json
import os
import ntpath
import re
import socket
import subprocess
import sys
import threading
import urllib.request
import urllib.error
import time

ROOT = os.path.dirname(os.path.abspath(__file__))
PYW = os.path.join(os.path.dirname(sys.executable), "pythonw.exe")
POWERSHELL = os.path.join(os.environ.get("SystemRoot", r"C:\Windows"),
                          r"System32\WindowsPowerShell\v1.0\powershell.exe")
HC = os.path.join(os.environ.get("LOCALAPPDATA", os.path.expanduser(r"~\AppData\Local")),
                  "Programs", "herdr-core", "hc.exe")
CORE_QUERY_TIMEOUT = 4
CORE_HANDOVER_TIMEOUT = 30
LOG = os.path.join(ROOT, "relay.log")
STATUS_PORT = 47001
BRIDGE_PORT = 47000
NO_WINDOW = 0x08000000
DETACHED = 0x00000008 | 0x00000200  # DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP
# Machine settings live beside this file: relay.json {"vps": "user@host",
# "oab": "<open-agent-bridge>/dist/bin/oab-server.exe", "key": "~/.ssh/<key>" (optional)}.
with open(os.path.join(ROOT, "relay.json"), encoding="utf-8-sig") as _f:
    CONFIG = json.load(_f)
SSH = ["ssh.exe", "-v", "-i", os.path.expanduser(CONFIG.get("key", r"~\.ssh\id_herdr_vps")), "-N",
       "-o", "BatchMode=yes", "-o", "ExitOnForwardFailure=yes", "-o", "ConnectTimeout=10",
       "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3",
       "-R", "127.0.0.1:47000:127.0.0.1:47000", CONFIG["vps"]]

def registry_endpoint(config):
    profile = config.get("profile", "default")
    if not isinstance(profile, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,32}", profile):
        raise ValueError("invalid OAB profile")
    profile = profile.lower()
    if re.fullmatch(r"con|prn|aux|nul|(?:com|lpt)[1-9]", profile):
        raise ValueError("reserved OAB profile")
    if "oabPort" in config and "port" in config and config["oabPort"] != config["port"]:
        raise ValueError("conflicting OAB ports")
    port = config.get("oabPort", config.get("port", 4999 if profile == "default" else None))
    if type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("invalid or missing OAB port")
    return profile, port


class LocalOnly(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


LOCAL_HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}), LocalOnly())
PROFILE, REGISTRY_PORT = registry_endpoint(CONFIG)
OAB = os.path.normpath(CONFIG["oab"])
BACKOFF = [2, 5, 10, 30, 60]
FORWARD_TIMEOUT = 30
STABLE_FORWARD = 60
FORWARD_READY = b"debug1: remote forward success for: listen 127.0.0.1:47000, connect 127.0.0.1:47000"

state = "connecting"
clients = []
lock = threading.Lock()
wake = threading.Event()
stopping = threading.Event()


def log(msg):
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(f"{time.strftime('%Y-%m-%dT%H:%M:%S')} {msg}\n")


def trim_logs(limit=1 << 20, keep=200_000):
    """Logs only grow; at startup cut any over 1 MB down to its last 200 KB."""
    for name in ("relay.log", "ssh.log", "bridge.log", "registry.log"):
        path = os.path.join(ROOT, name)
        try:
            if os.path.getsize(path) <= limit:
                continue
            with open(path, "rb") as f:
                f.seek(-keep, 2)
                tail = f.read().partition(b"\n")[2]
            with open(path, "wb") as f:
                f.write(tail)
        except OSError:
            pass


def powershell(script, timeout=None):
    return subprocess.run([POWERSHELL, "-NoProfile", "-NonInteractive", "-Command", script],
                          capture_output=True, text=True, creationflags=NO_WINDOW, timeout=timeout)


def in_job():
    k32 = ctypes.windll.kernel32
    k32.GetCurrentProcess.restype = ctypes.c_void_p
    result = ctypes.c_int(0)
    if not k32.IsProcessInJob(ctypes.c_void_p(k32.GetCurrentProcess()), None, ctypes.byref(result)):
        return True  # no proof a shared Hub would outlive the window
    return bool(result.value)


def spawn_outside():
    """Start the relay through WMI, whose children belong to no job and to no
    frontend process tree. Herdr's window keeps what it starts in a job object and
    Windows ends the whole job when the window closes, while herdr-core lives on.
    Being a WMI child also survives a frontend that ends its children by tree
    instead of by job. Returns True if a copy was started."""
    line = f'"{PYW}" "{os.path.abspath(__file__)}" --escaped'
    ps = f"(Invoke-CimMethod -ClassName Win32_Process -MethodName Create -Arguments @{{CommandLine='{line}'}}).ReturnValue"
    out = powershell(ps).stdout.strip()
    log(f"started relay outside Herdr's job, result={out}")
    return out == "0"


def set_state(s):
    global state
    with lock:
        if s == state:
            return
        state = s
        for c in clients[:]:
            try:
                c.sendall(f"{s}\n".encode())
            except OSError:
                clients.remove(c)
    log(f"relay {s}")


def serve(server):
    def talk(c):
        with lock:
            clients.append(c)
            c.sendall(f"{state}\n".encode())
        try:
            while True:
                data = c.recv(256)
                if not data:
                    break
                if b"reconnect" in data:
                    wake.set()
        except OSError:
            pass
        with lock:
            if c in clients:
                clients.remove(c)
    while not stopping.is_set():
        try:
            c, _ = server.accept()
        except OSError:
            return
        threading.Thread(target=talk, args=(c,), daemon=True).start()


SERVE = re.compile(r'^\s*(?:"(?P<quoted>[^"\r\n]+)"|(?P<bare>[^\s"]+))\s+serve(?:\s|$)', re.I)


def parse_rows(text):
    """CIM rows -> [(pid, command line)]. One row serializes as an object, not an
    array, which a machine running only `herdr-core serve` does produce."""
    if not text.strip():
        return []
    data = json.loads(text)
    if isinstance(data, dict):
        data = [data]
    return [(int(row["ProcessId"]), row.get("CommandLine") or "") for row in data]


def process_rows(timeout=CORE_QUERY_TIMEOUT):
    """[(pid, command line)] for both possible core executable names."""
    result = powershell(
        "Get-CimInstance Win32_Process -Filter \"Name='herdr-core.exe' or Name='hc.exe'\" | "
        "Select-Object ProcessId,CommandLine | ConvertTo-Json -Compress", timeout=timeout)
    return parse_rows(result.stdout) if result.returncode == 0 else []


def choose_core(rows):
    """Fallback only: accept exactly one serve; multiple sessions are ambiguous."""
    candidates = set()
    for pid, command in rows:
        match = SERVE.match(command)
        if match and ntpath.basename(match.group("quoted") or match.group("bare")).lower() in (
                "hc", "hc.exe", "herdr-core", "herdr-core.exe"):
            candidates.add(pid)
    return candidates.pop() if len(candidates) == 1 else None


def core_pid(timeout=CORE_QUERY_TIMEOUT):
    """Status chooses this session; fallback never guesses between multiple cores.

    On Windows `server status` uses require_existing, so this cannot resurrect a
    stopped core. Reserve half the deadline for a process-table fallback.
    """
    deadline = time.monotonic() + timeout
    try:
        result = subprocess.run([HC, "server", "status", "--json"], stdin=subprocess.DEVNULL,
                                capture_output=True, text=True, creationflags=NO_WINDOW, timeout=timeout / 2)
        if result.returncode == 0:
            status = json.loads(result.stdout)
            pid = status.get("pid") if isinstance(status, dict) else None
            if type(pid) is int and pid > 0:
                return pid
    except (OSError, ValueError, subprocess.SubprocessError):
        pass
    remaining = deadline - time.monotonic()
    if remaining > 0:
        try:
            return choose_core(process_rows(timeout=remaining))
        except (OSError, ValueError, subprocess.SubprocessError):
            pass
    return None


def bridge_port_free():
    """An occupied transport port is never permission to kill its owner."""
    try:
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", BRIDGE_PORT))
        return True
    except OSError:
        return False


def stale_forward():
    """Reclaim a failed forward only after the remote guard proves sshd ancestry."""
    try:
        with open(os.path.join(ROOT, "ssh.log"), "rb") as f:
            f.seek(0, 2)
            f.seek(max(0, f.tell() - 2000))
            # Only what the attempt that just ended wrote: an older failure must not count.
            if b"remote port forwarding failed" not in f.read().rpartition(b"--- ")[2]:
                return False
    except OSError:
        return False
    cmd = [a for a in SSH if a not in ("-N", "-R", "127.0.0.1:47000:127.0.0.1:47000", SSH[-1])] + [SSH[-1], "python3 -"]
    try:
        with open(os.path.join(os.path.dirname(__file__), "forward_guard.py"), "rb") as script:
            result = subprocess.run(cmd, creationflags=NO_WINDOW, input=script.read(),
                                    capture_output=True, timeout=30)
        code = result.returncode
        detail = result.stdout.decode("utf-8", errors="replace").strip()
    except (OSError, subprocess.TimeoutExpired) as error:
        code, detail = -1, str(error)
    log(f"forward reclaim code={code}: {detail}")
    return code == 0


def tunnel_loop():
    attempt = 0
    while not stopping.is_set():
        wake.clear()
        set_state("connecting")
        ready = [None]
        ssh = None
        reader = None
        code = -1
        with open(os.path.join(ROOT, "ssh.log"), "ab") as err:
            err.write(f"--- {time.strftime('%Y-%m-%dT%H:%M:%S')}\n".encode())
            err.flush()
            try:
                ssh = subprocess.Popen(SSH, creationflags=NO_WINDOW, stdin=subprocess.DEVNULL,
                                       stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                tunnel[0] = ssh
                deadline = time.monotonic() + FORWARD_TIMEOUT

                def drain():
                    try:
                        for line in ssh.stderr:
                            err.write(line)
                            err.flush()
                            if line.strip() == FORWARD_READY and ready[0] is None and time.monotonic() <= deadline:
                                ready[0] = time.monotonic()
                    finally:
                        ssh.stderr.close()

                reader = threading.Thread(target=drain, name="relay-ssh-stderr")
                reader.start()
                connected = False
                while ssh.poll() is None and not stopping.is_set():
                    if ready[0] is not None:
                        if not connected:
                            set_state("connected")
                            connected = True
                    elif time.monotonic() >= deadline:
                        log("tunnel forward confirmation timeout")
                        break
                    stopping.wait(0.1)
            except OSError as error:
                log(f"tunnel start failed: {error}")
            finally:
                if ssh is not None:
                    if ssh.poll() is None:
                        ssh.kill()
                    code = ssh.wait()
                if reader is not None:
                    reader.join()
                tunnel[0] = None
        if stopping.is_set():
            return
        if ready[0] is not None and time.monotonic() - ready[0] >= STABLE_FORWARD:
            attempt = 0
        set_state("down")
        stale_forward()
        delay = BACKOFF[min(attempt, len(BACKOFF) - 1)]
        attempt += 1
        log(f"tunnel exited code={code}, retry in {delay}s")
        wake.wait(delay)  # reconnect shortens the wait, never resets the failure count


tunnel = [None]


def wait_pid(pid):
    k32 = ctypes.windll.kernel32
    handle = k32.OpenProcess(0x00100000, False, pid)  # SYNCHRONIZE
    if not handle:
        return
    k32.WaitForSingleObject(handle, 0xFFFFFFFF)
    k32.CloseHandle(handle)


def follow_core(pid):
    """Keep children across replacement; a real stop ends relay after the grace."""
    while not stopping.is_set():
        wait_pid(pid)
        if stopping.is_set():
            return
        log(f"core pid={pid} exited; waiting up to {CORE_HANDOVER_TIMEOUT}s for replacement")
        deadline = time.monotonic() + CORE_HANDOVER_TIMEOUT
        while not stopping.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                log(f"core replacement timeout after {CORE_HANDOVER_TIMEOUT}s; relay stopping")
                return
            replacement = core_pid(timeout=min(CORE_QUERY_TIMEOUT, remaining))
            if replacement and replacement != pid:
                log(f"core handover pid={pid} -> pid={replacement}; relay children retained")
                pid = replacement
                break
            stopping.wait(min(0.5, max(0, deadline - time.monotonic())))


def registry_health():
    request = urllib.request.Request(f"http://127.0.0.1:{REGISTRY_PORT}/health",
                                     headers={"X-OAB-Profile": PROFILE})
    with LOCAL_HTTP.open(request, timeout=2) as response:
        health = json.load(response)
    if (not isinstance(health, dict) or health.get("product") != "open-agent-bridge"
            or health.get("protocolMajor") != 2 or health.get("status") != "ok"):
        raise ValueError("different backend or Hub not ready")
    hub = health.get("hub")
    if hub is None and PROFILE == "default":
        return  # Legacy default backend: observe only; never attempt hot enrollment.
    if (not isinstance(hub, dict) or hub.get("protocol") != 4 or hub.get("profile") != PROFILE
            or hub.get("port") != REGISTRY_PORT):
        raise ValueError("different OAB profile, protocol or port")


def ensure_registry():
    """Read-only check first. Busy/maintenance, bad replies and timeouts do
    not mean 'vacant'. Only an explicit connection refusal permits oab up."""
    try:
        try:
            registry_health()
            return
        except urllib.error.URLError as error:
            if not isinstance(error.reason, ConnectionRefusedError):
                raise
        if in_job():
            raise ValueError("start the Hub with oab up outside Herdr's window job")
        cli = os.path.join(os.path.dirname(OAB), "oab.exe")
        if (os.path.basename(OAB).lower() != "oab-server.exe"
                or not os.path.isfile(OAB) or not os.path.isfile(cli)):
            raise ValueError("install matching oab.exe and oab-server.exe")
        env = {k: v for k, v in os.environ.items() if k.upper() not in
               {"OAB_BACKEND_URL", "AGENT_BRIDGE_REGISTRY_URL", "OAB_PORT", "OAB_DB"}}
        with open(os.path.join(ROOT, "registry.log"), "ab") as out:
            profile_args = [f"--profile={PROFILE}"] if PROFILE.startswith("-") else ["--profile", PROFILE]
            result = subprocess.run([cli, "up", *profile_args, "--port", str(REGISTRY_PORT), "--no-migrate"],
                                    creationflags=NO_WINDOW, stdin=subprocess.DEVNULL, env=env,
                                    stdout=out, stderr=out, timeout=45)
        if result.returncode:
            raise ValueError(f"oab up exited {result.returncode}; check registry.log and profile logs")
        registry_health()
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        log(f"OAB {PROFILE} at {REGISTRY_PORT} not ready: {error}; check relay.json and oab status")


def main():
    if "--detach" in sys.argv:
        try:
            socket.create_connection(("127.0.0.1", STATUS_PORT), 0.2).close()
            return  # already running
        except OSError:
            pass
        if not core_pid():
            log("herdr-core serve not running, relay not started")
            return
        # A WMI child belongs to no job and to no frontend process tree, so closing
        # Herdr's window cannot take the relay with it.
        child = None if spawn_outside() else subprocess.Popen(
            [PYW, os.path.abspath(__file__)], creationflags=DETACHED | NO_WINDOW, close_fds=True)
        for _ in range(50):  # return once it answers, so the caller can connect straight away
            try:
                socket.create_connection(("127.0.0.1", STATUS_PORT), 0.2).close()
                return
            except OSError:
                # If the fallback child exited it found another relay (still starting,
                # so keep waiting for it to answer) or no serve core (nothing will answer).
                if child is not None and child.poll() is not None and not core_pid():
                    return
                time.sleep(0.1)
        return
    try:
        socket.create_connection(("127.0.0.1", STATUS_PORT), 0.2).close()
        return  # already running
    except OSError:
        pass
    pid = core_pid()
    if not pid:
        log("herdr-core serve not running, relay not started")
        return
    if "--escaped" not in sys.argv and in_job() and spawn_outside():
        return
    server = socket.socket()
    try:
        server.bind(("127.0.0.1", STATUS_PORT))
    except OSError:
        return  # already running
    server.listen()
    trim_logs()
    log(f"relay starting, following herdr-core pid={pid}")
    if not bridge_port_free():
        log(f"bridge port {BRIDGE_PORT} is busy; check the existing transport before restarting")
        server.close()
        return
    bridge = [None]

    def bridge_loop():  # restarts bridge.py when it exits
        while not stopping.is_set():
            bridge[0] = subprocess.Popen([PYW, os.path.join(ROOT, "bridge.py")], creationflags=NO_WINDOW,
                                         env={**os.environ, "HERDR_BRIDGE_PORT": str(BRIDGE_PORT)})
            code = bridge[0].wait()
            if not stopping.is_set():
                log(f"bridge exited code={code}, restarting")
                time.sleep(2)

    threading.Thread(target=bridge_loop, daemon=True).start()
    threading.Thread(target=serve, args=(server,), daemon=True).start()
    tunnel_thread = threading.Thread(target=tunnel_loop)
    tunnel_thread.start()
    threading.Thread(target=ensure_registry, daemon=True).start()

    def keepalive():  # repeats the state so an idle reader in Herdr never sits silent
        while not stopping.wait(10):
            with lock:
                for c in clients[:]:
                    try:
                        c.sendall(f"{state}\n".encode())
                    except OSError:
                        clients.remove(c)

    threading.Thread(target=keepalive, daemon=True).start()

    follow_core(pid)

    stopping.set()
    wake.set()
    for p in (tunnel[0], bridge[0]):
        if p and p.poll() is None:
            p.kill()
    tunnel_thread.join()
    log("core replacement unavailable, relay stopped")
    server.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        log(f"relay crashed: {e!r}")
        raise
