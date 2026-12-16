"""Hosted genuine OMP boundary; only its local model provider is synthetic."""
import ctypes as c
from ctypes import wintypes as w
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
import json
import os
from pathlib import Path
import queue
import shutil
import subprocess
import sys
import threading
import time
import uuid

SHA256 = "691bdc9e554988fdaa74b6337c2f3d7873742452505c7c18a799e71667b3f4a3"
MODEL = "fixture-model"


# Same Windows known folder, flags and current-user token as dirs-sys.
# The result is consumed through a private pipe, never emitted to CI.
_LOCAL_APPDATA_PROBE = """
import ctypes as c, sys, uuid
folder = (c.c_ubyte * 16).from_buffer_copy(
    uuid.UUID("F1B32785-6FBA-4FCF-9D55-7B8E7F157091").bytes_le)
path = c.c_void_p()
lookup = c.windll.shell32.SHGetKnownFolderPath
lookup.argtypes = (c.c_void_p, c.c_uint32, c.c_void_p, c.POINTER(c.c_void_p))
lookup.restype = c.c_long
free = c.windll.ole32.CoTaskMemFree
free.argtypes = (c.c_void_p,)
free.restype = None
try:
    if lookup(c.byref(folder), 0, None, c.byref(path)) != 0 or not path.value:
        sys.exit(3)
    sys.stdout.buffer.write(c.wstring_at(path).encode("utf-8"))
finally:
    free(path)
"""


def local_appdata_probe(env, cwd):
    try:
        result = subprocess.run([sys.executable, "-I", "-c", _LOCAL_APPDATA_PROBE],
            env=env, cwd=cwd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, timeout=5)
        if result.returncode == 3:
            return "unavailable", None
        if result.returncode == 0 and 0 < len(result.stdout) < 32768:
            path = Path(result.stdout.decode("utf-8"))
            if path.is_absolute() and path.is_dir():
                return "ok", os.path.normcase(str(path.resolve(strict=True)))
    except (OSError, subprocess.TimeoutExpired, UnicodeError):
        pass
    return "probe-error", None


# Wait before creating any descendant; the parent releases this barrier only
# after it has verified the job and assigned the exact launcher process handle.
_OMP_LAUNCHER = """
import os, pathlib, subprocess, sys
if os.read(0, 1) != b"1":
    sys.exit(2)
child = subprocess.Popen(sys.argv[2:], stdin=sys.stdin.buffer,
                         stdout=sys.stdout.buffer, stderr=sys.stderr.buffer)
path = pathlib.Path(sys.argv[1])
temp = path.with_suffix(".tmp")
with temp.open("x", encoding="ascii") as out:
    out.write(str(child.pid) + chr(10))
os.replace(temp, path)
sys.exit(child.wait())
"""


class BasicJobLimits(c.Structure):
    _fields_ = [(name, c.c_longlong) for name in ("process_time", "job_time")] + [
        ("flags", w.DWORD), ("minimum_working_set", c.c_size_t), ("maximum_working_set", c.c_size_t),
        ("active_process_limit", w.DWORD), ("affinity", c.c_size_t),
        ("priority", w.DWORD), ("scheduling", w.DWORD)]


class ExtendedJobLimits(c.Structure):
    _fields_ = [("basic", BasicJobLimits), ("io", c.c_ulonglong * 6)] + [
        (name, c.c_size_t) for name in ("process_memory", "job_memory", "process_peak", "job_peak")]


class OwnedOmpJob:
    """Unnamed job used only by the isolated hosted OMP fixture."""
    class Accounting(c.Structure):
        _fields_ = [(name, c.c_longlong) for name in ("user", "kernel", "period_user", "period_kernel")] + [
            (name, w.DWORD) for name in ("faults", "total", "active", "terminated")]

    class MemberList(c.Structure):
        _fields_ = [("assigned", w.DWORD), ("listed", w.DWORD), ("pids", c.c_size_t * 32)]

    def __init__(self):
        self.kernel = c.WinDLL("kernel32", use_last_error=True)
        signatures = {
            "CreateJobObjectW": (w.HANDLE, (c.c_void_p, w.LPCWSTR)),
            "SetInformationJobObject": (w.BOOL, (w.HANDLE, c.c_int, c.c_void_p, w.DWORD)),
            "AssignProcessToJobObject": (w.BOOL, (w.HANDLE, w.HANDLE)),
            "QueryInformationJobObject": (w.BOOL, (w.HANDLE, c.c_int, c.c_void_p, w.DWORD, c.c_void_p)),
            "TerminateProcess": (w.BOOL, (w.HANDLE, w.UINT)),
            "CloseHandle": (w.BOOL, (w.HANDLE,)),
            "OpenProcess": (w.HANDLE, (w.DWORD, w.BOOL, w.DWORD)),
            "IsProcessInJob": (w.BOOL, (w.HANDLE, w.HANDLE, c.POINTER(w.BOOL))),
            "WaitForSingleObject": (w.DWORD, (w.HANDLE, w.DWORD)),
            "GetExitCodeProcess": (w.BOOL, (w.HANDLE, c.POINTER(w.DWORD))),
            "GetProcessId": (w.DWORD, (w.HANDLE,)),
            "QueryFullProcessImageNameW": (w.BOOL, (w.HANDLE, w.DWORD, w.LPWSTR, c.POINTER(w.DWORD))),
        }
        for name, (restype, args) in signatures.items():
            fn = getattr(self.kernel, name)
            fn.restype, fn.argtypes = restype, args
        # Win32 documents this symbol in Kernelbase.dll, not Kernel32.dll.
        self.compare_objects = c.WinDLL("kernelbase", use_last_error=True).CompareObjectHandles
        self.compare_objects.restype = w.BOOL
        self.compare_objects.argtypes = (w.HANDLE, w.HANDLE)
        self.handle = self.kernel.CreateJobObjectW(None, None)
        if not self.handle:
            raise c.WinError(c.get_last_error())
        try:
            extended_limit_info, kill_on_job_close = 9, 0x2000
            limits = ExtendedJobLimits()
            limits.basic.flags = kill_on_job_close
            if not self.kernel.SetInformationJobObject(self.handle, extended_limit_info, c.byref(limits), c.sizeof(limits)):
                raise c.WinError(c.get_last_error())
            verified = ExtendedJobLimits()
            if not self.kernel.QueryInformationJobObject(
                    self.handle, extended_limit_info, c.byref(verified), c.sizeof(verified), None):
                raise c.WinError(c.get_last_error())
            if verified.basic.flags != kill_on_job_close:
                raise AssertionError("OMP job flags differ from kill-on-close without breakaway")
        except BaseException:
            self.close()
            raise


    def assign(self, child):
        # Popen's retained handle is for this exact child, never a recycled PID.
        if not self.kernel.AssignProcessToJobObject(self.handle, int(child._handle)):
            raise c.WinError(c.get_last_error())

    def active(self):
        data = self.Accounting()
        if not self.kernel.QueryInformationJobObject(self.handle, 1, c.byref(data), c.sizeof(data), None):
            raise c.WinError(c.get_last_error())
        return data.active

    def observe(self, pid):
        if pid is None or not 0 < pid < 2**32:
            return None
        handle = self.kernel.OpenProcess(0x100000 | 0x1000, False, pid)
        if not handle:
            return None
        member = w.BOOL()
        if not self.kernel.IsProcessInJob(handle, self.handle, c.byref(member)) or not member.value:
            self.kernel.CloseHandle(handle)
            return None
        return handle

    def state(self, handle):
        if handle is None:
            return "unobserved"
        waited = self.kernel.WaitForSingleObject(handle, 0)
        if waited == 258:
            return "alive"
        if waited != 0:
            return "query-failed"
        code = w.DWORD()
        if not self.kernel.GetExitCodeProcess(handle, c.byref(code)):
            return "query-failed"
        return "exit-ok" if code.value == 0 else "exit-nonzero"

    def wait(self, seconds):
        deadline = time.monotonic() + seconds
        while self.active():
            if time.monotonic() >= deadline:
                return False
            time.sleep(.05)
        return True

    def same_image_role(self, handle, pid, host_pid, launcher_pid, timeout):
        # The retained handle came from an exact same-image member of our job.
        # Never pass the raw command to Python or print fields from CIM.
        def still_ours():
            member = w.BOOL()
            return (self.kernel.GetProcessId(handle) == pid and self.state(handle) == "alive"
                    and self.kernel.IsProcessInJob(handle, self.handle, c.byref(member)) and member.value)
        if timeout <= 0 or not still_ours():
            return "role-unknown/parent-unknown"
        powershell = (Path(os.environ["SystemRoot"]) / "System32" /
                      "WindowsPowerShell" / "v1.0" / "powershell.exe")
        script = r"""
$ErrorActionPreference='Stop'
$p = Get-CimInstance Win32_Process -Filter 'ProcessId=__PID__'
if ($null -eq $p -or $p.ProcessId -ne __PID__) { exit 3 }
$role = 'unknown'
$cmd = $p.CommandLine
# Verified allowlist: OMP v19.6.0 cli/worker-selectors.ts + daemon/protocol.ts.
if ($cmd -is [string] -and $cmd.Length -le 8192 -and
    $cmd -cmatch '^\s*(?:"[^"]+"|[^\s"]+)\s+(?:"(__omp_worker_[a-z_]+)"|(__omp_worker_[a-z_]+))(?=\s|$)') {
    $selector = if ($matches[1]) { $matches[1] } else { $matches[2] }
    $role = switch -CaseSensitive ($selector) {
       '__omp_worker_daemon' { 'daemon' }
       '__omp_worker_session_lease' { 'session-lease' }
       '__omp_worker_transcript_index' { 'transcript-index' }
       '__omp_worker_parent_watchdog' { 'parent-watchdog' }
       '__omp_worker_auto_update' { 'auto-update' }
       '__omp_worker_stats_activity' { 'stats-activity' }
       '__omp_worker_judgment_cache' { 'judgment-cache' }
       '__omp_worker_mnemopi_store' { 'mnemopi-store' }
       '__omp_worker_computer' { 'computer' }
       '__omp_worker_subagent' { 'subagent' }
       default { 'unknown' }
    }
}
$parent = if ($p.ParentProcessId -eq __HOST__) { 'host' }
          elseif ($p.ParentProcessId -eq __LAUNCHER__) { 'launcher' }
          else { 'other' }
[Console]::Write("role-$role/parent-$parent")
"""
        script = script.replace("__PID__", str(pid)).replace("__HOST__", str(host_pid or 0)).replace(
            "__LAUNCHER__", str(launcher_pid))
        try:
            observed = subprocess.run([str(powershell), "-NoProfile", "-NonInteractive", "-Command", script],
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=timeout)
        except (OSError, subprocess.TimeoutExpired):
            return "role-unknown/parent-unknown"
        roles = ("daemon", "session-lease", "transcript-index", "parent-watchdog", "auto-update",
                 "stats-activity", "judgment-cache", "mnemopi-store", "computer", "subagent", "unknown")
        allowed = {f"role-{role}/parent-{parent}".encode("ascii")
                   for role in roles for parent in ("host", "launcher", "other")}
        if observed.returncode == 0 and observed.stdout in allowed and still_ours():
            return observed.stdout.decode("ascii")
        return "role-unknown/parent-unknown"

    def singleton_pid(self):
        members = self.MemberList()
        if not self.kernel.QueryInformationJobObject(self.handle, 3, c.byref(members), c.sizeof(members), None):
            return None
        return members.pids[0] if members.assigned == members.listed == 1 else None

    def stop_attested_daemon(self, launcher_pid, omp_pid, companion_pid, executable):
        daemon = self.singleton_pid()
        if daemon is None or daemon in (launcher_pid, omp_pid, companion_pid):
            raise RuntimeError("unexpected owned OMP membership at cleanup")
        observed = self.observe(daemon)  # Query and synchronize only.
        if observed is None:
            raise RuntimeError("could not retain exact owned OMP daemon")
        stop_handle = None
        try:
            image = c.create_unicode_buffer(32768)
            size = w.DWORD(len(image))
            if (not self.kernel.QueryFullProcessImageNameW(observed, 0, image, c.byref(size))
                    or os.path.normcase(os.path.abspath(image.value)) !=
                       os.path.normcase(os.path.abspath(executable))
                    or self.same_image_role(observed, daemon, omp_pid, launcher_pid, 3)
                       != "role-daemon/parent-host"):
                raise RuntimeError("remaining owned member not confirmed as direct upstream daemon")
            # The query handle keeps the original Windows object alive. Acquire
            # terminate rights only after classifying this exact private member.
            # CompareObjectHandles also excludes recycled numeric PIDs.
            stop_handle = self.kernel.OpenProcess(0x0001, False, daemon)
            member = w.BOOL()
            if (not stop_handle or not self.compare_objects(observed, stop_handle)
                    or self.singleton_pid() != daemon or self.state(observed) != "alive"
                    or not self.kernel.IsProcessInJob(observed, self.handle, c.byref(member))
                    or not member.value):
                raise RuntimeError("owned OMP daemon changed before fixture cleanup")
            if not self.kernel.TerminateProcess(stop_handle, 1):
                raise RuntimeError("owned OMP daemon termination failed")
            if self.kernel.WaitForSingleObject(observed, 5000) != 0 or not self.wait(1):
                raise RuntimeError("exact owned daemon or its Job did not reach empty")
        finally:
            if stop_handle:
                self.kernel.CloseHandle(stop_handle)
            self.kernel.CloseHandle(observed)

    def close(self):
        if not self.kernel.CloseHandle(self.handle):
            raise c.WinError(c.get_last_error())


def verify_owned_job_abi():
    """Compile-free hosted preflight; opens only this Python process and own empty Job."""
    job = OwnedOmpJob()
    handles = []
    try:
        for _ in range(2):
            handle = job.kernel.OpenProcess(0x1000, False, os.getpid())  # query only
            if not handle:
                raise RuntimeError("same-process ABI fixture could not open its own handle")
            handles.append(handle)
        if handles[0] == handles[1] or not job.compare_objects(*handles):
            raise RuntimeError("owned ABI fixture rejected two handles to the same object")
        if job.compare_objects(handles[0], job.handle) or job.active() != 0:
            raise RuntimeError("owned ABI fixture did not distinguish the empty Job object")
    finally:
        for handle in handles:
            job.kernel.CloseHandle(handle)
        job.close()
    print("owned Win32 Job ABI verified: same process and distinct empty Job", flush=True)


def remove_owned_native_module(home):
    # Delete only the known native addon in this fixture's private OMP HOME.
    # Successful deletion, not a process count or a sleep, is the unlock gate.
    candidates = list((home / ".omp" / "natives" / "19.6.0").glob("embedded-*/pi_natives.win32-x64.node"))
    if not candidates:
        raise AssertionError("expected fixture native addon to prove unlock")
    for module in candidates:
        if not module.resolve().is_relative_to(home.resolve()):
            raise AssertionError("refuse native addon outside fixture HOME")
    deadline = time.monotonic() + 5
    for module in candidates:
        while True:
            try:
                module.unlink(missing_ok=True)
                break
            except PermissionError as error:
                if time.monotonic() >= deadline:
                    raise RuntimeError("OMP fixture native addon remained locked after shutdown") from error
                time.sleep(.1)
    print(f"genuine-omp fixture native-addon-cleaned={len(candidates)}", flush=True)


class Model(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        size = int(self.headers.get("Content-Length", "0"))
        if self.path != "/v1/chat/completions" or not 0 < size <= 524288:
            return self.send_error(400)
        request = json.loads(self.rfile.read(size))
        if request.get("model") != MODEL or request.get("stream") is not True:
            return self.send_error(400)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        for delta, why in (({"role":"assistant","content":"fixture reply"},None), ({}, "stop")):
            frame = {"id":"chatcmpl-fixture","object":"chat.completion.chunk","created":1,"model":MODEL,
                     "choices":[{"index":0,"delta":delta,"finish_reason":why}]}
            self.wfile.write(("data: "+json.dumps(frame)+"\n\n").encode())
        self.wfile.write(b"data: [DONE]\n\n")


class Omp:
    def __init__(self, stack, root, executable, oab, env, identity, base, stop_owned):
        assert hashlib.sha256(executable.read_bytes()).hexdigest() == SHA256, "wrong native OMP digest"
        profile, project, home = (root / name for name in ("omp-profile", "omp-project", "omp-home"))
        project.mkdir()
        home.mkdir()
        extension = profile / "extensions" / "open-agent-bridge.ts"
        extension.parent.mkdir(parents=True)
        if oab is not None:
            shutil.copy2(Path(__file__).resolve().parents[2] / "connectors/omp/agent-bridge.ts", extension)
        provider = ThreadingHTTPServer(("127.0.0.1", 0), Model)
        threading.Thread(target=provider.serve_forever, daemon=True).start()
        stack.callback(provider.server_close)
        stack.callback(provider.shutdown)
        port = provider.server_address[1]
        (profile / "models.yml").write_text(
            f"providers:\n  fixture:\n    baseUrl: http://127.0.0.1:{port}/v1\n"
            f"    auth: none\n    api: openai-completions\n    models:\n      - id: {MODEL}\n"
            "        name: Fixture\n        contextWindow: 32768\n        maxTokens: 4096\n", encoding="utf-8")
        self.companion_log = home / ".omp" / "agent" / "logs" / "open-agent-bridge.log"
        self.config = profile / "mcp.json"
        self.oab = oab
        self.project = project
        self.base = base
        allow = {"systemroot","windir","comspec","pathext","path","temp","tmp","localappdata",
                 "computername","hostname",
                 "xdg_runtime_dir","agent_bridge_state_dir","oab_db","oab_no_tailscale","omp_daemon_dir"}
        child_env = {k:v for k,v in env.items() if k.lower() in allow}
        child_env.update(HOME=str(home),USERPROFILE=str(home),APPDATA=str(home),
                         PI_CODING_AGENT_DIR=str(profile),PI_NO_TITLE="1")
        # The native owner check uses the same local PID domain in all processes.
        # Keep host identity in the subprocess environment, never in the logs.
        hub_env = {key.upper(): value for key, value in env.items()}
        self.pid_domain = "win32:" + hub_env.get("COMPUTERNAME", hub_env.get("HOSTNAME", "localhost")).lower()
        self.runtime = Path(hub_env["XDG_RUNTIME_DIR"])
        if oab is not None:
            runner_profile = hub_env.get("USERPROFILE", "")
            assert runner_profile and Path(runner_profile).is_absolute(), "runner profile not available"
            # Change only the OAB companion's USERPROFILE. The genuine OMP
            # process, its logs, and explicit OAB state/DB roots stay isolated.
            reference_status, reference = local_appdata_probe(env, project)
            companion_status, resolved = local_appdata_probe({**child_env, "USERPROFILE": runner_profile}, project)
            same = reference is not None and resolved == reference
            print(f"genuine-omp profile-match reference={reference_status} companion={companion_status} "
                  f"matches-reference={same}", flush=True)
            assert reference_status == "ok" and companion_status == "ok" and same, (
                "synthetic companion must resolve the same LocalAppData as the managed enrollment"
            )
            self.companion_env = {"OAB_OMP_PARENT_OWNER":str(oab), "USERPROFILE":runner_profile}
            self.config.write_text(json.dumps({"mcpServers":{"open-agent-bridge":{
                "command":str(oab),"cwd":str(project),"enabled":False,"disabled":True,
                "args":["mcp","start","--identity",identity,"--project",str(project),"--backend-url",base,"--no-auto-start"],
                "env":self.companion_env}}}),encoding="utf-8")
        self.stderr_path = root / "omp.stderr"
        stderr = stack.enter_context(self.stderr_path.open("wb"))
        self.notice_count = 0
        self.ready = threading.Event()
        # OMP v19.6.0 rejects --no-tools together with --trusted-extension.
        # Permit only the read builtin, with an empty fixture workspace and
        # a local model that never requests tools.
        job = OwnedOmpJob()
        stack.callback(job.close)
        pid_path = root / "omp-fixture.pid"
        self.child = subprocess.Popen([sys.executable, "-I", "-S", "-u", "-c", _OMP_LAUNCHER, str(pid_path),
            str(executable),"--mode","rpc","--no-ui","--tools","read","--no-extensions",
            *(["--trusted-extension", str(extension)] if oab is not None else []),
            "--model",f"fixture/{MODEL}"],cwd=project,env=child_env,
            encoding="utf-8",stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=stderr)
        child = self.child
        discard = threading.Event()
        eof = threading.Event()
        reader = None
        self.host_pid = None

        def finish():
            # Read stdout until EOF even when no further RPC messages are needed.
            discard.set()
            host = job.observe(self.host_pid)
            companion_pid = self.companion_pid() if host is not None and oab is not None else None
            companion = job.observe(companion_pid)
            sidecar = self.runtime / "open-agent-bridge" / f"omp-session-{self.host_pid}.json"
            try:
                child.stdin.close()
                if not job.wait(5):
                    print(f"genuine-omp cleanup launcher-alive={child.poll() is None} "
                          f"host={job.state(host)} companion={job.state(companion)} job-active={job.active()} "
                          f"stdout-eof={eof.is_set()} sidecar-present={sidecar.is_file()}", flush=True)
                    if (child.poll() != 0 or job.state(host) != "exit-ok"
                            or job.state(companion) not in ("exit-ok", "exit-nonzero")
                            or not eof.is_set() or sidecar.is_file()):
                        raise RuntimeError("unexpected owned OMP host or companion lifecycle")
                    # The cleanup exception applies only to this retained,
                    # attested upstream daemon object, not to the Job as a whole.
                    job.stop_attested_daemon(child.pid, self.host_pid, companion_pid, executable)
                    print("genuine-omp cleanup attested fixture-owned upstream daemon stopped; not graceful",
                          flush=True)
                rc = child.wait(timeout=5)
                if reader is not None:
                    reader.join(timeout=2)
                if rc != 0 or job.state(host) != "exit-ok" or not eof.is_set() or sidecar.is_file():
                    raise RuntimeError("genuine OMP did not prove zero exit, drained EOF and sidecar removal")
                if oab is not None and job.state(companion) not in ("exit-ok", "exit-nonzero"):
                    raise RuntimeError("genuine OAB companion exit was not observed")
                remove_owned_native_module(home)
                print("genuine-omp cleanup verified real-child-exit-ok stdout-eof sidecar-absent job-empty", flush=True)
            finally:
                for handle in (host, companion):
                    if handle is not None:
                        job.kernel.CloseHandle(handle)

        try:
            job.assign(child)
        except OSError:
            stop_owned(child)
            raise
        stack.callback(finish)
        child.stdin.write("1")
        child.stdin.flush()
        self.frames = queue.Queue(maxsize=1024)
        self.identity = identity
        self.sid = self.aid = None
        def post(frame):
            while not discard.is_set():
                try:
                    self.frames.put(frame,timeout=.1)
                    return
                except queue.Full:
                    pass

        def drain():
            try:
                for line in child.stdout:
                    if discard.is_set():
                        continue
                    try:
                        frame = json.loads(line)
                    except ValueError:
                        if not self.ready.is_set() and self.notice_count < 8 and len(line) <= 2048:
                            self.notice_count += 1
                            continue
                        # Expose the malformed stream to assertions but keep draining.
                        post(None)
                        discard.set()
                        continue
                    if isinstance(frame,dict) and frame.get("type")=="ready":
                        self.ready.set()
                    post(frame)
                eof.set()
            except (ValueError, OSError):
                pass
            post(None)

        reader = threading.Thread(target=drain,daemon=True)
        reader.start()
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and child.poll() is None:
            try:
                with pid_path.open("r", encoding="ascii") as source:
                    value = source.read(21)
                if value.endswith(chr(10)) and value[:-1].isdigit() and 0 < int(value) < 2**32 and int(value) != child.pid:
                    self.host_pid = int(value)
                    break
            except FileNotFoundError:
                pass
            time.sleep(.05)
        else:
            raise AssertionError("owned launcher did not publish genuine OMP PID")


    def diagnostics(self, stage):
        # Whitelist failure categories rather than copy arbitrary stderr,
        # environment, auth stores, model prompts, or external text to logs.
        with self.stderr_path.open("rb") as log:
            log.seek(0,2)
            size = log.tell()
            log.seek(max(0,size-4096))
            tail = log.read(4096).decode(errors="replace").lower()
        patterns = {
            "extension-argument-conflict":"--no-tools cannot be combined",
            "unknown-option":"unknown option",
            "unresolved-model":"model not found",
            "no-model":"no model",
            "extension-load":"failed to load extension",
            "extension-discovery":"trusted extension",
            "local-endpoint-connect":"econnrefused",
            "profile-parse":"models.yml",
            "access-denied":"access is denied",
        }
        matched = [code for code, snippet in patterns.items() if snippet in tail]
        print(f"genuine-omp diagnostic stage={stage} child_rc={self.child.poll()} "
              f"pre_ready_non_json={self.notice_count} stderr_bytes={size} categories={','.join(matched) or 'unclassified'}",
              flush=True)

    def receive(self, predicate, stage):
        end = time.monotonic()+15
        while time.monotonic()<end:
            try:
                frame = self.frames.get(timeout=max(.01,end-time.monotonic()))
            except queue.Empty:
                break
            if not isinstance(frame,dict):
                self.diagnostics(stage)
                raise AssertionError(f"genuine OMP RPC closed at {stage}")
            if predicate(frame):
                return frame
        self.diagnostics(stage)
        raise AssertionError(f"genuine OMP timeout at {stage}")

    def rpc(self, command, **params):
        idx = uuid.uuid4().hex
        self.child.stdin.write(json.dumps({"id":idx,"type":command, **params})+"\n")
        self.child.stdin.flush()
        frame = self.receive(lambda f:f.get("type")=="response" and f.get("id")==idx, command)
        if frame.get("command") != command or frame.get("success") is not True:
            self.diagnostics(command)
            raise AssertionError(f"genuine OMP did not return a typed success for {command}")
        # Normal upstream prompt admission deliberately omits the data field.
        if command == "prompt" and "data" not in frame:
            return None
        data = frame.get("data")
        if not isinstance(data, dict):
            raise AssertionError("genuine OMP RPC response lacks its required data object")
        return data

    def companion_log_diagnostics(self):
        # Read only the fixture HOME's existing extension log; never emit raw bytes.
        try:
            with self.companion_log.open("rb") as stream:
                data = stream.read(16385)
        except OSError:
            print("genuine-omp companion-log unavailable", flush=True)
            return
        tags = {
            b"qa-gate=active-instance;": "gate-active-instance",
            b"qa-gate=config-default-canonical;": "gate-config-default-canonical",
            b"qa-gate=config-journal-probe;": "gate-config-journal-probe",
            b"qa-gate=config-layout;": "gate-config-layout",
            b"qa-gate=health-disconnected;": "gate-health-disconnected",
            b"qa-gate=health-json;": "gate-health-json",
            b"qa-gate=health-product-or-major;": "gate-health-product-or-major",
            b"qa-gate=health-status;": "gate-health-status",
            b"qa-gate=health-timeout;": "gate-health-timeout",
            b"qa-gate=health-transport;": "gate-health-transport",
            b"qa-gate=instance-missing;": "gate-instance-missing",
            b"qa-gate=instance-read;": "gate-instance-read",
            b"qa-gate=journal-artifact-missing;": "gate-journal-artifact-missing",
            b"qa-gate=journal-busy;": "gate-journal-busy",
            b"qa-gate=journal-missing;": "gate-journal-missing",
            b"qa-gate=journal-port;": "gate-journal-port",
            b"qa-gate=journal-read;": "gate-journal-read",
            b"qa-gate=journal-shape;": "gate-journal-shape",
            b"qa-gate=match-artifact;": "gate-match-artifact",
            b"qa-gate=match-db;": "gate-match-db",
            b"qa-gate=match-instance;": "gate-match-instance",
            b"qa-gate=match-protocol;": "gate-match-protocol",
            b"qa-gate=match-version;": "gate-match-version",
            b"qa-gate=owner;": "gate-owner",
            b"qa-gate=status-not-ready;": "gate-status-not-ready",
            b"qa-gate=target-db-canonical;": "gate-target-db-canonical",
            b"qa-gate=target-db-not-default;": "gate-target-db-not-default",
            b"qa-gate=target-default-db-canonical;": "gate-target-default-db-canonical",
            b"qa-gate=target-http-client;": "gate-target-http-client",
            b"qa-gate=target-layout;": "gate-target-layout",
            b"omp-register-stage=managed-verified": "managed-verified",
            b"omp-register-stage=managed-not-configured": "managed-not-configured",
            b"omp-register-stage=managed-precheck-failed": "managed-precheck-failed",
            b"omp-register-stage=no-registration-data": "no-registration-data",
            b"omp-register-stage=post-transport-failed": "post-transport-failed",
            b"omp-register-stage=post-2xx": "post-2xx",
            b"omp-register-stage=post-4xx": "post-4xx",
            b"omp-register-stage=post-5xx": "post-5xx",
            b"omp-register-stage=post-other-status": "post-other-status",
            b"[oab-mcp] backend unavailable at startup": "backend-startup",
            b"managed Hub endpoint is temporarily unavailable": "managed-health-unavailable",
            b"managed Hub is not ready": "managed-not-ready",
            b"journal disappeared": "managed-journal-missing",
            b"healthy Hub instance differs from the activation journal": "managed-generation",
            b"managed Hub owner is no longer current": "managed-owner",
            b"custom --db is not supported": "managed-db-path",
            b"[oab-mcp] initial register": "initial-register",
            b"[oab-mcp] rebind:": "rebind",
            b"[oab-mcp] register:": "register",
            b"HTTP status client error": "http-4xx",
            b"HTTP status server error": "http-5xx",
        }
        codes = ",".join(label for needle, label in tags.items() if needle in data[:16384])
        print(f"genuine-omp companion-log nonempty={bool(data)} truncated={len(data) > 16384} "
              f"categories={codes or 'none'}", flush=True)

    def route_diagnostics(self, http):
        self.companion_log_diagnostics()
        sidecar = self.runtime / "open-agent-bridge" / f"omp-session-{self.host_pid}.json"
        binding_exists = sidecar.is_file()
        def read_small_object(path):
            try:
                with path.open("rb") as stream:
                    data = stream.read(16385)
                if len(data) <= 16384:
                    value = json.loads(data)
                    if isinstance(value, dict):
                        return value
            except (OSError, ValueError):
                pass
            return {}

        binding = read_small_object(sidecar)
        entry = read_small_object(self.config).get("mcpServers", {}).get("open-agent-bridge", {})
        config_ok = (
            entry.get("command") == str(self.oab) and entry.get("cwd") == str(self.project)
            and entry.get("disabled") is True and entry.get("enabled") is False
            and entry.get("args") == ["mcp", "start", "--identity", self.identity, "--project",
                                      str(self.project), "--backend-url", self.base, "--no-auto-start"]
            and entry.get("env") == self.companion_env
        )
        print(f"genuine-omp route binding exists={binding_exists} parsed={bool(binding)} "
              f"pid={binding.get('pid') == self.host_pid} sid={binding.get('sessionId') == self.sid} "
              f"domain={binding.get('pidDomain') == self.pid_domain} config_exact={config_ok} "
              f"companion={self.companion_status()}", flush=True)
        for label, query in (("identity", ""), ("ws", "&transport=ws")):
            try:
                rows = http(f"/agents?identity={self.identity}{query}")
            except Exception:
                print(f"genuine-omp route rows view={label} unavailable", flush=True)
                continue
            if not isinstance(rows, list):
                print(f"genuine-omp route rows view={label} invalid_shape", flush=True)
                continue
            own = [row for row in rows if isinstance(row, dict) and row.get("pid") == self.host_pid]
            sessions = [row["session"] for row in own if isinstance(row.get("session"), dict)]
            print(f"genuine-omp route rows view={label} total={len(rows)} own_pid={len(own)} "
                  f"omp={sum(sess.get('client') == 'omp' for sess in sessions)} "
                  f"sid={sum(sess.get('id') == self.sid for sess in sessions)} "
                  f"healthy={sum(row.get('healthy') is True for row in own)} "
                  f"connected={sum(row.get('wsConnected') is True for row in own)}", flush=True)

    def query_companion(self):
        # Discover only direct children of this owned hosted OMP by exact
        # executable. The PID is private and subsequently checked in our job.
        powershell = (Path(os.environ["SystemRoot"]) / "System32" /
                      "WindowsPowerShell" / "v1.0" / "powershell.exe")
        script = (
            "$ErrorActionPreference='Stop'; "
            f"$rows=Get-CimInstance Win32_Process -Filter 'ParentProcessId={self.host_pid}'; "
            "$exact=@($rows | Where-Object { $_.ExecutablePath -eq $env:OAB_FIXTURE_EXE }); "
            "if ($exact.Count -eq 1) { [Console]::Write($exact[0].ProcessId); exit 0 }; exit 3"
        )
        try:
            result = subprocess.run([str(powershell), "-NoProfile", "-NonInteractive", "-Command", script],
                env={**os.environ, "OAB_FIXTURE_EXE": str(self.oab)},
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=5)
        except (OSError, subprocess.TimeoutExpired):
            return "unavailable", None
        value = result.stdout.strip()
        if result.returncode == 0 and 0 < len(value) <= 10 and value.isdigit():
            return "present", int(value)
        return ("not-observed" if result.returncode == 3 else "unavailable"), None

    def companion_status(self):
        return self.query_companion()[0]

    def companion_pid(self):
        return self.query_companion()[1]

    def route(self, http, first):
        if first:
            self.receive(lambda f:f.get("type")=="ready","ready")
        sid = self.rpc("get_state")["sessionId"]
        assert sid and (first or sid==self.sid), "native OMP SID changed"
        self.sid = sid
        end=time.monotonic()+25
        while time.monotonic()<end:
            rows = http(f"/agents?identity={self.identity}&transport=ws")
            assert isinstance(rows, list), "Hub agents response is not an array"
            for reg in rows:
                assert isinstance(reg, dict) and isinstance(reg.get("agentId"), str), "expected flattened agent row"
                if (reg.get("healthy") is True and reg.get("wsConnected") is True and reg.get("pid")==self.host_pid
                    and reg.get("identity")==self.identity and reg.get("session",{}).get("id")==sid
                    and reg["session"].get("client")=="omp"):
                    assert first or self.aid==reg["agentId"], "native OMP agent ID changed"
                    self.aid=reg["agentId"]
                    return
            time.sleep(.2)
        self.diagnostics("native-route")
        self.route_diagnostics(http)
        raise AssertionError("no native WS route for genuine OMP pid/SID")

    def require_transcript_isolated(self, own, other):
        assert self.child.poll() is None and self.rpc("get_state").get("isSettled") is True, (
            "genuine OMP host is not alive and settled")
        rows = self.rpc("get_messages")["messages"]
        transcript = json.dumps(rows)
        native = json.dumps([row for row in rows if row.get("customType") == "open-agent-bridge"])
        assert all(native.count(marker) == transcript.count(marker) == 1 for marker in own), (
            "own native delivery absent or duplicated")
        assert all(marker not in transcript for marker in other), "other profile's marker crossed into transcript"

    def deliver(self, http, markers):
        msg=http("/channel/messages",{"identity":self.identity,"fromAgentId":"omp-native-fixture",
            "toAgentId":self.aid,"content":markers[-1],"expectsResponse":False,
            "meta":{"targetSessionId":self.sid}})
        conv=msg["conversationId"]
        end=time.monotonic()+25
        while time.monotonic()<end:
            snap=http(f"/channel/conversations/{conv}?identity={self.identity}")
            receipts=[a for a in snap["acknowledgements"] if a["messageId"]==msg["messageId"]
                      and a["state"]=="displayed_to_client" and a["actorId"]==self.aid and a.get("attemptCount")==1]
            if receipts and self.rpc("get_state").get("isSettled") is True:
                rows=[m for m in self.rpc("get_messages")["messages"] if m.get("customType")=="open-agent-bridge"]
                if all(sum(marker in json.dumps(m) for m in rows)==1 for marker in markers):
                    assert len(receipts)==1 and sum(m["messageId"]==msg["messageId"] for m in snap["messages"])==1
                    assert self.child.poll() is None
                    return
            time.sleep(.2)
        self.diagnostics("native-terminal")
        raise AssertionError("genuine OMP terminal receipt and unique settled transcript entry not both proven")
