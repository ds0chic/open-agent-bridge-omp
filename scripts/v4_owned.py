"""Private Windows Job Object and native window checks for the V4 fixture only."""
import ctypes as c
from ctypes import wintypes as w
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time


def require(value, reason):
    if not value:
        raise AssertionError(reason)


def until(check, reason, timeout=25):
    end = time.monotonic() + timeout
    while True:
        result = check()
        if result:
            return result
        if time.monotonic() >= end:
            raise TimeoutError(reason)
        time.sleep(0.1)


def function(dll, name, result, *args):
    fn = getattr(dll, name)
    fn.argtypes, fn.restype = args, result
    return fn


def checked(out):
    if not out:
        raise c.WinError(c.get_last_error())
    return out


class BasicLimits(c.Structure):
    _fields_ = [("perProcess", c.c_int64), ("perJob", c.c_int64), ("flags", w.DWORD),
                ("minimum", c.c_size_t), ("maximum", c.c_size_t), ("limit", w.DWORD),
                ("affinity", c.c_size_t), ("priority", w.DWORD), ("scheduling", w.DWORD)]


class Limits(c.Structure):
    _fields_ = [("basic", BasicLimits), ("io", c.c_uint64 * 6), ("memory", c.c_size_t * 4)]


class Account(c.Structure):
    _fields_ = [("times", c.c_int64 * 4), ("faults", w.DWORD), ("total", w.DWORD),
                ("active", w.DWORD), ("terminated", w.DWORD)]


class Ownership:
    """No PID-tree killing. Even crash injection uses one attested process HANDLE."""

    def __init__(self, job=None):
        k = c.WinDLL("kernel32", use_last_error=True)
        self.close = function(k, "CloseHandle", w.BOOL, w.HANDLE)
        self.open = function(k, "OpenProcess", w.HANDLE, w.DWORD, w.BOOL, w.DWORD)
        self.inside = function(k, "IsProcessInJob", w.BOOL, w.HANDLE, w.HANDLE, c.POINTER(w.BOOL))
        self.times = function(k, "GetProcessTimes", w.BOOL, w.HANDLE, *([c.POINTER(c.c_uint64)] * 4))
        self.image = function(k, "QueryFullProcessImageNameW", w.BOOL, w.HANDLE, w.DWORD,
                              w.LPWSTR, c.POINTER(w.DWORD))
        self.wait = function(k, "WaitForSingleObject", w.DWORD, w.HANDLE, w.DWORD)
        self.terminate = function(k, "TerminateProcess", w.BOOL, w.HANDLE, w.UINT)
        self.assign = function(k, "AssignProcessToJobObject", w.BOOL, w.HANDLE, w.HANDLE)
        self.shutdown = function(k, "TerminateJobObject", w.BOOL, w.HANDLE, w.UINT)
        self.query = function(k, "QueryInformationJobObject", w.BOOL, w.HANDLE, c.c_int,
                              c.c_void_p, w.DWORD, c.c_void_p)
        if job is None:
            self.job = checked(function(k, "CreateJobObjectW", w.HANDLE, c.c_void_p, w.LPCWSTR)(None, None))
            flags = Limits()
            flags.basic.flags = 0x2000  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
            set_info = function(k, "SetInformationJobObject", w.BOOL, w.HANDLE, c.c_int,
                                c.c_void_p, w.DWORD)
            checked(set_info(self.job, 9, c.byref(flags), c.sizeof(flags)))
        else:
            self.job = job
            os.set_handle_inheritable(job, False)
            current = function(k, "GetCurrentProcess", w.HANDLE)()
            self.check(current)

    def check(self, handle):
        owned = w.BOOL()
        checked(self.inside(handle, self.job, c.byref(owned)))
        require(owned.value, "process is outside the private fixture job")

    def process(self, pid, binary, created=None, crash=False):
        handle = checked(self.open(0x1000 | 0x100000 | int(crash), False, pid))
        try:
            self.check(handle)
            born, exited, kernel, user = (c.c_uint64() for _ in range(4))
            checked(self.times(handle, c.byref(born), c.byref(exited), c.byref(kernel), c.byref(user)))
            require(not exited.value and self.wait(handle, 0) == 258, "process has exited")
            if created is not None:
                require(str(born.value) == created, "process creation mismatch")
            image, length = c.create_unicode_buffer(32768), w.DWORD(32768)
            checked(self.image(handle, 0, image, c.byref(length)))
            require(Path(image.value).samefile(binary), "unexpected process image")
            if crash:
                require(created is not None, "refusing unattested crash")
                checked(self.terminate(handle, 67))
                require(self.wait(handle, 5000) == 0, "owned Hub did not exit")
            return str(born.value)
        finally:
            self.close(handle)

    def accounting(self):
        account = Account()
        checked(self.query(self.job, 1, c.byref(account), c.sizeof(account), None))
        return account

    def empty(self):
        return self.accounting().active == 0


def check_launch(images, count):
    # Job notifications are not guaranteed to arrive. A short-lived child
    # with no readable image is missing evidence, never proof of zero starts.
    require(len(images) == count and "omp-windows-x64.exe" in images,
            "incomplete process evidence for extension startup")
    require(not set(images).intersection({"powershell.exe", "powershell_ise.exe", "pwsh.exe",
                                          "oab.exe", "open-agent-bridge.exe"}),
            "PowerShell or an OAB companion started with OMP")


class StartupAudit:
    """Observe only processes born in this fixture's private job."""
    def __init__(self, owner):
        self.owner = owner
        k = c.WinDLL("kernel32", use_last_error=True)
        create = function(k, "CreateIoCompletionPort", w.HANDLE, w.HANDLE, w.HANDLE,
                          c.c_size_t, w.DWORD)
        self.port = checked(create(-1, None, 0, 1))
        self.read = function(k, "GetQueuedCompletionStatus", w.BOOL, w.HANDLE,
                             c.POINTER(w.DWORD), c.POINTER(c.c_size_t), c.POINTER(c.c_void_p), w.DWORD)
        associate = function(k, "SetInformationJobObject", w.BOOL, w.HANDLE, c.c_int,
                             c.c_void_p, w.DWORD)
        pair = (w.HANDLE * 2)(1, self.port)
        checked(associate(owner.job, 7, c.byref(pair), c.sizeof(pair)))

    def poll(self, timeout):
        event, key, value = w.DWORD(), c.c_size_t(), c.c_void_p()
        ok = self.read(self.port, c.byref(event), c.byref(key), c.byref(value), timeout)
        if not ok and c.get_last_error() == 258:
            return None
        checked(ok)
        return event.value, value.value

    def watch(self):
        try:
            while True:
                row = self.poll(50)
                if row is None:
                    if self.stop.is_set():
                        return
                    continue
                if row[0] != 6:  # JOB_OBJECT_MSG_NEW_PROCESS
                    continue
                h = checked(self.owner.open(0x1000, False, row[1]))
                try:
                    self.owner.check(h)
                    path, size = c.create_unicode_buffer(32768), w.DWORD(32768)
                    checked(self.owner.image(h, 0, path, c.byref(size)))
                    self.images.append(Path(path.value).name.casefold())
                finally:
                    self.owner.close(h)
        except Exception:
            self.failed = True

    def __enter__(self):
        while self.poll(0) is not None:
            pass
        self.before = self.owner.accounting().total
        self.images, self.failed, self.stop = [], False, threading.Event()
        self.thread = threading.Thread(target=self.watch, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, kind, *_):
        self.stop.set()
        self.thread.join(timeout=2)
        if kind is None:
            require(not self.thread.is_alive() and not self.failed, "missing owned process identity")
            check_launch(self.images, self.owner.accounting().total - self.before)


def supervise():
    # The worker cannot launch anything before assignment. A worker timeout
    # closes only this unnamed job; temp removal happens after the tree exits.
    owner = Ownership()
    with tempfile.TemporaryDirectory(prefix="oab-v4-") as directory:
        try:
            info = subprocess.STARTUPINFO(lpAttributeList={"handle_list": [owner.job]})
            os.set_handle_inheritable(owner.job, True)
            worker = subprocess.Popen([sys.executable, "-I", "-S", "-B", *sys.argv, "--worker"],
                                      startupinfo=info, stdin=subprocess.PIPE, close_fds=True)
            try:
                process = checked(owner.open(0x0100 | 0x0001, False, worker.pid))
                try:
                    checked(owner.assign(owner.job, process))
                finally:
                    owner.close(process)
                data = json.dumps({"job": owner.job, "directory": directory}).encode()
                worker.communicate(data + b"\n", timeout=420)
                require(worker.returncode == 0, "V4 fixture failed")
            finally:
                if worker.poll() is None:
                    worker.kill()
                    worker.wait(timeout=5)
        finally:
            try:
                # OMP's own short-lived workers may survive host exit; they
                # inherit this private job too. No image-name or machine sweep.
                if not owner.empty():
                    checked(owner.shutdown(owner.job, 68))
                    until(owner.empty, "fixture descendants still running", 10)
            finally:
                owner.close(owner.job)
    print(json.dumps({"cleanup": "owned job empty and synthetic tree removed"}), flush=True)


class VisiblePanel:
    def __init__(self, process, profile):
        self.process, self.profile, self.hwnd = process, profile, None
        self.user = c.WinDLL("user32", use_last_error=True)
        self.callback = c.WINFUNCTYPE(w.BOOL, w.HWND, w.LPARAM)
        self.enum = function(self.user, "EnumWindows", w.BOOL, self.callback, w.LPARAM)
        self.visible = function(self.user, "IsWindowVisible", w.BOOL, w.HWND)
        self.iconic = function(self.user, "IsIconic", w.BOOL, w.HWND)
        self.hung = function(self.user, "IsHungAppWindow", w.BOOL, w.HWND)
        self.title = function(self.user, "GetWindowTextW", c.c_int, w.HWND, w.LPWSTR, c.c_int)
        self.pid = function(self.user, "GetWindowThreadProcessId", w.DWORD, w.HWND, c.POINTER(w.DWORD))
        self.post = function(self.user, "PostMessageW", w.BOOL, w.HWND, w.UINT, w.WPARAM, w.LPARAM)

    def ours(self, hwnd):
        pid = w.DWORD()
        return self.pid(hwnd, c.byref(pid)) and pid.value == self.process.pid and self.process.poll() is None

    def observe(self, digest):
        desired = "Open Agent Bridge · " + self.profile + " · " + digest[:8]
        def find():
            require(self.process.poll() is None, "panel exited")
            hits = []
            @self.callback
            def visitor(hwnd, _):
                if self.ours(hwnd) and self.visible(hwnd) and not self.iconic(hwnd) and not self.hung(hwnd):
                    title = c.create_unicode_buffer(256)
                    self.title(hwnd, title, 256)
                    if title.value == desired:
                        hits.append(hwnd)
                return True
            checked(self.enum(visitor, 0))
            require(len(hits) <= 1, "multiple candidate panel windows")
            return hits[0] if hits else None
        observed = until(find, "no visible responsive panel with the expected profile/build")
        require(self.hwnd in (None, observed), "the panel changed windows")
        self.hwnd = observed

    def close(self):
        require(self.hwnd and self.ours(self.hwnd), "cannot close unverified panel")
        checked(self.post(self.hwnd, 0x0010, 0, 0))
        require(self.process.wait(timeout=10) == 0, "panel did not close cleanly")
