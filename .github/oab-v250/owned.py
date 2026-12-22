"""Private Windows Job Object for the two Hub checks. Frozen from scripts/v4_owned.py of v2.4.0,
so that changes to the product's own gate cannot break a release build."""
import ctypes as c
from ctypes import wintypes as w
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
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
