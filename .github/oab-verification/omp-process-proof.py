"""Independent Windows oracle for the hosted, owned OMP fixture only."""
import argparse
import ctypes as c
from ctypes import wintypes as w
import json
import os
from pathlib import Path
import time

if os.name != "nt" or os.environ.get("GITHUB_ACTIONS") != "true":
    raise SystemExit("Windows GitHub Actions fixture only")

QUERY_LIMITED = 0x1000  # PROCESS_QUERY_LIMITED_INFORMATION
SYNCHRONIZE = 0x00100000  # process wait only, not termination or memory access
WAIT_OBJECT_0, WAIT_TIMEOUT = 0, 0x102
TH32CS_SNAPPROCESS = 0x00000002
INVALID_HANDLE = c.c_void_p(-1).value
NO_MORE_FILES = 18
PROCESS_GONE = {87, 1168}
COMPANION_NAMES = {"oab.exe", "open-agent-bridge.exe"}

class ProcessEntry(c.Structure):
    _fields_ = [
        ("size", w.DWORD), ("usage", w.DWORD), ("pid", w.DWORD),
        ("heap", c.c_size_t), ("module", w.DWORD), ("threads", w.DWORD),
        ("parent", w.DWORD), ("priority", w.LONG), ("flags", w.DWORD),
        ("name", w.WCHAR * 260),
    ]

kernel = c.WinDLL("kernel32", use_last_error=True)

def win(name, result, *args):
    fn = getattr(kernel, name)
    fn.restype, fn.argtypes = result, args
    return fn

close = win("CloseHandle", w.BOOL, w.HANDLE)
open_process = win("OpenProcess", w.HANDLE, w.DWORD, w.BOOL, w.DWORD)
wait = win("WaitForSingleObject", w.DWORD, w.HANDLE, w.DWORD)
get_times = win("GetProcessTimes", w.BOOL, w.HANDLE, *([c.POINTER(w.FILETIME)] * 4))
get_image = win("QueryFullProcessImageNameW", w.BOOL, w.HANDLE, w.DWORD, w.LPWSTR, c.POINTER(w.DWORD))
snapshot = win("CreateToolhelp32Snapshot", w.HANDLE, w.DWORD, w.DWORD)
first = win("Process32FirstW", w.BOOL, w.HANDLE, c.POINTER(ProcessEntry))
next_ = win("Process32NextW", w.BOOL, w.HANDLE, c.POINTER(ProcessEntry))

def filetime(t):
    return (t.dwHighDateTime << 32) | t.dwLowDateTime

def exited(handle):
    result = wait(handle, 0)
    if result == WAIT_OBJECT_0:
        return True
    if result == WAIT_TIMEOUT:
        return False
    raise RuntimeError(f"process signal check failed ({c.get_last_error()})")

def process(pid):
    handle = open_process(QUERY_LIMITED | SYNCHRONIZE, False, pid)
    if not handle:
        code = c.get_last_error()
        if code in PROCESS_GONE:
            return None
        raise RuntimeError(f"owned process query failed ({code})")
    try:
        if exited(handle):
            return None
        born, dead, k, u = (w.FILETIME() for _ in range(4))
        if not get_times(handle, c.byref(born), c.byref(dead), c.byref(k), c.byref(u)):
            raise RuntimeError(f"get process times failed ({c.get_last_error()})")
        buf = c.create_unicode_buffer(32768)
        size = w.DWORD(len(buf))
        if not get_image(handle, 0, buf, c.byref(size)):
            raise RuntimeError(f"get owned executable path failed ({c.get_last_error()})")
        return None if exited(handle) else (str(filetime(born)), buf.value)
    finally:
        close(handle)

def owned_children(parent):
    handle = snapshot(TH32CS_SNAPPROCESS, 0)
    if handle is None or handle == INVALID_HANDLE:
        raise RuntimeError(f"process listing failed ({c.get_last_error()})")
    try:
        entry = ProcessEntry()
        entry.size = c.sizeof(entry)
        ok = first(handle, c.byref(entry))
        while ok:
            if entry.parent == parent and entry.name.casefold() in COMPANION_NAMES:
                yield entry.pid
            ok = next_(handle, c.byref(entry))
        if c.get_last_error() != NO_MORE_FILES:
            raise RuntimeError(f"process enumeration failed ({c.get_last_error()})")
    finally:
        close(handle)

def canon(p):
    return os.path.normcase(os.path.realpath(p))

p = argparse.ArgumentParser()
p.add_argument("mode", choices=("inspect", "wait-exit"))
p.add_argument("pid", type=int)
p.add_argument("expected_image", type=Path)
p.add_argument("extra")
a = p.parse_args()
if not 0 < a.pid <= 0xffffffff or not a.expected_image.is_absolute():
    raise SystemExit("Invalid owned-process input")
image = canon(a.expected_image)
try:
    if a.mode == "inspect":
        expected_child = Path(a.extra)
        if not expected_child.is_absolute() or expected_child.name.casefold() not in COMPANION_NAMES:
            raise RuntimeError("invalid fixture companion path")
        parent = process(a.pid)
        if parent is None or canon(parent[1]) != image:
            raise RuntimeError("owned OMP process not found")
        children = []
        for pid in owned_children(a.pid):
            child = process(pid)
            if child is not None and int(child[0]) >= int(parent[0]):
                children.append({
                    "id": pid, "start": child[0], "rightImage": canon(child[1]) == canon(expected_child),
                })
        if process(a.pid) != parent:
            raise RuntimeError("OMP generation changed during oracle check")
        print(json.dumps({"parentStart":parent[0], "children":children}, separators=(",",":")))
    else:
        if not a.extra.isascii() or not a.extra.isdecimal() or not 0 < int(a.extra) <= 2**64-1:
            raise RuntimeError("invalid fixture child generation")
        deadline = time.monotonic() + 5.0
        while True:
            child = process(a.pid)
            if child is None or child[0] != a.extra:
                break
            if canon(child[1]) != image:
                raise RuntimeError("unexpected companion at the owned generation")
            if time.monotonic() >= deadline:
                raise RuntimeError("owned companion did not exit")
            time.sleep(0.05)
except (RuntimeError, OSError) as exc:
    raise SystemExit(str(exc)) from None
