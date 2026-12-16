"""Read-only wait on a Hub already attested by an isolated QA lifecycle."""
from contextlib import contextmanager
import ctypes as c
from ctypes import wintypes as w
import json
import os
from pathlib import Path
import re


def record(path):
    with path.open("rb") as stream:
        wire = stream.read(8193)
    if len(wire) > 8192:
        raise AssertionError("oversized managed fixture owner record")
    return json.loads(wire)


class OwnerExit:
    def __init__(self, owner, image):
        self.api = c.WinDLL("kernel32", use_last_error=True)
        for name, result, args in (
            ("OpenProcess", w.HANDLE, (w.DWORD, w.BOOL, w.DWORD)),
            ("GetProcessTimes", w.BOOL, (w.HANDLE, *(c.POINTER(w.FILETIME),) * 4)),
            ("QueryFullProcessImageNameW", w.BOOL, (w.HANDLE, w.DWORD, w.LPWSTR, c.POINTER(w.DWORD))),
            ("WaitForSingleObject", w.DWORD, (w.HANDLE, w.DWORD)),
            ("CloseHandle", w.BOOL, (w.HANDLE,)),
        ):
            fn = getattr(self.api, name)
            fn.restype, fn.argtypes = result, args
        pid = owner["pid"]
        local = os.environ.get("COMPUTERNAME", os.environ.get("HOSTNAME", "localhost")).lower()
        if not isinstance(pid, int) or not 0 < pid < 2**32 or owner["pidDomain"] != f"win32:{local}":
            raise AssertionError("fixture owner is not a local process")
        self.handle = self.api.OpenProcess(0x100000 | 0x1000, False, pid)
        if not self.handle:
            raise AssertionError("fixture did not retain exact Hub owner")
        try:
            created, exited, kernel, user = (w.FILETIME() for _ in range(4))
            if not self.api.GetProcessTimes(self.handle, c.byref(created), c.byref(exited),
                                            c.byref(kernel), c.byref(user)):
                raise AssertionError("fixture could not identify Hub creation")
            token = str((created.dwHighDateTime << 32) | created.dwLowDateTime)
            if token != owner["procStart"] or self.api.WaitForSingleObject(self.handle, 0) != 258:
                raise AssertionError("fixture Hub PID does not match live owner generation")
            binary = c.create_unicode_buffer(32768)
            size = w.DWORD(len(binary))
            if (not self.api.QueryFullProcessImageNameW(self.handle, 0, binary, c.byref(size))
                    or os.path.normcase(os.path.realpath(binary.value)) !=
                       os.path.normcase(os.path.realpath(image))):
                raise AssertionError("fixture owner image differs from staged Hub")
        except BaseException:
            self.close()
            raise

    def wait(self, ms=5000):
        if self.api.WaitForSingleObject(self.handle, ms) != 0:
            raise AssertionError("exact fixture Hub exit is unconfirmed")

    def close(self):
        self.api.CloseHandle(self.handle)


@contextmanager
def known_hub_exit(health, db_id, instance_id, digest):
    managed = health["managedHub"]
    if (health["status"] != "ok" or managed["databaseId"] != db_id or managed["instanceId"] != instance_id
            or not re.fullmatch(r"[0-9a-f]{64}", db_id) or not re.fullmatch(r"[0-9a-f]{64}", digest)):
        raise AssertionError("fixture health is not the expected instance and database")
    home = Path(os.environ["LOCALAPPDATA"]) / "open-agent-bridge-hub-dev" / db_id
    deployment = record(home / "deployment.json")
    instance = record(home / "instance.json")
    artifact = instance["artifact"]
    if (deployment["active_instance"] != instance_id or deployment["pending"] is not None
            or deployment["port"] != 4999 or deployment["format"] != managed["protocol"]
            or deployment["current"] != artifact or instance["id"] != instance_id
            or artifact["sha256"] != digest or artifact["version"] != health["version"]):
        raise AssertionError("fixture active Hub journal and health disagree")
    owner = OwnerExit(instance["owner"], home / f"oab-server-{digest}.exe")
    try:
        yield owner
    finally:
        owner.close()
