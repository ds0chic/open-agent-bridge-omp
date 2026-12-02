"""Run on the Linux SSH host via stdin; reclaim only a verified root sshd session.

This proves server type and ancestry, not which client created the forwarding.
Missing pidfd support or unreadable identity fails closed.
"""
import os
from pathlib import Path
import re
import signal
import subprocess
import sys


def listener():
    result = subprocess.run(["ss", "-H", "-ltnp", "sport = :47000"],
                            capture_output=True, text=True, timeout=5, check=True)
    rows = result.stdout.splitlines()
    if not rows:
        return None
    pids = set()
    for row in rows:
        fields = row.split()
        if len(fields) < 6 or fields[3] != "127.0.0.1:47000":
            raise ValueError("non-loopback or unreadable listener")
        owners = set(re.findall(r"pid=(\d+)", row))
        if len(owners) != 1:
            raise ValueError("ambiguous listener")
        pids.update(map(int, owners))
    if len(pids) != 1:
        raise ValueError("multiple listener owners")
    return pids.pop()


def identity(pid):
    proc = Path("/proc") / str(pid)
    stat = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    status = (proc / "status").read_text()
    uid = re.search(r"^Uid:\s+(\d+)\s+(\d+)\s+(\d+)\s+(\d+)$", status, re.M)
    if not uid or any(int(value) != 0 for value in uid.groups()):
        raise ValueError("not root")
    comm = (proc / "comm").read_text().strip()
    exe = os.path.basename(os.readlink(proc / "exe"))
    if comm not in ("sshd", "sshd-session") or exe not in ("sshd", "sshd-session"):
        raise ValueError("not sshd")
    return (pid, int(stat[1]), stat[19], comm, exe, (proc / "cmdline").read_bytes())


def ancestry(pid):
    chain = []
    seen = set()
    while pid > 1 and pid not in seen:
        seen.add(pid)
        entry = identity(pid)
        chain.append(entry)
        # sshd rewrites the listener's process title. Never signal this process.
        if b"[listener]" in entry[5] and entry[4] == "sshd":
            if len(chain) < 2:
                raise ValueError("listener is the sshd master")
            return chain
        pid = entry[1]
    raise ValueError("no sshd listener ancestor")


def main():
    if sys.argv[1:] not in ([], ["--dry-run"]):
        print("usage: forward_guard.py [--dry-run]")
        return 64
    dry_run = sys.argv[1:] == ["--dry-run"]
    handle = None
    try:
        pid = listener()
        if pid is None:
            print("free")
            return 2
        handle = os.pidfd_open(pid)
        before = ancestry(pid)
        if listener() != pid or ancestry(pid) != before:
            raise ValueError("listener identity changed")
        if dry_run:
            chain = ">".join(f"{entry[0]}:{entry[3]}/{entry[4]}" for entry in before)
            print(f"would-clear pid={pid} chain={chain}")
            return 0
        signal.pidfd_send_signal(handle, signal.SIGTERM)
        print(f"cleared verified sshd forwarding session pid={pid}")
        return 0
    except (OSError, ValueError, AttributeError, subprocess.SubprocessError) as error:
        print(f"occupied: {error}")
        return 3
    finally:
        if handle is not None:
            os.close(handle)


if __name__ == "__main__":
    raise SystemExit(main())
