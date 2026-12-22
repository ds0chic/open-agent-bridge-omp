"""How the V4 gate checks, times and reports. Pure Python: also runs on Linux."""
from collections import namedtuple
from contextlib import contextmanager
import faulthandler
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import threading
import time
import traceback

REPORTED = 3  # exit code of a worker whose failed step has already been reported
REPO = Path(__file__).resolve().parents[1]
Versions = namedtuple("Versions", "schema protocol major")


class CheckFailed(AssertionError):
    """A gate requirement that does not hold. The message is the whole report."""


def require(value, reason):
    if not value:
        raise CheckFailed(reason)


def until(check, reason, timeout=25):
    """Poll `check`. `reason` may be a callable that adds the last observation."""
    end = time.monotonic() + timeout
    while True:
        result = check()
        if result:
            return result
        if time.monotonic() >= end:
            raise CheckFailed(f"{reason() if callable(reason) else reason} within {timeout} s")
        time.sleep(0.1)


def redact(text):
    """Mask credentials and every long hexadecimal value, bare or as a UUID."""
    text = re.sub(r"(?i)(bearer|token|secret|password)([\"'=:\s]+)[^\s\"',}]+", r"\1\2<masked>", text)
    return re.sub(r"(?i)\b[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}\b|[0-9a-f]{16,}", "<hex>", text)


def show(value):
    if isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value):
        return value[:8] + "..."  # a public digest; the prefix tells two builds apart
    return redact(json.dumps(value, ensure_ascii=False, default=str))[:120]


def expect(what, actual, wanted, exact=False):
    """Compare named values and report each one that differs. `exact` also
    refuses unknown keys, by name only: their values are never printed."""
    actual = actual if isinstance(actual, dict) else {}
    wrong = [f"{key} is missing (expected {show(value)})" if key not in actual
             else f"{key} is {show(actual[key])} (expected {show(value)})"
             for key, value in wanted.items()
             if key not in actual or type(actual[key]) is not type(value) or actual[key] != value]
    if exact:
        wrong += [f"{key} is unexpected" for key in actual if key not in wanted]
    require(not wrong, f"{what}: " + "; ".join(wrong))


def constant(path, pattern):
    found = re.findall(pattern, (REPO / path).read_text(encoding="utf-8"), re.MULTILINE)
    require(len(found) == 1, f"{path}: found {len(found)} matches for /{pattern}/, need exactly one; "
                             "update source_versions() in scripts/v4_checks.py")
    return int(found[0])


def source_versions():
    """What this checkout builds, so that a version bump needs no edit here."""
    return Versions(
        constant("backend/crates/oab-store/src/migration.rs", r"^pub const SCHEMA_VERSION: u32 = (\d+);"),
        constant("backend/crates/oab-sys/src/hub.rs", r"^pub const PROTOCOL: u32 = (\d+);"),
        constant("backend/crates/oab-server/src/routes_compat.rs", r'"protocolMajor": (\d+),'))


def report(text):
    """One plain line, and the same as an annotation when run by GitHub."""
    text = " ".join(text.split())
    print("GATE FAILED: " + text, flush=True)
    if os.environ.get("GITHUB_ACTIONS") == "true":
        print("::error title=Upgrade gate::" + text.replace("%", "%25"), flush=True)


@contextmanager
def step(name, limit):
    """Name a stage and bound its time. A failed or stuck stage reports itself
    and ends this process at once: cleanup could hide the cause or hang too, and
    the supervisor closes the job that holds every process started here."""
    started = time.monotonic()

    def stop(cause, stack):
        report(f'step "{name}" failed after {time.monotonic() - started:.1f} s: {cause}')
        stack()
        sys.stderr.flush()
        os._exit(REPORTED)

    timer = threading.Timer(limit, stop, (f"stuck, over its {limit} s limit; the stack follows",
                                          lambda: faulthandler.dump_traceback(all_threads=True)))
    timer.daemon = True
    timer.start()
    try:
        yield
    except Exception as error:
        cause = str(error) if isinstance(error, CheckFailed) else f"{type(error).__name__}: {error}"
        stop(redact(cause), lambda: traceback.print_tb(error.__traceback__))
    finally:
        timer.cancel()
    print(f"ok {time.monotonic() - started:6.1f} s  {name}", flush=True)


def capture(argv, *, env=None, cwd=None, limit=60, grace=5):
    """Run a command the way a real caller does, through pipes, and return
    (exit code, stdout, stderr). subprocess.run() is no use here: once its own
    timeout expires on Windows it waits for the pipes without any limit."""
    name = f"{Path(argv[0]).stem} {argv[1]}"
    process = subprocess.Popen(argv, env=env, cwd=cwd, stdin=subprocess.DEVNULL,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    output = [], []
    readers = [threading.Thread(target=into.extend, args=(pipe,), daemon=True)
               for into, pipe in zip(output, (process.stdout, process.stderr))]
    for reader in readers:
        reader.start()
    try:
        code = process.wait(limit)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(5)
        raise CheckFailed(f"{name} did not exit within {limit} s{tail(output[1])}") from None
    end = time.monotonic() + grace
    for reader in readers:
        reader.join(max(0, end - time.monotonic()))
    require(not any(reader.is_alive() for reader in readers),
            f"{name} exited with code {code}, but {grace} s later a process it started still holds its output "
            "open; every caller that captures this command hangs")
    process.stdout.close()
    process.stderr.close()
    return code, b"".join(output[0]), b"".join(output[1])


def tail(stderr):
    text = b"".join(stderr) if isinstance(stderr, (list, tuple)) else stderr
    text = " ".join(redact(text.decode("utf-8", "replace")).split())
    return "; stderr ends: " + text[-400:] if text else "; stderr is empty"
