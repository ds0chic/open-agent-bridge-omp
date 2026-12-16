"""One genuine Windows OMP baseline with no OAB binary, connector or Hub."""
from contextlib import ExitStack
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from fixtures.genuine_omp import Omp


def stop_owned(child):
    if child.poll() is None:
        child.kill()
    child.wait(timeout=5)


def control(executable, tmp):
    home = Path(tmp)
    daemon_root = home / "private-omp-daemon"
    env = {**os.environ, "XDG_RUNTIME_DIR": str(home), "OMP_DAEMON_DIR": str(daemon_root)}
    with ExitStack() as resources:
        omp = Omp(resources, home, executable, None, env, "synthetic-control", None, stop_owned)
        omp.receive(lambda frame: frame.get("type") == "ready", "ready")
        assert not omp.config.exists(), "control unexpectedly has an OAB server config"
        print("omp-rpc-control ready no-oab", flush=True)
        omp.rpc("prompt", message="Reply once to this synthetic fixture.")
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if omp.rpc("get_state").get("isSettled") is True:
                rows = omp.rpc("get_messages")["messages"]
                replies = [part for message in rows if message.get("role") == "assistant"
                           for part in message.get("content", []) if isinstance(part, dict)
                           and part.get("text") == "fixture reply"]
                if len(replies) == 1:
                    break
            time.sleep(.1)
        else:
            raise AssertionError("synthetic local turn did not settle with a unique reply")
        print(f"omp-rpc-control settled-unique-turn daemon-lock-present={(daemon_root / 'daemon.lock').is_file()}; "
              "close-stdin", flush=True)


def main():
    if os.name != "nt" or os.environ.get("RUNNER_OS") != "Windows" or os.environ.get("GITHUB_ACTIONS") != "true":
        raise SystemExit("Only the disposable Windows hosted control may run")
    try:
        executable = Path(sys.argv[1]).resolve(strict=True)
        with tempfile.TemporaryDirectory(prefix="omp-rpc-alone-") as tmp:
            control(executable, tmp)
    except Exception:
        print("omp-rpc-control failed; see fixed stage labels", flush=True)
        raise SystemExit(1) from None
    print("omp-rpc-control job-empty native-cache-and-profile-removed", flush=True)


if __name__ == "__main__":
    main()
