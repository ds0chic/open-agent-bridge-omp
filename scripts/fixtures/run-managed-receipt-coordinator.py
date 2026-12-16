"""Run the already compiled QA overlay with exact production binaries (Windows only)."""
import argparse
from known_hub_exit import known_hub_exit
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import time
import urllib.request

ADDR = ("127.0.0.1", 4999)
BASE = "http://127.0.0.1:4999"
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def require(condition, stage):
    if not condition:
        raise RuntimeError(stage)


def health():
    with OPENER.open(BASE + "/health", timeout=0.65) as response:
        return json.load(response)


def vacant():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        try:
            sock.bind(ADDR)
        except OSError as error:
            if error.winerror in (10013, 10048):
                return False
            raise
    return True


def run(mode, args, root):
    db = root / "registry-v2.sqlite"
    cli = root / "oab.exe"
    shutil.copy2(args.cli, cli)
    shutil.copy2(args.baseline, root / "oab-server.exe")
    env = dict(os.environ, AGENT_BRIDGE_STATE_DIR=str(root), XDG_RUNTIME_DIR=str(root),
               OAB_BACKEND_URL=BASE, OAB_DB=str(db), OAB_NO_TAILSCALE="true")
    require(vacant(), "fixture refuses an occupied endpoint")

    def command(*argv):
        return subprocess.run([cli, *argv], cwd=root, env=env, stdin=subprocess.DEVNULL,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                              timeout=28).returncode

    initial = None
    unresolved_driver = False
    try:
        require(command("up", "--managed-hub", "--hub-sha256", args.baseline_hash,
                        "--backend-url", BASE, "--db", str(db)) == 0, "fixture enrollment failed")
        enrolled = health()
        require(enrolled["status"] == "ok", "fixture enrollment did not become ready")
        initial = enrolled["managedHub"]
        if mode == "cleanup-only":
            return  # Prior run already verified both behavioral cases.
        env.update(QA_RECEIPT_MODE=mode, QA_RECEIPT_INSTANCE=initial["instanceId"],
                   QA_RECEIPT_BINARY=str(args.candidate), QA_RECEIPT_SHA256=args.candidate_hash,
                   QA_RECEIPT_BASELINE_SHA256=args.baseline_hash)
        try:
            result = subprocess.run([args.driver, "--exact", "managed_receipt_through_real_coordinator",
                                     "--nocapture"], env=env, cwd=root, stdin=subprocess.DEVNULL,
                                    timeout=65)
        except subprocess.TimeoutExpired as error:
            unresolved_driver = True
            raise RuntimeError("QA driver deadline: possible live coordinator; no active teardown") from error
        require(result.returncode == 0, "managed receipt fixture assertions failed")
    finally:
        if not unresolved_driver and not vacant():
            ready = health()
            now = ready["managedHub"]
            handoff = root / "receipt-confirmed-instance"
            known = initial is not None and now["databaseId"] == initial["databaseId"]
            require(known and (now["instanceId"] == initial["instanceId"] or
                    (handoff.is_file() and now["instanceId"] == handoff.read_text())),
                    "fixture refuses to stop an unattested instance")
            digest = args.baseline_hash if now["instanceId"] == initial["instanceId"] else args.candidate_hash
            with known_hub_exit(ready, now["databaseId"], now["instanceId"], digest) as owner:
                require(command("down", "--backend-url", BASE) == 0, "fixture Hub down failed")
                owner.wait()
            print("receipt-coordinator: exact managed Hub owner exited", flush=True)
        elif not unresolved_driver and initial is not None:
            require(False, "owned fixture Hub vanished before exact down attestation")
        if not unresolved_driver:
            deadline = time.monotonic() + 5
            while not vacant():
                require(time.monotonic() < deadline, "fixture endpoint remains occupied")
                time.sleep(0.05)
            print("receipt-coordinator: fixture vacancy verified", flush=True)


def main():
    ap = argparse.ArgumentParser()
    for name in ("cli", "baseline", "candidate"):
        ap.add_argument(name, type=lambda x: Path(x).resolve(strict=True))
    ap.add_argument("driver", nargs="?", type=lambda x: Path(x).resolve(strict=True))
    ap.add_argument("--cleanup-only", action="store_true")
    args = ap.parse_args()
    require(args.cleanup_only != (args.driver is not None), "choose cleanup-only or supply QA driver")
    require(os.name == "nt" and os.environ.get("GITHUB_ACTIONS") == "true" and
            os.environ.get("RUNNER_ENVIRONMENT") == "github-hosted",
            "fixture restricted to disposable hosted Windows")
    parent = Path(os.environ["RUNNER_TEMP"]).resolve(strict=True)
    with args.baseline.open("rb") as baseline, args.candidate.open("rb") as candidate:
        args.baseline_hash = hashlib.file_digest(baseline, "sha256").hexdigest()
        args.candidate_hash = hashlib.file_digest(candidate, "sha256").hexdigest()
    require(args.baseline_hash != args.candidate_hash, "distinct fixture artifacts required")
    for mode in (("cleanup-only",) if args.cleanup_only else ("delayed", "lost")):
        owned = Path(tempfile.mkdtemp(dir=parent, prefix="oab-owned-receipt-"))
        run(mode, args, owned)
        shutil.rmtree(owned)
        require(not owned.exists(), "owned fixture directory removal not confirmed")
        print("receipt-coordinator: fixture root removed", flush=True)


if __name__ == "__main__":
    main()
