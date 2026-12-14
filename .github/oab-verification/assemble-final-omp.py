"""Rebind audited native OAB bytes to a reviewed external OMP connector; no build."""
import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import subprocess

NATIVE_COMMIT = "1ea2e912f62d2246e7c282d390e2e4524ed36676"
NATIVE_TREE = "1dbc19a5b61ce6ef931b25f7f20dfd8d682385d9"
FINAL_COMMIT = "c5b30a7845ad24c95eb3c4ee303ab47b3f0f0630"
FINAL_TREE = "b3d86001144c3e0230f273842930c29e642c1cd4"
CONNECTOR = "connectors/omp/agent-bridge.ts"
TEST = "connectors/omp/agent-bridge.test.mjs"
NATIVE = {
    "bin/oab.exe": "7a32be6a89ae52f7df71a630e3dc1d13fc3e7dcea86f2664486dd256e3a92205",
    "bin/oab-server.exe": "dbce15b875c72d3572820e7d7188dc3471e8a89e50ca78af9084bdc8cec08afd",
    "bin/open-agent-bridge.exe": "82c8f1002b7a50af3255a9334bfcbd2f78616b552ade2253e21040fd7c16b4aa",
    "bin/oab-panel.exe": "ac478b45b0e9e00b4c9ea2c512f5516fe8c4aeff1cedd5e7a113e0d6b2a581e2",
}
FINAL_BLOBS = {
    CONNECTOR: "2063818273b3c74fc9cd101d37b545a013cba68138f11154d660ec9ccc4a644b",
    TEST: "b2c9e93c585761607107fa43d53208013aae13a124c10c9a9dafeda6e9aab9fd",
}

def sha_file(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()

def assemble(source, stage):
    source = source.resolve(strict=True)
    stage = stage.resolve(strict=True)
    def git(*args):
        return subprocess.check_output(["git", "-C", str(source), *args])
    assert git("rev-parse", "HEAD", "HEAD^{tree}", "HEAD^", "HEAD^^{tree}").decode().splitlines() == [
        FINAL_COMMIT, FINAL_TREE, NATIVE_COMMIT, NATIVE_TREE,
    ], "wrong composition/native source ancestry"
    assert set(git("diff", "--name-only", NATIVE_COMMIT, FINAL_COMMIT).decode().splitlines()) == {
        CONNECTOR, TEST,
    }, "non-connector build inputs changed"
    for path in ("backend", "frontend"):
        assert git("rev-parse", f"{NATIVE_COMMIT}:{path}") == git("rev-parse", f"{FINAL_COMMIT}:{path}")
    proof_path = stage / "BUILD-PROOF.json"
    proof = json.loads(proof_path.read_text(encoding="utf-8"))
    assert proof["commit"] == NATIVE_COMMIT and proof["version"] == "2.1.0", "wrong native checkpoint"
    files = proof["files"]
    assert set(files) == {p.relative_to(stage).as_posix() for p in stage.rglob("*")
                          if p.is_file() and p != proof_path}, "unexpected original runtime payload"
    assert {path:digest for path,digest in files.items() if path.startswith("bin/")} == NATIVE
    for path, expected in files.items():
        rel = PurePosixPath(path)
        f = stage / rel
        assert not rel.is_absolute() and "\\" not in path and ":" not in path and ".." not in rel.parts
        assert f.is_file() and not f.is_symlink() and f.resolve().is_relative_to(stage)
        assert re.fullmatch("[a-f0-9]{64}", expected) and sha_file(f) == expected, "old payload changed"
        if path not in NATIVE:
            assert path == "LICENSE" or path.startswith("connectors/")
            rev = NATIVE_COMMIT if path == CONNECTOR else FINAL_COMMIT
            assert hashlib.sha256(git("show", f"{rev}:{path}")).hexdigest() == expected
    for path, expected in FINAL_BLOBS.items():
        assert hashlib.sha256(git("show", f"{FINAL_COMMIT}:{path}")).hexdigest() == expected
    (stage / CONNECTOR).write_bytes(git("show", f"{FINAL_COMMIT}:{CONNECTOR}"))
    files[CONNECTOR] = FINAL_BLOBS[CONNECTOR]
    assert all(sha_file(stage / path) == expected for path, expected in files.items())
    proof["nativeBuild"] = {
        "commit": NATIVE_COMMIT, "tree": NATIVE_TREE,
        "run": 49265414888, "artifact": 16740272966,
        "artifactZipSha256": "7266cf9ccb03321bc9c96f5ff4d1094afbfeb5ea13fc1442f4136902b2b4601f",
    }
    proof["connectorSource"] = {"commit": FINAL_COMMIT, "tree": FINAL_TREE, "sha256": FINAL_BLOBS}
    proof["commit"] = FINAL_COMMIT
    proof_path.write_bytes((json.dumps(proof, indent=2) + "\n").encode("utf-8"))
    print(json.dumps({"nativeBuild": proof["nativeBuild"], "connectorSource": proof["connectorSource"],
                      "nativeExecutableSha256": NATIVE}, separators=(",", ":")))

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--source", type=Path, required=True)
    p.add_argument("--stage", type=Path, required=True)
    args = p.parse_args()
    assemble(args.source, args.stage)
