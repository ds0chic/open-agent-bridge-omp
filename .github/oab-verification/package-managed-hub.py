"""Managed Hub Dev: build once, then check only retained packages on another Windows runner.
PE, Git-blob staging and ZIP checks adapted from 5dca617f's package-oab.py (188e4b14).
"""
import hashlib
import json
import os
from pathlib import Path
import shutil
import struct
import subprocess
import sys
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

REPO = "ds0chic/open-agent-bridge-omp"
PRODUCT = "a0e2e4b99510ad4c8a78dd316724764c2d59a3d0"
TREE = "c7b5dfb293b551055e16381988b0f547d66607e6"
TAG = "managed-hub-v0.1.0-dev.1"
VERSION = "2.1.0"  # unmodified Cargo version, not the preview tag
LOCKS = {
    "backend/Cargo.lock": "8ee5c065edafc3e3f0de0e31a9532b1774c08e338e7d9540536b82aea5f68e89",
    "frontend/Cargo.lock": "fd787ad48458e7f660505ff9e1687798c8754d3ddb04d2357233e983423f04d8",
}
OMP = "connectors/omp/agent-bridge.ts"
OMP_SHA = "41505852f88ff48fec42c78753e17f1daad3a07abd50a41ce96fc6d9844d409f"
STATIC = (
    "LICENSE",
    "docs/managed-hub-upgrade.md",
    "connectors/antigravity/commands/inbox.md",
    "connectors/antigravity/commands/peers.md",
    "connectors/antigravity/commands/send.md",
    "connectors/antigravity/commands/setup.md",
    "connectors/antigravity/hooks.json",
    "connectors/antigravity/mcp_config.json",
    "connectors/antigravity/plugin.json",
    "connectors/antigravity/skills/agent-bridge/SKILL.md",
    "connectors/claude-code/.claude-plugin/plugin.json",
    "connectors/claude-code/.codex-plugin/plugin.json",
    "connectors/claude-code/.mcp.json",
    "connectors/claude-code/commands/inbox.md",
    "connectors/claude-code/commands/peers.md",
    "connectors/claude-code/commands/send.md",
    "connectors/claude-code/commands/setup.md",
    "connectors/claude-code/hooks.json",
    "connectors/claude-code/mcp_config.json",
    "connectors/claude-code/plugin.json",
    "connectors/claude-code/skills/agent-bridge/SKILL.md",
    "connectors/codex/.codex-plugin/plugin.json",
    "connectors/omp/agent-bridge.ts",
    "connectors/opencode/agent-bridge.ts",
)
BACKEND = (
    "bin/oab.exe", "bin/oab-server.exe", "bin/open-agent-bridge.exe",
)
PANEL = "bin/oab-panel.exe"
STEM = f"open-agent-bridge-{TAG}-windows-x86_64"
PACKAGES = {
    STEM + "-backend-only.zip": BACKEND,
    STEM + ".zip": (*BACKEND, PANEL),
}
SUMS = "SHA256SUMS.txt"
BASELINE = Path("fixture-only/baseline.exe")
OUT = Path("packages")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def git(repo, *args):
    return subprocess.check_output(["git", "-C", str(repo), *args])


def pe_x64(path):
    with path.open("rb") as f:
        if f.read(2) != b"MZ":
            raise ValueError(f"{path.name}: not a Windows executable")
        f.seek(0x3C)
        offset, = struct.unpack("<I", f.read(4))
        f.seek(offset)
        if f.read(6) != b"PE\x00\x00\x64\x86":
            raise ValueError(f"{path.name}: not an x86-64 PE executable")


def make_zip(root, target, picks, expected):
    with ZipFile(target, "x", compression=ZIP_DEFLATED, compresslevel=6) as z:
        for rel in sorted(picks):
            entry = ZipInfo(rel)
            entry.compress_type = ZIP_DEFLATED
            entry.external_attr = (0o100755 if rel.endswith(".exe") else 0o100644) << 16
            z.writestr(entry, (root / rel).read_bytes())
    with ZipFile(target, "r") as z:
        if z.namelist() != sorted(picks):
            raise ValueError("invalid or duplicated ZIP entries")
        for rel in picks:
            with z.open(rel) as f:
                if hashlib.file_digest(f, "sha256").hexdigest() != expected[rel]:
                    raise ValueError(f"packaged bytes differ from verified stage: {rel}")


def source_check(source):
    require(git(source, "rev-parse", "HEAD").decode().strip() == PRODUCT and
            git(source, "rev-parse", "HEAD^{tree}").decode().strip() == TREE and
            not git(source, "status", "--porcelain"), "product commit, tree or cleanliness mismatch")
    for name, digest in LOCKS.items():
        require(hashlib.sha256(git(source, "show", "HEAD:" + name)).hexdigest() == digest,
                "source lock mismatch: " + name)


def provenance():
    env = os.environ
    return {"repository": REPO, "commit": PRODUCT, "tree": TREE, "sourceLockSha256": LOCKS,
            "previewTag": TAG, "cargoVersion": VERSION, "profile": "release",
            "target": "x86_64-pc-windows-msvc", "workflowCommit": env["GITHUB_SHA"],
            "runId": env["GITHUB_RUN_ID"]}


def package(source, built, root, tools):
    root.mkdir()
    (root / "bin").mkdir()
    for rel in (*BACKEND, PANEL):
        exe = built / Path(rel).name
        pe_x64(exe)
        shutil.copyfile(exe, root / rel)
        require(sha(exe) == sha(root / rel), "build copy mismatch: " + rel)
    # The product is pinned. Ship only the listed blobs, without checkout CRLF conversion.
    for rel in STATIC:
        dest = root / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(git(source, "show", "HEAD:" + rel))
    require(sha(root / OMP) == OMP_SHA, "product OMP connector mismatch")
    OUT.mkdir()
    rows = []
    for name, bins in PACKAGES.items():
        files = {rel: sha(root / rel) for rel in (*STATIC, *bins)}
        proof = {**provenance(), **tools, "package": name, "files": files}
        meta = root / "BUILD.json"
        meta.write_bytes((json.dumps(proof, sort_keys=True, indent=2) + "\n").encode("utf-8"))
        files[meta.name] = sha(meta)
        make_zip(root, OUT / name, set(files), files)
        rows.append((sha(OUT / name), name))
    rows += [(sha(root / rel), rel) for rel in sorted((*BACKEND, PANEL))]
    raw = "".join(f"{digest}  {rel}\n" for digest, rel in rows)
    (OUT / SUMS).write_bytes(raw.encode("ascii"))
    print(raw, end="")


def build():
    source = Path("source").resolve(strict=True)
    source_check(source)
    tools = {exe: subprocess.check_output([exe, "+stable", "-Vv"], text=True).strip()
             for exe in ("rustc", "cargo")}
    require("host: x86_64-pc-windows-msvc" in tools["rustc"], "unexpected compiler host")
    target = Path(os.environ["RUNNER_TEMP"]) / "managed-build"
    target.mkdir()
    for manifest, args in (("backend", ["--bin", "oab-server"]),
                           ("backend", ["--release", "--workspace"]),
                           ("frontend", ["--release", "--bin", "oab-panel"])):
        subprocess.run(["cargo", "+stable", "build", "--locked", "--manifest-path",
                        manifest + "/Cargo.toml", "--target-dir", str(target), *args],
                       cwd=source, check=True)
    source_check(source)
    BASELINE.parent.mkdir()
    shutil.copyfile(target / "debug/oab-server.exe", BASELINE)
    pe_x64(BASELINE)
    package(source, target / "release", Path("stage"), tools)
    print("QA baseline SHA256", sha(BASELINE), "SHA256SUMS SHA256", sha(OUT / SUMS))
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as dest:
        print("baseline=" + sha(BASELINE), "sums=" + sha(OUT / SUMS), sep="\n", file=dest)


def extract(origin=None):
    expected_provenance = {**provenance(), **(origin or {})}
    require(sha(OUT / SUMS) == os.environ["EXPECTED_SUMS"] and
            sha(BASELINE) == os.environ["EXPECTED_BASELINE"], "retained input digest mismatch")
    pe_x64(BASELINE)
    rows = [line.split("  ", 1) for line in (OUT / SUMS).read_text("ascii").splitlines()]
    require([rel for _, rel in rows] == [*PACKAGES, *sorted((*BACKEND, PANEL))], "bad checksum inventory")
    digests = {rel: digest for digest, rel in rows}
    for name, bins in PACKAGES.items():
        dest = Path("full" if PANEL in bins else "backend-only")
        dest.mkdir()
        require(sha(OUT / name) == digests[name], "archive differs: " + name)
        with ZipFile(OUT / name) as z:
            require(z.namelist() == sorted((*STATIC, *bins, "BUILD.json")), "unexpected ZIP members")
            z.extractall(dest)
        proof = json.loads((dest / "BUILD.json").read_bytes())
        require(all(proof[k] == v for k, v in expected_provenance.items()) and proof["package"] == name,
                "provenance mismatch")
        require(proof["files"] == {rel: sha(dest / rel) for rel in (*STATIC, *bins)}, "member mismatch")
        for rel in bins:
            pe_x64(dest / rel)
            require(sha(dest / rel) == digests[rel], "PE mismatch: " + rel)
        print("Retained ZIP verified:", name, "members:", len(proof["files"]) + 1)
    for rel in (*STATIC, *BACKEND):
        require(sha(Path("full") / rel) == sha(Path("backend-only") / rel), "ZIP pair differs: " + rel)
    require(sha(Path("full") / OMP) == OMP_SHA and sha(BASELINE) != digests["bin/oab-server.exe"],
            "invalid packaged connector or baseline")
    # Preserve genuine_omp.py's relative lookup. Keep QA code out of both extracted trees.
    for rel in ("scripts/verify-managed-hub.py", "scripts/fixtures/genuine_omp.py",
                "scripts/fixtures/known_hub_exit.py", OMP):
        src = Path("full" if rel == OMP else "qa") / rel
        dest = Path("harness") / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, dest)
        require(sha(src) == sha(dest), "QA input copy mismatch: " + rel)


def extract_retained():
    extract({
        "workflowCommit": os.environ["RETAINED_WORKFLOW_SHA"],
        "runId": os.environ["RETAINED_RUN_ID"],
    })
    # oab-server is a GUI-subsystem PE. Use explicit stdout/stderr pipes and
    # wait for exit before interpreting output, like the product coordinator.
    def capture(path, flag):
        return subprocess.run([str(Path(path).resolve(strict=True)), flag],
                              stdin=subprocess.DEVNULL, capture_output=True,
                              check=True, timeout=10).stdout

    require(capture("full/bin/oab.exe", "--version").decode("ascii").strip() == f"oab {VERSION}",
            "wrong packaged CLI version")
    info = json.loads(capture("backend-only/bin/oab-server.exe", "--managed-package-info"))
    for key, value in {"product": "open-agent-bridge", "protocol": 2, "schema": 2,
                       "arch": "x86_64", "version": VERSION}.items():
        require(key in info and type(info[key]) is type(value) and info[key] == value,
                "wrong Hub package info field: " + key)
    print("Retained CLI version and exact Hub package info verified")


if __name__ == "__main__":
    require(os.name == "nt" and os.environ.get("GITHUB_ACTIONS") == "true" and
            os.environ.get("RUNNER_ENVIRONMENT") == "github-hosted" and
            os.environ.get("GITHUB_REPOSITORY") == REPO, "only for a disposable hosted Windows runner")
    {"build": build, "extract": extract, "extract-retained": extract_retained}[sys.argv[1]]()
