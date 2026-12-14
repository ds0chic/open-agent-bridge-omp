"""Stage runtime files from pinned Windows OAB builds; never build or install."""
import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import shutil
import struct
import subprocess
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

BACKEND = (
    "bin/oab.exe", "bin/oab-server.exe", "bin/open-agent-bridge.exe",
)
PANEL = "bin/oab-panel.exe"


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


def stage(source, built, out, commit, version, panel):
    source = source.resolve(strict=True)
    built = built.resolve(strict=True)
    if git(source, "rev-parse", "HEAD").decode().strip() != commit:
        raise ValueError("wrong source revision")
    out.mkdir(parents=True, exist_ok=False)
    (out / "bin").mkdir()
    expected = (*BACKEND, PANEL) if panel else BACKEND
    for rel in expected:
        exe = built / PurePosixPath(rel).name
        pe_x64(exe)
        shutil.copyfile(exe, out / rel)

    # Read the reviewed blobs instead of checkout-translated Windows CRLF bytes.
    tracked = git(source, "ls-tree", "-rz", "HEAD", "--", "connectors", "LICENSE")
    for entry in tracked.rstrip(b"\0").split(b"\0"):
        head, path = entry.split(b"\t", 1)
        mode, kind, oid = head.decode("ascii").split()
        name = path.decode("utf-8")
        rel = PurePosixPath(name)
        if name.endswith(".test.mjs") or "fixtures" in rel.parts:
            continue
        if rel.is_absolute() or ".." in rel.parts or not (name == "LICENSE" or rel.parts[0] == "connectors"):
            raise ValueError("unexpected tracked package path")
        if kind != "blob" or mode not in ("100644", "100755"):
            raise ValueError(f"unexpected package file type: {name}")
        dest = out / name
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(git(source, "cat-file", "blob", oid))

    files = {path.relative_to(out).as_posix(): sha(path) for path in out.rglob("*") if path.is_file()}
    if not {"LICENSE", "connectors/omp/agent-bridge.ts", "connectors/opencode/agent-bridge.ts",
            "connectors/claude-code/.claude-plugin/plugin.json", "connectors/codex/.codex-plugin/plugin.json"} <= files.keys():
        raise ValueError("missing required connector metadata or license")
    manifest = {"commit": commit, "version": version, "files": dict(sorted(files.items()))}
    (out / "BUILD-PROOF.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    for name in expected:
        print(f"{manifest['files'][name]}  {name}")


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


def pack(root, out, commit, version):
    proof = json.loads((root / "BUILD-PROOF.json").read_text(encoding="utf-8"))
    if proof["commit"] != commit or proof["version"] != version:
        raise ValueError("staged source/version mismatch")
    files = proof["files"]
    if not {*BACKEND, PANEL} <= files.keys():
        raise ValueError("Windows release is missing a binary")
    for rel, digest in files.items():
        if sha(root / rel) != digest:
            raise ValueError(f"staged bytes changed since test input: {rel}")
    out.mkdir(parents=True, exist_ok=False)
    stem = f"open-agent-bridge-v{version}-windows-x86_64"
    full, backend = out / (stem + ".zip"), out / (stem + "-backend-only.zip")
    make_zip(root, full, set(files), files)
    make_zip(root, backend, set(files) - {PANEL}, files)
    rows = [(sha(backend), backend.name), (sha(full), full.name)]
    rows += [(files[rel], rel) for rel in sorted((*BACKEND, PANEL))]
    raw = "".join(f"{digest}  {rel}\n" for digest, rel in rows)
    (out / "SHA256SUMS.txt").write_bytes(raw.encode("ascii"))
    print(raw, end="")


parser = argparse.ArgumentParser()
cmd = parser.add_subparsers(dest="operation", required=True)
stage_cmd = cmd.add_parser("stage")
stage_cmd.add_argument("--source", type=Path, required=True)
stage_cmd.add_argument("--built", type=Path, required=True)
stage_cmd.add_argument("--panel", action="store_true")
pack_cmd = cmd.add_parser("pack")
pack_cmd.add_argument("--stage", type=Path, required=True)
for sub in (stage_cmd, pack_cmd):
    sub.add_argument("--out", type=Path, required=True)
    sub.add_argument("--commit", required=True)
    sub.add_argument("--version", required=True)
args = parser.parse_args()
if args.operation == "stage":
    stage(args.source, args.built, args.out, args.commit, args.version, args.panel)
else:
    pack(args.stage, args.out, args.commit, args.version)
