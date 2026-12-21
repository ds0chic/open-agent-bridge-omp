"""Hosted Windows only: actual archived CLI, real Hub A→B→A and two shutdowns."""
import argparse
import contextlib
import ctypes
import json
import os
from pathlib import Path
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import urllib.request
import uuid
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(os.environ["OAB_PRODUCT_DIR"]) / "scripts"))
from notices import must, sha
from smoke import NoRedirect
from v4_owned import Ownership, checked, supervise, until

KEYS = {"profile": "profile", "port": "port", "protocol": "protocol", "schema": "schema",
        "pid": "pid", "proc_start": "procStart", "pid_domain": "pidDomain", "instance_id": "instanceId",
        "sha256": "sha256", "database_id": "databaseId", "started_at": "startedAt"}
SCHEMA = 5
STAMP = re.compile(r"probe\.sqlite\.v5\.[1-9][0-9]*(?:\.[1-9][0-9]*)?\.bak")

def serve_fixture(args, owner, root):
    # Extract only the exact package entries we execute; do not trust ZIP paths.
    executables = ["bin/oab.exe", "bin/open-agent-bridge.exe", "bin/oab-server.exe"]
    with zipfile.ZipFile(args.archive) as z:
        for name in executables:
            path = root / name
            path.parent.mkdir(exist_ok=True)
            path.write_bytes(z.read(name))
    bin_dir = root / "bin"
    bin_a = bin_dir / "oab-server.exe"
    bin_b = root / "fixture-only-b.exe"
    shutil.copyfile(args.variant, bin_b)
    digest_a, digest_b = (sha(p.read_bytes()) for p in (bin_a, bin_b))
    must(digest_a != digest_b, "test variant must be a distinct, non-publishable native build")
    state = root / "state"
    home = root / "home"
    for p in (state, home, home / "Roaming", home / "Local"):
        p.mkdir()
    env = {k:v for k,v in os.environ.items()
           if k.upper() in {"PATH","SYSTEMROOT","SYSTEMDRIVE","WINDIR","COMSPEC","PATHEXT","PROGRAMDATA"}}
    env.update(HOME=str(home),USERPROFILE=str(home),APPDATA=str(home/"Roaming"),LOCALAPPDATA=str(home/"Local"),
               TEMP=str(root),TMP=str(root),AGENT_BRIDGE_STATE_DIR=str(state),OAB_NO_TAILSCALE="true",
               COMPUTERNAME="OABV4",NO_PROXY="127.0.0.1,localhost")
    profile = "qa-" + uuid.uuid4().hex[:16]
    db = root / "probe.sqlite"
    with socket.socket() as sock:
        sock.setsockopt(socket.SOL_SOCKET,socket.SO_EXCLUSIVEADDRUSE,1)
        sock.bind(("127.0.0.1",0))
        port = sock.getsockname()[1]
    must(port > 1024 and port != 4999, "not a fixture port")
    base = f"http://127.0.0.1:{port}"
    client = urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
    canon = db.with_name(db.name + ".v5.bak")
    marker = uuid.uuid4().hex
    invalid = b"not a SQLite image: isolated CI placeholder\n"
    seen = set()

    def call(action, binary=None, digest=None, alias=False):
        cli = bin_dir / ("open-agent-bridge.exe" if alias else "oab.exe")
        command = [cli,action,"--profile",profile,"--port",str(port),"--db",db]
        if binary is not None:
            command += ["--binary",binary,"--sha256",digest]
        subprocess.run(command,env=env,cwd=root,stdin=subprocess.DEVNULL,timeout=52,check=True)

    def generation(binary, digest):
        with client.open(urllib.request.Request(base+"/health",headers={"X-OAB-Profile":profile}),timeout=3) as response:
            must(response.status == 200 and response.geturl() == base+"/health","wrong health endpoint")
            data=json.load(response)
        runtime=json.loads((state/"profiles"/profile/"runtime.json").read_bytes())
        proof={dst:runtime[src] for src,dst in KEYS.items()}
        must(data["status"]=="ok" and data["product"]=="open-agent-bridge" and data["protocolMajor"]==2
             and data["httpMcpEndpoint"]==base+"/mcp" and data["hub"]==proof, "unexpected Hub generation")
        must(proof["sha256"]==digest and proof["schema"]==SCHEMA and proof["protocol"]==4
             and proof["profile"]==profile and proof["port"]==port and proof["pidDomain"]=="win32:oabv4"
             and proof["databaseId"]==sha(runtime["database"].encode())
             and Path(runtime["database"]).samefile(db) and Path(runtime["binary"]).samefile(binary)
             and runtime["settings"]["no_tailscale"] is True,"not the isolated fixture Hub")
        owner.process(proof["pid"],binary,proof["procStart"])
        return proof

    def fresh(binary,digest):
        proof=generation(binary,digest)
        must(proof["instanceId"] not in seen,"generation reused")
        seen.add(proof["instanceId"])
        return proof

    def backups():
        return {p.name:sha(p.read_bytes()) for p in root.glob(db.name+".v5*.bak")}

    def valid_backup(p, expected_marker):
        with contextlib.closing(sqlite3.connect(p.as_uri()+"?mode=ro",uri=True)) as conn:
            must(conn.execute("PRAGMA user_version").fetchone()==(SCHEMA,)
                 and conn.execute("PRAGMA quick_check(1)").fetchone()==("ok",),"invalid standalone backup")
            exists=conn.execute("SELECT 1 FROM sqlite_schema WHERE name='qa_drain_copy'").fetchone()
            if expected_marker:
                must(exists and conn.execute("SELECT marker FROM qa_drain_copy").fetchall()==[(marker,)],"backup has stale data")
            else:
                must(exists is None,"unexpected marker in initial backup")
        must(not any(Path(str(p)+e).exists() for e in ("-wal","-shm","-journal")),"backup has live SQLite sidecars")

    def vacancy():
        try:
            with socket.socket() as sock:
                sock.setsockopt(socket.SOL_SOCKET,socket.SO_EXCLUSIVEADDRUSE,1)
                sock.bind(("127.0.0.1",port))
            return True
        except OSError:
            return False

    def drain(label, binary, digest, replacement=None, alias=False, first=False):
        prev=generation(binary,digest)
        before=backups()
        # Hold actual process handle across the command; no PID-reuse ambiguity.
        proc=checked(owner.open(0x1000|0x100000,False,prev["pid"]))
        try:
            owner.check(proc)
            born,exited,kernel,user=(ctypes.c_uint64() for _ in range(4))
            checked(owner.times(proc,ctypes.byref(born),ctypes.byref(exited),ctypes.byref(kernel),ctypes.byref(user)))
            must(str(born.value)==prev["procStart"] and not exited.value,"process incarnation changed before action")
            call("upgrade-hub",*replacement,alias=alias) if replacement else call("down",alias=alias)
            must(owner.wait(proc,4000)==0,"original generation not reaped")
        finally:
            owner.close(proc)
        after=backups()
        additions=set(after)-set(before)
        if first:
            must(before=={canon.name:sha(invalid)} and set(after)=={canon.name} and after[canon.name]!=sha(invalid),
                 "invalid canonical was not replaced in place")
            added=canon.name
        else:
            must(len(additions)==1 and all(after.get(k)==v for k,v in before.items()),"missing new image or previous backup changed")
            added=additions.pop()
            must(canon.name in before and bool(STAMP.fullmatch(added)),"expected new numbered image")
        valid_backup(root/added, not first)
        if replacement:
            new=fresh(*replacement)
            must(new["databaseId"]==prev["databaseId"] and new["instanceId"]!=prev["instanceId"],"reverse did not switch its owner")
        else:
            until(vacancy,"owned runtime did not release alternate port",5)
            new=None
        print(json.dumps({"step":label,"schema":SCHEMA,"original":prev,"activeAfter":new,
                          "verifiedNewBackup":{"name":added,"sha256":after[added],"marked":not first},
                          "preservedBackupCount":0 if first else len(before),
                          "invalidCanonicalReplaced":first,"reaped":True},sort_keys=True),flush=True)

    call("up",bin_a,digest_a)
    fresh(bin_a,digest_a)
    canon.write_bytes(invalid)
    drain("first-down-replaces-invalid",bin_a,digest_a,first=True)
    prior=sha(canon.read_bytes())
    # Change only the synthetic DB, offline. The real first image now lacks this marker.
    with contextlib.closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("CREATE TABLE qa_drain_copy(marker TEXT NOT NULL)")
        conn.execute("INSERT INTO qa_drain_copy VALUES (?)",(marker,))
    call("up",bin_a,digest_a)
    fresh(bin_a,digest_a)
    drain("forward-A-to-B",bin_a,digest_a,(bin_b,digest_b))
    drain("reverse-B-to-A",bin_b,digest_b,(bin_a,digest_a),alias=True)
    drain("second-down",bin_a,digest_a,alias=True)
    must(len(backups())==4 and sha(canon.read_bytes())==prior,"initial valid backup not preserved")
    valid_backup(canon,False)

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--archive",type=Path,required=True)
    p.add_argument("--variant",type=Path,required=True)
    p.add_argument("--worker",action="store_true",help=argparse.SUPPRESS)
    args=p.parse_args()
    must(os.name=="nt" and sys.flags.isolated and sys.flags.no_site and sys.dont_write_bytecode
         and os.environ.get("GITHUB_ACTIONS")=="true" and os.environ.get("RUNNER_OS")=="Windows"
         and os.environ.get("OAB_CI_RUNNER_ENVIRONMENT")=="github-hosted","must run private fixture only on hosted Windows Python -I -S -B")
    if not args.worker:
        supervise()
    else:
        token=json.loads(sys.stdin.buffer.readline())
        serve_fixture(args,Ownership(token["job"]),Path(token["directory"]))

if __name__=="__main__":
    main()
