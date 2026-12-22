"""Hosted Windows only: a database written by the published v2.4.0 package, opened by the new one."""
import argparse
import contextlib
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import urllib.error
import urllib.request
import uuid
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parent))
from notices import VERSION, must, schema, sha
from owned import Ownership, supervise
from smoke import NoRedirect

# From SHA256SUMS.txt of the v2.4.0 release: ...-windows-x86_64-backend-only.zip
OLD_VERSION, OLD_SCHEMA = "2.4.0", 5
OLD_SHA256 = "68d4ea402fd7a3a0e49df4c0aefb95b18018999515d37ebf14f2a492b1a38356"
SCHEMA = schema(os.environ["OAB_PRODUCT_DIR"])
TABLES = ("channel_messages", "channel_acks", "oab_conversation_controls")

def extract(archive, folder):
    # Only the exact entries we execute; do not trust ZIP paths.
    folder.mkdir()
    with zipfile.ZipFile(archive) as z:
        for name in ("oab.exe", "oab-server.exe"):
            (folder / name).write_bytes(z.read("bin/" + name))
    return folder

def reader(path):
    return contextlib.closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True))

def rows(path, version, columns=None):
    """The stored rows of one offline database, by table, limited to `columns` where given."""
    with reader(path) as conn:
        must(conn.execute("PRAGMA user_version").fetchone() == (version,)
             and conn.execute("PRAGMA quick_check(1)").fetchone() == ("ok",), "invalid database " + path.name)
        found = {}
        for table in TABLES:
            cursor = conn.execute(f"SELECT {', '.join(columns[table]) if columns else '*'} FROM {table}")
            found[table] = ([c[0] for c in cursor.description], sorted(map(repr, cursor)))
        return found

def upgrade(old, new, root):
    """`old` and `new` hold oab and oab-server of the two packages. `root` is an empty private directory."""
    suffix = ".exe" if os.name == "nt" else ""
    home = root / "home"
    for p in (home, home / "Roaming", home / "Local"):
        p.mkdir()
    base_env = {k: v for k, v in os.environ.items()
                if k.upper() in {"PATH", "SYSTEMROOT", "SYSTEMDRIVE", "WINDIR", "COMSPEC", "PATHEXT", "PROGRAMDATA"}}
    base_env.update(HOME=str(home), USERPROFILE=str(home), APPDATA=str(home / "Roaming"),
                    LOCALAPPDATA=str(home / "Local"), TEMP=str(root), TMP=str(root), OAB_NO_TAILSCALE="true",
                    COMPUTERNAME="OABV4", NO_PROXY="127.0.0.1,localhost")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    must(port > 1024 and port != 4999, "not a fixture port")
    profile, base = "qa-" + uuid.uuid4().hex[:16], f"http://127.0.0.1:{port}"
    client = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())

    def oab(package, state, action, *args, refuse=False):
        # A file, not a pipe: the Hub may inherit the handle and keep a pipe open.
        with open(root / "cli.log", "w+b") as log:
            code = subprocess.run([package / ("oab" + suffix), action, "--profile", profile, "--port", str(port), *args],
                                  env={**base_env, "AGENT_BRIDGE_STATE_DIR": str(state)}, cwd=root,
                                  stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT, timeout=90).returncode
            log.seek(0)
            text = log.read().decode(errors="replace").strip()
        print(f"{package.name}: oab {action}: exit {code}: {text}", flush=True)
        must((code != 0) == refuse, f"unexpected result of oab {action}")

    def http(path, body=None):
        request = urllib.request.Request(base + path, None if body is None else json.dumps(body).encode(),
                                         {"X-OAB-Profile": profile, "Content-Type": "application/json"})
        try:
            with client.open(request, timeout=10) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            raise RuntimeError(f"{path}: {error.code} {error.read(500)!r}") from None

    def running(package, version, number):
        health = http("/health")
        must(health["status"] == "ok" and health["version"] == version and health["hub"]["schema"] == number
             and health["hub"]["sha256"] == sha((package / ("oab-server" + suffix)).read_bytes()), "wrong Hub is running")
        return health["hub"]

    state = root / "state"
    db = state / "profiles" / profile / "registry-v2.sqlite"
    def backups(version):
        return sorted(db.parent.glob(f"{db.name}.v{version}.*bak"))

    # 1. Published v2.4.0: a question, a receipt, the answer and a paused conversation.
    oab(old, state, "up")
    first = running(old, OLD_VERSION, OLD_SCHEMA)
    marker = "升级检查 " + uuid.uuid4().hex
    talk, held = ("qa-" + uuid.uuid4().hex for _ in range(2))
    http("/agents/register", {"agentId": "qa-b", "name": "qa-b"})
    http("/channel/messages", {"conversationId": talk, "messageId": talk + "-1", "fromAgentId": "qa-a", "content": marker,
                               "meta": {"qa": [1, None]}, "expectsResponse": True})
    http("/channel/ack", {"conversationId": talk, "messageId": talk + "-1", "state": "accepted", "actorId": "qa-b"})
    http("/channel/messages", {"conversationId": talk, "messageId": talk + "-2", "replyTo": talk + "-1",
                               "fromAgentId": "qa-b", "content": marker + " 回复"})
    http("/channel/messages", {"conversationId": held, "messageId": held + "-1", "fromAgentId": "qa-a", "content": marker})
    must(http(f"/api/v1/conversations/{held}/pause", {})["paused"] is True, "v2.4.0 did not pause")
    before = {c: http("/channel/conversations/" + c) for c in (talk, held)}
    must([len(before[talk][k]) for k in ("messages", "acknowledgements")] == [2, 1], "v2.4.0 did not store the fixture")
    oab(old, state, "down")
    must([p.name for p in backups(OLD_SCHEMA)] == [f"{db.name}.v{OLD_SCHEMA}.bak"], "v2.4.0 left no drained backup")
    stored = rows(db, OLD_SCHEMA)
    columns = {table: names for table, (names, _) in stored.items()}
    must(all(len(found) for _, found in stored.values()), "empty fixture table")

    # 2. An automatic start must not migrate. The explicit one names the new Hub:
    #    the profile is still bound to the executable of the old package.
    server = new / ("oab-server" + suffix)
    package = ("--binary", server, "--sha256", sha(server.read_bytes()))
    oab(new, state, "up", "--no-migrate", *package, refuse=True)
    # The DSH plugin, also its 2.4.0 copies, starts the server without oab.
    direct = subprocess.run([server, "--headless", "--host", "127.0.0.1", "--port", str(port), "--profile", profile],
                            env={**base_env, "AGENT_BRIDGE_STATE_DIR": str(state)}, cwd=root, stdin=subprocess.DEVNULL,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=60)
    must(direct.returncode != 0 and len(backups(OLD_SCHEMA)) == 1, "a directly started Hub did not refuse the old database")
    must(rows(db, OLD_SCHEMA) == stored, "a refused start changed the database")
    oab(new, state, "up", *package)
    second = running(new, VERSION, SCHEMA)
    must(second["databaseId"] == first["databaseId"] and second["instanceId"] != first["instanceId"], "not the same database")
    for conversation, snapshot in before.items():
        now = http("/channel/conversations/" + conversation)
        for kind in ("messages", "acknowledgements"):
            must(len(now[kind]) == len(snapshot[kind])
                 and all(was.items() <= is_.items() for was, is_ in zip(snapshot[kind], now[kind])), "changed " + kind)
    oab(new, state, "down")

    # 3. Offline: same rows, one backup per step, each a complete database.
    must(rows(db, SCHEMA, columns) == stored, "migration changed stored rows")
    olds, news = backups(OLD_SCHEMA), backups(SCHEMA)
    # `down` of v2.4.0 wrote .v5.bak, so the migration writes a numbered one beside it.
    must(len(olds) == 2 and f"{db.name}.v{OLD_SCHEMA}.bak" in [p.name for p in olds]
         and all(rows(p, OLD_SCHEMA) == stored for p in olds), "wrong pre-upgrade backups")
    must([p.name for p in news] == [f"{db.name}.v{SCHEMA}.bak"] and rows(news[0], SCHEMA, columns) == stored, "wrong new backup")

    # 4. Going back: v2.4.0 opens its own backup in a fresh state directory.
    back = root / "back"
    restored = back / "profiles" / profile / db.name
    restored.parent.mkdir(parents=True)
    with reader(db.with_name(f"{db.name}.v{OLD_SCHEMA}.bak")) as source, contextlib.closing(sqlite3.connect(restored)) as target:
        source.backup(target)
    oab(old, back, "up")
    running(old, OLD_VERSION, OLD_SCHEMA)
    must({c: http("/channel/conversations/" + c) for c in before} == before, "restored backup lacks data")
    oab(old, back, "down")
    print(json.dumps({"from": OLD_VERSION, "to": VERSION, "schema": [OLD_SCHEMA, SCHEMA],
                      "backups": [p.name for p in (*olds, *news)], "restored": True}), flush=True)

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--old", type=Path, required=True, help="the published v2.4.0 backend-only archive")
    p.add_argument("--archive", type=Path, required=True)
    p.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    args = p.parse_args()
    must(os.name == "nt" and sys.flags.isolated and sys.flags.no_site and sys.dont_write_bytecode
         and os.environ.get("GITHUB_ACTIONS") == "true" and os.environ.get("RUNNER_OS") == "Windows"
         and os.environ.get("OAB_CI_RUNNER_ENVIRONMENT") == "github-hosted", "must run private fixture only on hosted Windows Python -I -S -B")
    must(sha(args.old.read_bytes()) == OLD_SHA256, "not the published v2.4.0 archive")
    if not args.worker:
        supervise()
    else:
        token = json.loads(sys.stdin.buffer.readline())
        Ownership(token["job"])
        root = Path(token["directory"])
        upgrade(extract(args.old, root / "v2.4.0"), extract(args.archive, root / ("v" + VERSION)), root)

if __name__ == "__main__":
    main()
