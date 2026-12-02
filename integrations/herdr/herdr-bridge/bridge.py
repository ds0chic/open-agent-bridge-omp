"""Expose this machine's `hc connect` protocol on a local TCP port.

Each TCP connection spawns one `hc connect` child and pipes bytes both ways,
so a remote `hc` (e.g. a wrapper over a reverse SSH tunnel) can speak Herdr's
newline-delimited JSON-RPC exactly as if it ran here.
"""
import os
import socket
import subprocess
import sys
import threading
import time
import traceback

HC = os.path.join(os.environ.get("LOCALAPPDATA", os.path.expanduser(r"~\AppData\Local")),
                  "Programs", "herdr-core", "hc.exe")
HOST = "127.0.0.1"
PORT = int(os.environ.get("HERDR_BRIDGE_PORT", "47000"))
LOG = os.path.join(os.path.dirname(os.path.abspath(__file__)), "bridge.log")
CHUNK = 65536
LOG_PAYLOAD = False


def log(msg):
    line = f"{time.strftime('%Y-%m-%dT%H:%M:%S')} {msg}\n"
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(line)


def pipe_in(child_stdout, sock, cid):
    seen = 0
    try:
        while True:
            buf = child_stdout.read1(CHUNK) if hasattr(child_stdout, "read1") else child_stdout.read(CHUNK)
            if not buf:
                break
            if LOG_PAYLOAD and seen < 800:
                log(f"[{cid}] core->client {len(buf)}B: {buf[:800]!r}")
                seen += len(buf)
            sock.sendall(buf)
    except Exception:
        pass
    finally:
        try:
            sock.shutdown(socket.SHUT_WR)
        except Exception:
            pass
        log(f"[{cid}] up->down closed")


def pipe_out(sock, child_stdin, cid):
    seen = 0
    try:
        while True:
            buf = sock.recv(CHUNK)
            if not buf:
                break
            if LOG_PAYLOAD and seen < 800:
                log(f"[{cid}] client->core {len(buf)}B: {buf[:800]!r}")
                seen += len(buf)
            child_stdin.write(buf)
            child_stdin.flush()
    except Exception:
        pass
    finally:
        try:
            child_stdin.close()
        except Exception:
            pass
        log(f"[{cid}] down->up closed")


def handle(sock, cid):
    try:
        proc = subprocess.Popen(
            [HC, "connect"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            bufsize=0,
            creationflags=0x08000000,  # CREATE_NO_WINDOW: bridge runs under pythonw, so hc.exe would get its own console window
        )
    except Exception:
        log(f"[{cid}] spawn failed:\n{traceback.format_exc()}")
        sock.close()
        return
    log(f"[{cid}] spawned hc connect pid={proc.pid}")
    t1 = threading.Thread(target=pipe_in, args=(proc.stdout, sock, cid), daemon=True)
    t2 = threading.Thread(target=pipe_out, args=(sock, proc.stdin, cid), daemon=True)
    t1.start()
    t2.start()
    t1.join()
    t2.join()
    try:
        proc.wait(timeout=5)
    except Exception:
        proc.kill()
    try:
        sock.close()
    except Exception:
        pass
    log(f"[{cid}] done exit={proc.returncode}")


def main():
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    # SO_REUSEADDR on Windows lets a second process steal the port; a duplicate
    # bridge must fail loudly instead, so the supervisor keeps just one.
    if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
    else:
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        srv.bind((HOST, PORT))
    except OSError as exc:
        log(f"bind {HOST}:{PORT} failed: {exc}")
        sys.exit(1)
    srv.listen(32)
    log(f"listening on {HOST}:{PORT}")
    cid = 0
    while True:
        try:
            conn, addr = srv.accept()
        except Exception:
            log(f"accept failed:\n{traceback.format_exc()}")
            time.sleep(1)
            continue
        cid += 1
        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        log(f"[{cid}] accepted from {addr}")
        threading.Thread(target=handle, args=(conn, cid), daemon=True).start()


if __name__ == "__main__":
    main()
