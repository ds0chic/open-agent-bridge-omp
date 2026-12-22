"""Synthetic loopback provider; real OMP 19.6.0 RPC hosts and native transcripts."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import queue
import re
import select
import socket
from socketserver import BaseRequestHandler, TCPServer
import subprocess
import sys
import threading
import time
import uuid

from v4_checks import CheckFailed, expect, require, until

MODEL = "oab-e2e-v4"
# session_start to hello_ok, not process launch. The host shares this time: on a
# slow runner one session often needs 100-250 ms, so the target binds the faster of
# the two. Real extra work slows both; a lost handshake costs one session 4000 ms.
STARTUP_MS = 100
STARTUP_CEILING_MS = 2000
# No ambient accounts, MCP discovery, projects, daemon or telemetry. The trusted
# extension is loaded from the actual project path written by 'oab setup omp'.
DISABLED = """abliteration agent-plugins agents agents-md aiand aimlapi alibaba-coding-plan
alibaba-token-plan amazon-bedrock anthropic anthropic-long-lived antigravity-cli apple
arkanecloud azure baseten bedrock-mantle bifrost cerebras charm-hyper chutes claude
claude-md claude-plugins cline-pass cloudflare-ai-gateway cloudflare-workers-ai codex
commandcode coralbricks coralbricks-subscription coreweave cursor custom-context deepinfra
deepseek devin devin-cli devin-windsurf exa factory-droid firepass fireworks
github-copilot gitlab-duo gitlab-duo-agent gmi-cloud google google-ai-ultra google-vertex
groq helmcode huggingface inception kagi kilo kimi-code kimi-code-global kiro liquid
litellm llama.cpp lm-studio local mcp-json meta minimax minimax-cn minimax-code
minimax-code-cn mistral modal modular moonshot muse-code nace nanogpt novita nvidia ollama
ollama-cloud omp-managed omp-plugins openai openai-codex openai-codex-device opencode
opencode-go opencode-zen openrouter otari parallel perplexity qianfan qwen-portal
refuseless sakana sambanova scaleway siliconflow siliconflow-cn singularityapi-dev
singularityapi-tech skillshare snowflake ssh-config ssh-json stencil stepfun synthetic
tavily together typesafe umans venice vercel-ai-gateway verda vllm wafer-serverless web
xai xai-oauth xiaomi xiaomi-token-plan-ams xiaomi-token-plan-cn xiaomi-token-plan-sgp
yolo-auto zai zai-coding-plan zenmux zhipu-coding-plan""".split()


def fixture_home(base, home):
    env = dict(base)
    for key, folder in {"HOME": home, "USERPROFILE": home, "TEMP": home / "tmp", "TMP": home / "tmp",
                        "APPDATA": home / "Roaming", "LOCALAPPDATA": home / "Local"}.items():
        folder.mkdir(exist_ok=True, parents=True)
        env[key] = str(folder)
    return env


def bind(server):
    server.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
    server.socket.bind(server.server_address)
    server.server_address = server.socket.getsockname()
    server.server_name, server.server_port = server.server_address


def serve(stack, server):
    worker = threading.Thread(target=server.serve_forever, args=(0.1,), daemon=True)
    worker.start()
    def stop():
        server.shutdown()
        server.server_close()
        worker.join(timeout=2)
        require(not worker.is_alive(), f"{type(server).__name__} fixture did not stop")
        server.verify()
    stack.callback(stop)
    return server


class Fixture:
    server_bind = bind
    rejected = None  # why, once any unexpected traffic was seen

    def verify(self):
        require(not self.rejected, f"unexpected traffic at the {type(self).__name__} fixture: {self.rejected}")


class Block(BaseRequestHandler):
    def handle(self):
        # No forwarding: a single connection is a test failure. Name only the host.
        self.server.rejected = "a process used the network proxy"
        self.request.settimeout(2)
        target = re.match(rb"([A-Z]+) (?:\w+://)?([\w.:\[\]-]+)", self.request.recv(2048))
        if target:
            self.server.rejected += f" for {target[1].decode()} {target[2].decode()}"


class Proxy(Fixture, TCPServer):
    def handle_error(self, *_):
        pass  # the connection itself was already recorded


class SyntheticModel(Fixture, ThreadingHTTPServer):
    allow_reuse_address = False

    def __init__(self, foreign_markers):
        super().__init__(("127.0.0.1", 0), Completion)
        self.foreign = foreign_markers
        self.marker = "hold-" + uuid.uuid4().hex
        self.busy = threading.Event()
        self.release = threading.Event()
        self.lock = threading.Lock()
        self.requests = 0

    def handle_error(self, *_):
        error = sys.exc_info()[1]
        self.rejected = str(error) if isinstance(error, CheckFailed) else type(error).__name__


def text_of(content):
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "\n".join(x["text"] for x in content if isinstance(x, dict)
                         and x.get("type") == "text" and isinstance(x.get("text"), str))
    return ""


class Completion(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def send_error(self, code, *_):
        self.server.rejected = f"request refused with HTTP {int(code)}"
        super().send_error(code)

    def do_POST(self):
        model = self.server
        self.connection.settimeout(4)
        size = int(self.headers.get("Content-Length", "0"))
        require(0 < size <= 524288, f"model request of {size} bytes")
        expect("model request", {"path": self.path, "peer": self.client_address[0], "host": self.headers.get("Host")},
               {"path": "/v1/chat/completions", "peer": "127.0.0.1", "host": f"127.0.0.1:{model.server_port}"})
        require(self.headers.get("Authorization", "") in ("", "Bearer none", "Bearer no-key", "Bearer dummy"),
                "model request carries a real credential")
        body = json.loads(self.rfile.read(size))
        messages = body["messages"]
        expect("model request", body, {"model": MODEL, "stream": True})
        require(isinstance(messages, list) and messages, "model request without messages")
        require(all(marker not in json.dumps(body) for marker in model.foreign),
                "the other session's message reached this session's model")
        hold = False
        with model.lock:
            model.requests += 1
            require(model.requests <= 32, "synthetic model budget exceeded")
            if not model.busy.is_set() and any(
                m.get("role") in ("user", "developer") and model.marker in text_of(m.get("content"))
                for m in messages
            ):
                model.busy.set()
                hold = True
        # The busy turn is a real outstanding inference request. Never infer
        # prompt consumption from an ACK or use a generated answer as proof.
        if hold:
            deadline = time.monotonic() + 100
            while not model.release.wait(0.1):
                require(time.monotonic() < deadline, "held model turn timed out")
                ready, _, broken = select.select([self.connection], [], [self.connection], 0)
                require(not ready and not broken, "busy turn disconnected before release")
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        for delta, finish in (({"role": "assistant", "content": "fixture complete"}, None), ({}, "stop")):
            chunk = {"id": "chatcmpl-v4", "model": MODEL, "created": 1,
                     "object": "chat.completion.chunk",
                     "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}
            self.wfile.write(("data: " + json.dumps(chunk) + "\n\n").encode())
        self.wfile.write(b"data: [DONE]\n\n")
        self.wfile.flush()


class Rpc:
    """A line-delimited JSON host: `oab mcp start`, or OMP with its startup trace."""

    def __init__(self, stack, name, argv, env, cwd, omp=False):
        self.name, self.omp = name, omp
        self.frames = queue.Queue(maxsize=2048)
        self.failed = None
        self.process = subprocess.Popen(argv, env=env, cwd=cwd, stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, stderr=subprocess.PIPE if omp else subprocess.DEVNULL)
        if omp:
            self.startup_ms = None
            self.trace = threading.Event()
            self.stderr_reader = threading.Thread(target=self.trace_startup, daemon=True)
            self.stderr_reader.start()
        self.reader = threading.Thread(target=self.drain, daemon=True)
        self.reader.start()
        stack.callback(self.close)
        if omp:
            self.receive("ready", lambda row: row.get("type") == "ready")

    def trace_startup(self):
        # Drain continuously, never buffer or echo arbitrary diagnostics.
        fragmented = False
        try:
            while line := self.process.stderr.readline(4096):
                if fragmented or not line.endswith(b"\n"):
                    fragmented = not line.endswith(b"\n")
                    continue
                match = re.fullmatch(rb"OAB_V4_OMP_REGISTER_MS=([0-9]{1,9})\r?\n", line)
                if match:
                    if self.startup_ms is not None:
                        self.failed = "a second extension startup timing"
                        continue
                    self.startup_ms = int(match[1])
                    self.trace.set()
        except OSError:
            self.failed = "stderr could not be read"

    def verify(self):
        require(not self.failed, f"{self.name}: {self.failed}")

    def verify_startup(self):
        require(self.trace.wait(2), f"{self.name}: no extension startup timing")
        self.verify()
        require(0 <= self.startup_ms < STARTUP_CEILING_MS, f"{self.name}: session_start to hello_ok took "
                f"{self.startup_ms} ms; the ceiling is {STARTUP_CEILING_MS} ms")

    def drain(self):
        ready, notices = not self.omp, 0
        try:
            for line in self.process.stdout:
                if self.failed:
                    continue
                try:
                    row = json.loads(line)
                except ValueError:
                    notices += 1
                    if not ready and notices <= 8 and len(line) <= 2048:
                        continue
                    self.failed = "a line on stdout is not JSON"
                    continue
                if not isinstance(row, dict) or row.get("type") == "tool_execution_start":
                    self.failed = "it started a tool or sent something other than an object"
                    continue
                ready |= row.get("type") == "ready"
                self.frames.put_nowait(row)
        except queue.Full:
            self.failed = "more than 2048 unread frames"
        except OSError:
            self.failed = "stdout could not be read"

    def receive(self, what, match):
        deadline = time.monotonic() + 35
        while time.monotonic() < deadline:
            self.verify()
            require(self.process.poll() is None, f"{self.name} exited with code {self.process.returncode} before {what}")
            try:
                row = self.frames.get(timeout=0.2)
            except queue.Empty:
                continue
            if match(row):
                return row
        raise CheckFailed(f"{self.name} did not answer {what} within 35 s")

    def write(self, row):
        self.process.stdin.write(json.dumps(row).encode() + b"\n")
        self.process.stdin.flush()

    def mcp(self, method, params=None):
        key = uuid.uuid4().hex
        self.write({"jsonrpc": "2.0", "id": key, "method": method, "params": params or {}})
        row = self.receive(method, lambda item: item.get("id") == key)
        require("error" not in row and not row["result"].get("isError"), f"{self.name}: {method} returned an error")
        return row["result"]

    def begin(self, command, **extra):
        key = uuid.uuid4().hex
        self.write({"id": key, "type": command, **extra})
        return command, key

    def finish(self, request):
        command, key = request
        row = self.receive(command, lambda item: item.get("type") == "response" and item.get("id") == key)
        expect(f"{self.name}: answer to {command}", row, {"command": command, "success": True})
        return row.get("data")

    def call(self, command):
        return self.finish(self.begin(command))

    def close(self):
        self.process.stdin.close()
        try:
            code = self.process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            raise CheckFailed(f"{self.name} did not exit within 15 s of its input closing") from None
        require(code == 0, f"{self.name} exited with code {code} after its input closed")
        self.reader.join(3)
        require(not self.reader.is_alive(), f"{self.name}: stdout is still open after exit")
        if self.omp:
            self.stderr_reader.join(3)
            require(not self.stderr_reader.is_alive(), f"{self.name}: stderr is still open after exit")
            self.process.stderr.close()
            self.verify_startup()
        self.process.stdout.close()
        self.verify()


def check_startup(samples):
    require(min(samples) < STARTUP_MS, f"session_start to hello_ok took {' and '.join(map(str, samples))} ms; "
            f"at least one session must need less than {STARTUP_MS} ms")


def check_transcript(rows, own, foreign):
    """False only for an incomplete observation; contradictions are hard failures."""
    raw = json.dumps(rows)
    require(not any(m in raw for m in foreign), "cross-session native transcript")
    custom = [m for m in rows if m.get("role") == "custom" and m.get("customType") == "open-agent-bridge"]
    require(len(custom) <= len(own), f"extra native insertion: {len(custom)} entries for {len(own)} messages")
    seen = {}
    for record in own:
        marker = record["marker"]
        hits = [m for m in custom if marker in text_of(m.get("content"))]
        require(raw.count(marker) == len(hits) <= 1, "duplicate or misattributed native message: "
                f"{raw.count(marker)} occurrences, {len(hits)} bridge entries")
        if not hits:
            return False
        details = hits[0]["details"]
        require(details["oabDeliveryKey"] == record["mid"] + ":1",
                "native transcript key does not match the first attempt")
        require("oabAnchor" in details and len(details["oabOrigin"]) == 64, "native entry lacks its origin or anchor")
        seen[record["mid"]] = details
    require(len(custom) == len(own), "native entries not one-to-one")
    return seen or True


def write(path, body):
    path.write_text(json.dumps(body), encoding="utf-8")


class Omp:
    def __init__(self, stack, hub, slot, foreign):
        self.hub, self.slot, self.foreign = hub, slot, foreign
        self.name = f"OMP session {slot}"
        self.records, self.details = [], {}
        self.aid = None
        root = hub.root / ("slot-" + str(slot))
        profile, project, daemon = root / "profile", root / "project", root / "daemon"
        for folder in (profile, project, daemon):
            folder.mkdir(parents=True)
        self.model = serve(stack, SyntheticModel(foreign))
        env = fixture_home(hub.env, root / "home")
        env.update(PI_CODING_AGENT_DIR=str(profile), OMP_DAEMON_DIR=str(daemon),
                   PI_NO_TITLE="1", OMP_AUTH_ENCRYPT="false", OAB_TRACE_STARTUP="1",
                   PI_AI_CODEX_CLIENT_VERSION="0.172.0",  # OMP's own pin; unset, it asks npm for a newer one
                   NO_PROXY=f"127.0.0.1:{self.model.server_port}")
        write(profile / "models.yml", {"providers": {"fixture": {
            "baseUrl": f"http://127.0.0.1:{self.model.server_port}/v1", "auth": "none",
            "api": "openai-completions", "type": "vllm",
            "models": [{"id": MODEL, "name": "Synthetic", "contextWindow": 32768, "maxTokens": 4096}]}}})
        write(profile / "config.yml", {"auth": {"encrypt": False}, "startup": {"checkUpdate": False},
            "update": {"auto": False}, "marketplace": {"autoUpdate": "off"}, "usage": {"refreshInterval": "off"},
            "telemetry": {"otlpExportEnabled": False}, "models": {"offline": True}, "disabledProviders": DISABLED})
        hub.cli("setup", "omp", "--project", project, "--backend-url", hub.base)
        installed = project / ".omp"
        extension = installed / "extensions/open-agent-bridge.ts"
        require(extension.read_bytes() == hub.extension.read_bytes(), "setup installed a different extension")
        config = json.loads((installed / "mcp.json").read_text(encoding="utf-8"))["mcpServers"]["open-agent-bridge"]
        expect("mcp.json written by setup", config, {
            "type": "http", "url": hub.base + "/mcp", "enabled": False, "disabled": True,
            "headers": {"X-OAB-Profile": hub.profile}})
        require("command" not in config, "mcp.json written by setup starts a command")
        self.sid = str(uuid.uuid4())
        argv = [hub.omp, "--mode", "rpc", "--no-ui", "--tools", "read", "--no-extensions",
                "--trusted-extension", extension, "--no-rules", "--no-skills", "--no-lsp",
                "--no-context-files", "--no-prewalk", "--no-judge", "--no-spotlight", "--no-pty",
                "--offline", "--model", "fixture/" + MODEL, "--session-id", self.sid]
        with hub.audit:
            started = time.monotonic()
            self.rpc = Rpc(stack, self.name, argv, env, project, omp=True)
            stack.callback(self.model.release.set)
            self.pid = self.rpc.process.pid
            self.created = hub.owner.process(self.pid, hub.omp)
            self.state()
            self.ready_ms = round((time.monotonic() - started) * 1000)
            self.rpc.verify_startup()
        self.owned_starts = len(hub.audit.images)

    def state(self):
        self.hub.owner.process(self.pid, self.hub.omp, self.created)
        state = self.rpc.call("get_state")
        require(state["sessionId"] == self.sid, f"{self.name}: native session changed")
        return state

    def route(self, rows):
        hits = [r for r in rows if r.get("pid") == self.pid]
        if not hits:
            return False
        require(len(hits) == 1, f"{self.name} is registered {len(hits)} times")
        row, session = hits[0], hits[0]["session"]
        expect(f"registration of {self.name}",
               {"identity": row["identity"], "client": session["client"], "id": session["id"],
                "transport": session["transport"]["kind"], "agentId": row["agentId"]},
               {"identity": self.hub.identity, "client": "omp", "id": self.sid,
                "transport": "ws", "agentId": self.aid or row["agentId"]})
        require(row["agentId"], f"{self.name} has no agent id")
        self.aid = row["agentId"]
        return row.get("wsConnected") is True and row.get("healthy") is True

    def transcript(self):
        def ready():
            state = self.state()
            self.model.verify()
            observed = check_transcript(self.rpc.call("get_messages")["messages"], self.records, self.foreign)
            if not observed or state.get("isSettled") is not True:
                return False
            self.details = observed if self.records else {}
            return self.state().get("isSettled") is True
        until(ready, f"{self.name}: native transcript not complete and settled")
