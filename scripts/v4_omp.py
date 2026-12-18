"""Synthetic loopback provider; real OMP 19.6.0 RPC hosts and native transcripts."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import queue
import re
import select
import socket
from socketserver import BaseRequestHandler, TCPServer
import subprocess
import threading
import time
import uuid

from v4_owned import require, until

MODEL = "oab-e2e-v4"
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
        require(not worker.is_alive() and not server.rejected, "invalid fixture traffic")
    stack.callback(stop)
    return server


class Block(BaseRequestHandler):
    def handle(self):
        # No logging or forwarding: a single connection is a test failure.
        self.server.rejected = True


class Proxy(TCPServer):
    server_bind = bind
    rejected = False


class SyntheticModel(ThreadingHTTPServer):
    server_bind = bind
    allow_reuse_address = False
    rejected = False

    def __init__(self, foreign_markers):
        super().__init__(("127.0.0.1", 0), Completion)
        self.foreign = foreign_markers
        self.marker = "hold-" + uuid.uuid4().hex
        self.busy = threading.Event()
        self.release = threading.Event()
        self.lock = threading.Lock()
        self.requests = 0

    def handle_error(self, *_):
        self.rejected = True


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
        self.server.rejected = True
        super().send_error(code)

    def do_POST(self):
        model = self.server
        self.connection.settimeout(4)
        size = int(self.headers.get("Content-Length", "0"))
        require(0 < size <= 524288 and self.path == "/v1/chat/completions"
                and self.client_address[0] == "127.0.0.1"
                and self.headers.get("Host") == f"127.0.0.1:{model.server_port}"
                and self.headers.get("Authorization", "") in ("", "Bearer none", "Bearer no-key", "Bearer dummy"),
                "unexpected fixture request")
        body = json.loads(self.rfile.read(size))
        messages = body["messages"]
        require(body.get("model") == MODEL and body.get("stream") is True
                and isinstance(messages, list) and messages
                and all(marker not in json.dumps(body) for marker in model.foreign),
                "unexpected or cross-session provider body")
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
    def __init__(self, stack, argv, env, cwd, omp=False):
        self.frames = queue.Queue(maxsize=2048)
        self.failed = False
        self.omp = omp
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
            self.receive(lambda row: row.get("type") == "ready")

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
                        self.failed = True
                        continue
                    self.startup_ms = int(match[1])
                    self.trace.set()
        except OSError:
            self.failed = True

    def verify_startup(self):
        require(self.trace.wait(2) and not self.failed, "missing or duplicate extension startup timing")
        require(0 <= self.startup_ms < 100, f"OMP session_start to hello_ok: {self.startup_ms}ms; expected <100ms")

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
                    self.failed = True
                    continue
                if not isinstance(row, dict) or row.get("type") == "tool_execution_start":
                    self.failed = True
                    continue
                ready |= row.get("type") == "ready"
                self.frames.put_nowait(row)
        except (queue.Full, OSError):
            self.failed = True

    def receive(self, match):
        deadline = time.monotonic() + 35
        while time.monotonic() < deadline:
            require(not self.failed and self.process.poll() is None, "RPC stream failed")
            try:
                row = self.frames.get(timeout=0.2)
            except queue.Empty:
                continue
            if match(row):
                return row
        raise TimeoutError("missing RPC response")

    def write(self, row):
        self.process.stdin.write(json.dumps(row).encode() + b"\n")
        self.process.stdin.flush()

    def mcp(self, method, params=None):
        key = uuid.uuid4().hex
        self.write({"jsonrpc": "2.0", "id": key, "method": method, "params": params or {}})
        row = self.receive(lambda item: item.get("id") == key)
        require("error" not in row and not row["result"].get("isError"), "MCP request failed")
        return row["result"]

    def begin(self, command, **extra):
        key = uuid.uuid4().hex
        self.write({"id": key, "type": command, **extra})
        return command, key

    def finish(self, request):
        command, key = request
        row = self.receive(lambda item: item.get("type") == "response" and item.get("id") == key)
        require(row.get("command") == command and row.get("success") is True, "unsuccessful OMP RPC")
        return row.get("data")

    def call(self, command):
        return self.finish(self.begin(command))

    def close(self):
        self.process.stdin.close()
        require(self.process.wait(timeout=15) == 0, "RPC host did not exit cleanly")
        self.reader.join(3)
        if self.omp:
            self.stderr_reader.join(3)
            require(not self.stderr_reader.is_alive(), "OMP stderr reader still active")
            self.process.stderr.close()
            self.verify_startup()
        self.process.stdout.close()
        require(not self.reader.is_alive() and not self.failed, "invalid RPC stream on exit")


def check_transcript(rows, own, foreign):
    """False only for an incomplete observation; contradictions are hard failures."""
    raw = json.dumps(rows)
    require(not any(m in raw for m in foreign), "cross-session native transcript")
    custom = [m for m in rows if m.get("role") == "custom" and m.get("customType") == "open-agent-bridge"]
    require(len(custom) <= len(own), "extra native insertion")
    seen = {}
    for record in own:
        marker = record["marker"]
        hits = [m for m in custom if marker in text_of(m.get("content"))]
        require(raw.count(marker) == len(hits) <= 1, "duplicate or misattributed native message")
        if not hits:
            return False
        details = hits[0]["details"]
        require(details["oabDeliveryKey"] == record["mid"] + ":1"
                and "oabAnchor" in details and len(details["oabOrigin"]) == 64,
                "native transcript key does not match the first attempt")
        seen[record["mid"]] = details
    require(len(custom) == len(own), "native entries not one-to-one")
    return seen or True


def write(path, body):
    path.write_text(json.dumps(body), encoding="utf-8")


class Omp:
    def __init__(self, stack, hub, slot, foreign):
        self.hub, self.slot, self.foreign = hub, slot, foreign
        self.records, self.details = [], {}
        self.aid = None
        root = hub.root / ("slot-" + str(slot))
        profile, project = root / "profile", root / "project"
        profile.mkdir(parents=True)
        project.mkdir()
        self.model = serve(stack, SyntheticModel(foreign))
        env = fixture_home(hub.env, root / "home")
        daemon = root / "daemon"
        daemon.mkdir()
        env.update(PI_CODING_AGENT_DIR=str(profile), OMP_DAEMON_DIR=str(daemon),
                   PI_NO_TITLE="1", OMP_AUTH_ENCRYPT="false", OAB_TRACE_STARTUP="1",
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
        config = json.loads((installed / "mcp.json").read_text(encoding="utf-8"))["mcpServers"]["open-agent-bridge"]
        require(extension.read_bytes() == hub.extension.read_bytes()
                and config.get("type") == "http" and config.get("url") == hub.base + "/mcp"
                and config.get("enabled") is False and config.get("disabled") is True
                and config.get("headers") == {"X-OAB-Profile": hub.profile}
                and "command" not in config, "setup did not install the exact direct extension")
        self.sid = str(uuid.uuid4())
        argv = [hub.omp, "--mode", "rpc", "--no-ui", "--tools", "read", "--no-extensions",
                "--trusted-extension", extension, "--no-rules", "--no-skills", "--no-lsp",
                "--no-context-files", "--no-prewalk", "--no-judge", "--no-spotlight", "--no-pty",
                "--offline", "--model", "fixture/" + MODEL, "--session-id", self.sid]
        with hub.audit:
            started = time.monotonic()
            self.rpc = Rpc(stack, argv, env, project, omp=True)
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
        require(state["sessionId"] == self.sid, "native session changed")
        return state

    def route(self, rows):
        hits = [r for r in rows if r.get("pid") == self.pid]
        if not hits:
            return False
        row = hits[0]
        session = row["session"]
        require(len(hits) == 1 and row["identity"] == self.hub.identity and session["client"] == "omp"
                and session["id"] == self.sid and session["transport"]["kind"] == "ws"
                and row["agentId"] and self.aid in (None, row["agentId"]), "changed OMP owner or duplicate")
        self.aid = row["agentId"]
        return row.get("wsConnected") is True and row.get("healthy") is True

    def transcript(self):
        def ready():
            state = self.state()
            require(not self.model.rejected, "provider rejected unexpected traffic")
            observed = check_transcript(self.rpc.call("get_messages")["messages"], self.records, self.foreign)
            if not observed or state.get("isSettled") is not True:
                return False
            self.details = observed if self.records else {}
            return self.state().get("isSettled") is True
        until(ready, "native transcript not settled")
