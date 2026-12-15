"""Hosted genuine OMP boundary; only its local model provider is synthetic."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
import json
from pathlib import Path
import queue
import shutil
import subprocess
import threading
import time
import uuid

SHA256 = "691bdc9e554988fdaa74b6337c2f3d7873742452505c7c18a799e71667b3f4a3"
MODEL = "fixture-model"


class Model(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        size = int(self.headers.get("Content-Length", "0"))
        if self.path != "/v1/chat/completions" or not 0 < size <= 524288:
            return self.send_error(400)
        request = json.loads(self.rfile.read(size))
        if request.get("model") != MODEL or request.get("stream") is not True:
            return self.send_error(400)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        for delta, why in (({"role":"assistant","content":"fixture reply"},None), ({}, "stop")):
            frame = {"id":"chatcmpl-fixture","object":"chat.completion.chunk","created":1,"model":MODEL,
                     "choices":[{"index":0,"delta":delta,"finish_reason":why}]}
            self.wfile.write(("data: "+json.dumps(frame)+"\n\n").encode())
        self.wfile.write(b"data: [DONE]\n\n")


class Omp:
    def __init__(self, stack, root, executable, oab, env, identity, base, stop_owned):
        assert hashlib.sha256(executable.read_bytes()).hexdigest() == SHA256, "wrong native OMP digest"
        profile, project, home = (root / name for name in ("omp-profile", "omp-project", "omp-home"))
        project.mkdir()
        home.mkdir()
        extension = profile / "extensions" / "open-agent-bridge.ts"
        extension.parent.mkdir(parents=True)
        shutil.copy2(Path(__file__).resolve().parents[2] / "connectors/omp/agent-bridge.ts", extension)
        provider = ThreadingHTTPServer(("127.0.0.1", 0), Model)
        threading.Thread(target=provider.serve_forever, daemon=True).start()
        stack.callback(provider.server_close)
        stack.callback(provider.shutdown)
        port = provider.server_address[1]
        (profile / "models.yml").write_text(
            f"providers:\n  fixture:\n    baseUrl: http://127.0.0.1:{port}/v1\n"
            f"    auth: none\n    api: openai-completions\n    models:\n      - id: {MODEL}\n"
            "        name: Fixture\n        contextWindow: 32768\n        maxTokens: 4096\n", encoding="utf-8")
        (profile / "mcp.json").write_text(json.dumps({"mcpServers":{"open-agent-bridge":{
            "command":str(oab),"cwd":str(project),"enabled":False,"disabled":True,
            "args":["mcp","start","--identity",identity,"--project",str(project),"--backend-url",base,"--no-auto-start"],
            "env":{"OAB_OMP_PARENT_OWNER":str(oab)}}}}),encoding="utf-8")
        allow = {"systemroot","windir","comspec","pathext","path","temp","tmp","localappdata",
                 "xdg_runtime_dir","agent_bridge_state_dir","oab_db","oab_no_tailscale"}
        child_env = {k:v for k,v in env.items() if k.lower() in allow}
        child_env.update(HOME=str(home),USERPROFILE=str(home),APPDATA=str(home),
                         PI_CODING_AGENT_DIR=str(profile),PI_NO_TITLE="1")
        stderr = stack.enter_context((root / "omp.stderr").open("wb"))
        self.child = subprocess.Popen([str(executable),"--mode","rpc","--no-tools","--no-extensions",
            "--trusted-extension",str(extension),"--model",f"fixture/{MODEL}"],cwd=project,env=child_env,
            encoding="utf-8",stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=stderr)
        child = self.child
        def finish():
            child.stdin.close()
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                stop_owned(child)
        stack.callback(finish)
        self.frames = queue.Queue(maxsize=1024)
        self.identity = identity
        self.sid = self.aid = None
        def drain():
            try:
                for line in child.stdout:
                    self.frames.put(json.loads(line),timeout=3)
            except (ValueError, queue.Full):
                pass
            try:
                self.frames.put(None,timeout=3)
            except queue.Full:
                pass
        threading.Thread(target=drain,daemon=True).start()

    def receive(self, predicate, stage):
        end = time.monotonic()+15
        while time.monotonic()<end:
            try:
                frame = self.frames.get(timeout=max(.01,end-time.monotonic()))
            except queue.Empty:
                break
            assert isinstance(frame,dict), f"genuine OMP RPC closed at {stage}"
            if predicate(frame):
                return frame
        raise AssertionError(f"genuine OMP timeout at {stage}")

    def rpc(self, command):
        idx = uuid.uuid4().hex
        self.child.stdin.write(json.dumps({"id":idx,"type":command})+"\n")
        self.child.stdin.flush()
        frame = self.receive(lambda f:f.get("type")=="response" and f.get("id")==idx, command)
        assert frame.get("success") is True, f"genuine OMP refused {command}"
        return frame["data"]

    def route(self, http, first):
        if first:
            self.receive(lambda f:f.get("type")=="ready","ready")
        sid = self.rpc("get_state")["sessionId"]
        assert sid and (first or sid==self.sid), "native OMP SID changed"
        self.sid = sid
        end=time.monotonic()+25
        while time.monotonic()<end:
            rows = http(f"/agents?identity={self.identity}&transport=ws")
            assert isinstance(rows, list), "Hub agents response is not an array"
            for reg in rows:
                assert isinstance(reg, dict) and isinstance(reg.get("agentId"), str), "expected flattened agent row"
                if (reg.get("healthy") is True and reg.get("wsConnected") is True and reg.get("pid")==self.child.pid
                    and reg.get("identity")==self.identity and reg.get("session",{}).get("id")==sid
                    and reg["session"].get("client")=="omp"):
                    assert first or self.aid==reg["agentId"], "native OMP agent ID changed"
                    self.aid=reg["agentId"]
                    return
            time.sleep(.2)
        raise AssertionError("no native WS route for genuine OMP pid/SID")

    def deliver(self, http, markers):
        msg=http("/channel/messages",{"identity":self.identity,"fromAgentId":"omp-native-fixture",
            "toAgentId":self.aid,"content":markers[-1],"expectsResponse":False,
            "meta":{"targetSessionId":self.sid}})
        conv=msg["conversationId"]
        end=time.monotonic()+25
        while time.monotonic()<end:
            snap=http(f"/channel/conversations/{conv}?identity={self.identity}")
            receipts=[a for a in snap["acknowledgements"] if a["messageId"]==msg["messageId"]
                      and a["state"]=="displayed_to_client" and a["actorId"]==self.aid and a.get("attemptCount")==1]
            if receipts and self.rpc("get_state").get("isSettled") is True:
                rows=[m for m in self.rpc("get_messages")["messages"] if m.get("customType")=="open-agent-bridge"]
                if all(sum(marker in json.dumps(m) for m in rows)==1 for marker in markers):
                    assert len(receipts)==1 and sum(m["messageId"]==msg["messageId"] for m in snap["messages"])==1
                    assert self.child.poll() is None
                    return
            time.sleep(.2)
        raise AssertionError("genuine OMP terminal receipt and unique settled transcript entry not both proven")
