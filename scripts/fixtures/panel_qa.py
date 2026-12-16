"""Owned-window, hosted-only render/reconnect acceptance."""
import ctypes
import hashlib
from ctypes import wintypes as w
import json
import os
from pathlib import Path
import shutil
import subprocess
import time


def stage(repo):
    source = repo / "frontend/src"
    f = source / "main.rs"
    s = f.read_text(encoding="utf-8")
    replacements = {
        "mod refresh;":"mod refresh;\nmod panel_qa;",
        "    eframe::run_native(":'    eprintln!("panel-qa-stage: run-native");\n    eframe::run_native(',
        'Box::new(move |cc| {':'Box::new(move |cc| {\n            eprintln!("panel-qa-stage: viewport-ready");',

        "self.state.ws_connected = connected;":"self.state.ws_connected = connected;\n                        panel_qa::connection(connected);",
        "        ui::render_app(":"        panel_qa::before_frame(&mut self.state, &self.action_tx);\n        ui::render_app(",
        "        self.toasts.show(&ctx);":"        self.toasts.show(&ctx);\n        panel_qa::after_frame(&self.state, &ctx);",
    }
    if os.environ.get("OAB_PANEL_QA_ISOLATED") == "1":
        # The disposable artifact must never default to the installed Hub.
        replacements["let args = parse_args();"] = """let args = parse_args();
    let port: u16 = std::env::var("OAB_PANEL_QA_PORT")?.parse()?;
    anyhow::ensure!(port >= 1024 && port != 4999
        && args.backend_url == format!("http://127.0.0.1:{port}")
        && args.identity.starts_with("qa-")
        && std::env::var_os("OAB_PANEL_QA_DIR").is_some()
        && std::env::var_os("OAB_PANEL_QA_CONVERSATION").is_some(),
        "disposable loopback QA only");"""
        replacements["UiAction::SwitchBackend(url) => {"] = """UiAction::SwitchBackend(url) => {
                            if url != client.base_url() { continue; }"""
        replacements['.with_title("Open Agent Bridge V2")'] = (
            '.with_title("OAB - Temporary QA").with_active(false)')
    for old, new in replacements.items():
        assert s.count(old)==1, old
        s=s.replace(old,new)
    f.write_text(s,encoding="utf-8")
    f=source / "ui/conversations.rs"
    s=f.read_text(encoding="utf-8")
    old="CommonMarkViewer::new().show(ui, md_cache, &m.content);"
    assert s.count(old)==1
    s=s.replace(old,'''let before = ui.cursor().min;
                            CommonMarkViewer::new().show(ui, md_cache, &m.content);
                            crate::panel_qa::painted(&m.conversation_id, &m.content, ui.clip_rect().contains(before));''')
    f.write_text(s,encoding="utf-8")
    shutil.copyfile(Path(__file__).with_suffix(".rs"),source/"panel_qa.rs")


class Panel:
    def __init__(self, stack, root, binary, env, base, identity, conversation, stop_owned):
        user=ctypes.WinDLL("user32",use_last_error=True)
        user.OpenInputDesktop.argtypes=[w.DWORD,w.BOOL,w.DWORD]
        user.OpenInputDesktop.restype=w.HANDLE
        user.CloseDesktop.argtypes=[w.HANDLE]
        user.CloseDesktop.restype=w.BOOL
        desktop=user.OpenInputDesktop(0,False,1)  # read-only desktop capability query
        if not desktop:
            raise AssertionError("PANEL_UNAVAILABLE: no accessible interactive input desktop")
        user.CloseDesktop(desktop)
        self.user=user
        self.dir=root/"owned-panel-frames"
        self.dir.mkdir()
        self.conversation=conversation
        self.stderr_path=root/"panel.stderr"
        stderr=stack.enter_context(self.stderr_path.open("wb"))
        profile=root/"isolated-panel-profile"
        profile.mkdir()
        self.child=subprocess.Popen([str(binary),"--backend-url",base,"--identity",identity,"--view","workspace"],
            env={**env,"USERPROFILE":str(profile),"HOME":str(profile),"APPDATA":str(profile),
                 "OAB_PANEL_QA_DIR":str(self.dir),"OAB_PANEL_QA_CONVERSATION":conversation},
            cwd=root, stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=stderr)
        stack.callback(stop_owned,self.child)
        self.hwnd=None
        self.before_image=None
        self.saw_owned_visible_window=False

    def window(self):
        cb=ctypes.WINFUNCTYPE(w.BOOL,w.HWND,w.LPARAM)
        self.user.EnumWindows.argtypes=[cb,w.LPARAM]
        self.user.GetWindowThreadProcessId.argtypes=[w.HWND,ctypes.POINTER(w.DWORD)]
        self.user.IsWindowVisible.argtypes=[w.HWND]
        visible=[]
        @cb
        def collect(hwnd,_):
            pid=w.DWORD()
            self.user.GetWindowThreadProcessId(hwnd,ctypes.byref(pid))
            if pid.value==self.child.pid and self.user.IsWindowVisible(hwnd):
                visible.append(hwnd)
            return True
        self.user.EnumWindows(collect,0)
        return self.hwnd if self.hwnd in visible else next(iter(visible),None)

    def rendered(self, phase):
        record_path=self.dir/f"{phase}.json"
        end=time.monotonic()+25
        while time.monotonic()<end and self.child.poll() is None:
            window=self.window()
            self.saw_owned_visible_window |= bool(window)
            if window and record_path.is_file():
                record=json.loads(record_path.read_bytes())
                assert record["pid"]==self.child.pid and record["conversationId"]==self.conversation
                assert record["phase"]==phase and record["draftPreserved"]
                bitmap = (self.dir/f"{phase}.bmp").read_bytes()
                assert bitmap[:2]==b"BM" and len(bitmap)>1024
                digest=hashlib.sha256(bitmap).hexdigest()
                if phase=="before":
                    self.before_image=digest
                else:
                    assert self.before_image and digest!=self.before_image, "panel renderer readback did not change"
                assert self.hwnd is None or self.hwnd==window, "panel HWND changed"
                self.hwnd=window
                print(f"panel-qa: {phase} actual rendered frame from owned panel pid={self.child.pid}, image_sha256={digest}",flush=True)
                return
            time.sleep(.2)
        with self.stderr_path.open("rb") as log:
            log.seek(0,2)
            size=log.tell()
            log.seek(max(0,size-4096))
            tail=log.read(4096).decode(errors="replace").lower()
        tags={ "before-renderer":"panel-qa-stage: run-native",
               "renderer-created":"panel-qa-stage: viewport-ready",
               "graphics-context":"glutin", "opengl":"opengl", "wgl":"wgl",
               "pixel-format":"pixel format", "video-driver":"driver",
               "native-window":"window creation", "panic":"panicked at",
               "access-denied":"access is denied" }
        categories=[code for code, literal in tags.items() if literal in tail]
        print(f"panel-qa diagnostic phase={phase} child_rc={self.child.poll()} "
              f"owned_visible_seen={self.saw_owned_visible_window} stderr_bytes={size} "
              f"categories={','.join(categories) or 'unclassified'}",flush=True)
        raise AssertionError(f"PANEL_UNAVAILABLE or reconnect failure: no owned visible window with {phase} render evidence")


if __name__=="__main__":
    if os.name!="nt" or os.environ.get("GITHUB_ACTIONS")!="true":
        raise SystemExit("Hosted Windows QA only")
    stage(Path(__file__).resolve().parents[2])
