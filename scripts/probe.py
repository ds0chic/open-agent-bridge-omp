import hashlib, os, socket, subprocess, tempfile, time, pathlib
b=pathlib.Path("backend/target/debug").resolve(); srv=b/"oab-server.exe"
sha=hashlib.sha256(srv.read_bytes()).hexdigest()
def env(d):
    e=dict(os.environ); e.update(HOME=d,USERPROFILE=d,LOCALAPPDATA=d,APPDATA=d,AGENT_BRIDGE_STATE_DIR=d+"/state",OAB_NO_TAILSCALE="true"); return e
def args(d,verb,p): return [str(b/"oab.exe"),verb,"--port",str(p),"--db",d+"/x.sqlite","--profile","probe"]+([] if verb=="down" else ["--binary",str(srv),"--sha256",sha])
def port():
    s=socket.socket(); s.bind(("127.0.0.1",0)); p=s.getsockname()[1]; s.close(); return p
for mode in ("file","pipe","powershell"):
    d=tempfile.mkdtemp(); p=port(); t=time.monotonic(); e=env(d)
    since=lambda: f"{time.monotonic()-t:.1f}s"
    cmd=args(d,"up",p)
    if mode=="powershell":
        cmd=["pwsh","-NoProfile","-Command","$x = & "+" ".join("'"+a+"'" for a in cmd)+"; \"captured: $x\""]
    out=open(d+"/o","w+b") if mode=="file" else subprocess.PIPE
    x=subprocess.Popen(cmd,env=e,stdin=subprocess.DEVNULL,stdout=out,stderr=subprocess.STDOUT)
    try: print(mode,"process exit",x.wait(40),"after",since(),flush=True)
    except subprocess.TimeoutExpired: print(mode,"PROCESS STILL RUNNING after",since(),flush=True)
    if mode=="file": out.seek(0); print(out.read()[-600:],flush=True)
    else:
        try: print(mode,"EOF",x.communicate(timeout=20)[0][-600:],since(),flush=True)
        except subprocess.TimeoutExpired: print(mode,"PIPE STILL OPEN at",since(),flush=True)
    r=subprocess.run(args(d,"down",p),env=e,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=60); print(mode,"down exit",r.returncode,since(),flush=True)
    if mode!="file":
        try: x.communicate(timeout=10); print(mode,"pipe closed after the Hub stopped",since(),flush=True)
        except subprocess.TimeoutExpired: print(mode,"still open after down",flush=True)
