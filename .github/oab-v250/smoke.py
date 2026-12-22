"""Test both package layouts; only on a temporary GitHub-hosted Windows runner."""
import json, os, socket, struct, subprocess, tempfile, time, uuid
import urllib.error, urllib.request
from pathlib import Path
from notices import VERSION,must,sha

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args):return None
def check(folder, with_panel):
    with tempfile.TemporaryDirectory() as tmp:
        temp=Path(tmp); profile='qa-'+uuid.uuid4().hex[:16]; state=temp/'state';state.mkdir()
        exe=folder/'bin'/'oab-server.exe'; digest=sha(exe.read_bytes()); client=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
        env={k:v for k,v in os.environ.items() if not(k.startswith(('OAB_','AGENT_BRIDGE_')) or k.upper().endswith('_PROXY'))}
        env.update(AGENT_BRIDGE_STATE_DIR=str(state),OAB_PROFILE=profile,NO_PROXY='127.0.0.1,localhost')
        for n in ('oab','open-agent-bridge','oab-server'):
            ver=subprocess.check_output([folder/'bin'/(n+'.exe'),'--version'],env=env,cwd=temp,text=True,timeout=15)
            must(ver.strip().split()[-1]==VERSION,'wrong native '+n+' version')
        with socket.socket() as sock:
            sock.bind(('127.0.0.1',0));port=sock.getsockname()[1]
        must(port>1024 and port!=4999,'not a fixture port')
        url=f'http://127.0.0.1:{port}';db=temp/'probe.sqlite'
        opts=['--profile',profile,'--host','127.0.0.1','--port',str(port),'--db',str(db),'--isolated-root',str(state),'--no-tailscale','--headless']
        probe=json.loads(subprocess.check_output([exe,*opts,'--check-config'],cwd=temp,env=env,timeout=20))
        must(probe['version']==VERSION and probe['profile']==profile and probe['port']==port and probe['sha256']==digest,'check config')
        with subprocess.Popen([exe,*opts],cwd=temp,env=env,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL) as hub:
            try:
                end=time.monotonic()+40
                while True:
                    must(hub.poll() is None,'own Hub exited before health')
                    try:
                        req=urllib.request.Request(url+'/health',headers={'X-OAB-Profile':profile})
                        with client.open(req,timeout=2) as res:data=json.load(res)
                        break
                    except (urllib.error.URLError, TimeoutError, ConnectionError):
                        if time.monotonic()>end:raise
                        time.sleep(.15)
                h=data['hub']
                must(data['status']=='ok' and data['product']=='open-agent-bridge' and h['profile']==profile and
                     h['port']==port and h['pid']==hub.pid and h['sha256']==digest and h['databaseId']==probe['databaseId'] and
                     data['httpMcpEndpoint']==url+'/mcp' and db.is_file(),'wrong live Hub identity')
                for name in ('oab.exe','open-agent-bridge.exe'):
                    status=json.loads(subprocess.check_output(
                        [folder/'bin'/name,'status','--profile',profile,'--backend-url',url,'--identity','fixture','--json'],
                        env=env,cwd=temp,timeout=20))
                    must(status['hubSha256']==digest and status['httpMcpEndpoint']==url+'/mcp'
                         and status['version']==VERSION and status['identity']=='fixture','wrong extracted '+name+' status')
                if with_panel:
                    args=[folder/'bin'/'oab-panel.exe','--profile',profile,'--identity','fixture','--backend-url',url]
                    sc=json.loads(subprocess.check_output([*args,'--self-check'],env=env,cwd=temp,timeout=45))
                    must(sc['ok'] and sc['profile']==profile and sc['hubSha256']==digest and sc['httpMcpEndpoint']==url+'/mcp'
                         and sc['sessionsCount']==0,'wrong panel self-check')
                    bmp=temp/'rune-frame.bmp'
                    subprocess.run([*args,'--screenshot-out',str(bmp)],env=env,cwd=temp,timeout=60,check=True)
                    b=bmp.read_bytes();w,h=struct.unpack_from('<ii',b,18)
                    must(b[:2]==b'BM' and w>0 and h<0 and struct.unpack_from('<H',b,28)[0]==32
                         and len(b)==54+w*(-h)*4 and len(set(b[54::4]))>4,'no real varied Rune framebuffer')
                print(f'{folder.name} native health: matched actual child PID, isolated DB, endpoint and package hash; panel={with_panel}',flush=True)
            finally:
                if hub.poll() is None:hub.terminate()
                try:hub.wait(timeout=8)
                except subprocess.TimeoutExpired:hub.kill();hub.wait(timeout=8)
