// Windows native GitHub CI: matched A/B of the installed OMP extension, no prompts.
// Inputs: the two built bin/ + tracked connectors/ packages and their CI manifests.
// OMP 19.6.0 RPC ready is BEFORE extension startup. An ordinary get_state is processed
// AFTER session_start and exposes the native session ID and both tool surfaces.
// No outbound message, model call, real profile, device, auth or Tailscale is used.
import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { access, mkdir, mkdtemp, open, readFile, realpath, rm, writeFile } from 'node:fs/promises';
import { execFile, spawn } from 'node:child_process';
import { createConnection, createServer } from 'node:net';
import { arch, release, tmpdir } from 'node:os';
import { basename, dirname, isAbsolute, join, normalize, parse, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { performance } from 'node:perf_hooks';
import { setTimeout as sleep } from 'node:timers/promises';
import { parseArgs, promisify } from 'node:util';

const PINS = {
  A:'bb47b204e86b7620a51d6d5f862af84849b249e3',
  B:'1ea2e912f62d2246e7c282d390e2e4524ed36676',
};
const VERSIONS = {A:'2.0.2', B:'2.1.0'};
const OMP_PIN = '691bdc9e554988fdaa74b6337c2f3d7873742452505c7c18a799e71667b3f4a3';
const FILES = ['bin/oab.exe', 'bin/oab-server.exe', 'connectors/omp/agent-bridge.ts'];
const TOOL_NAMES = ['send','session_info','find_sessions','channel_inbox','reply']
  .map(x => 'mcp__open_agent_bridge_' + x);
const POLL_MS = 25;
const TIMEOUT_MS = 90_000; // Hosted verifier only, not the product's hook budget.
const ORACLE = fileURLToPath(new URL('./omp-process-proof.py',import.meta.url));
const EXEC = promisify(execFile);
const windows = process.platform === 'win32';
const stringFlags = ['a-root','b-root','a-manifest','b-manifest','omp',
  'output','warm-pairs','cold-pairs','fallback-samples'];
const parseFlags = () => parseArgs({options:{
  ...Object.fromEntries(stringFlags.map(x => [x,{type:'string'}])),
  smoke:{type:'boolean'}, 'generation-diagnostic':{type:'boolean'}, help:{type:'boolean'}, 'self-test':{type:'boolean'},
}, strict:true}).values;

function summary(xs) {
  const sorted = xs.slice().sort((a,b) => a-b);
  const pick = p => sorted[Math.max(0,Math.ceil(sorted.length*p)-1)] ?? null;
  const mid = Math.floor(sorted.length / 2);
  const median = sorted.length === 0 ? null : sorted.length%2 ? sorted[mid] : (sorted[mid-1]+sorted[mid])/2;
  const round = value => value === null ? null : Math.round(value*1000)/1000;
  return {n:sorted.length, p50Ms:round(median), p95Ms:round(pick(.95)), minMs:round(pick(0)), maxMs:round(pick(1))};
}
function count(value, fallback, min, max, name) {
  if (value === undefined) return fallback;
  assert(/^\d+$/.test(value), name + ' must be an integer');
  const n = +value;
  assert(n >= min && n <= max, name + ' outside ' + min + '..' + max);
  return n;
}
const samePath = (a,b) => normalize(resolve(a)).toLowerCase() === normalize(resolve(b)).toLowerCase();
const exactTs = value => typeof value === 'string' && /^[1-9]\d{0,19}$/.test(value) && BigInt(value) <= 0xffffffffffffffffn;
const textTail = (previous, next) => (previous + String(next)).slice(-8000);

async function hash(path) {
  const h = createHash('sha256');
  for await (const part of createReadStream(path)) h.update(part);
  return h.digest('hex');
}
async function stage(label, path, manifestPath) {
  const root = await realpath(path);
  const manifest = JSON.parse(await readFile(manifestPath,'utf8'));
  assert.equal(manifest.commit,PINS[label],label + ': wrong artifact commit');
  assert.equal(manifest.version,VERSIONS[label],label + ': wrong artifact version');
  const checks = {};
  for (const file of FILES) {
    const got = await realpath(join(root,file));
    assert(samePath(got,join(root,file)),label + ': redirected file: ' + file);
    const expected = manifest.files?.[file];
    assert(typeof expected === 'string' && /^[a-f0-9]{64}$/.test(expected),label + ': missing file digest: ' + file);
    assert.equal(await hash(got),expected,label + ': digest mismatch: ' + file);
    checks[file] = expected;
  }
  return {label, root, cli:join(root,FILES[0]), server:join(root,FILES[1]), sha:checks, version:manifest.version ?? null};
}

function makeEnv(folder,url,identity) {
  const system = process.env.SystemRoot;
  assert(system && isAbsolute(system),'SystemRoot unavailable');
  const home = join(folder,'home');
  const programFiles = process.env.ProgramFiles || join(parse(system).root,'Program Files');
  return {
    SystemRoot:system, WINDIR:system, SystemDrive:parse(system).root.slice(0,2),
    PATH:[join(system,'System32'),system,join(programFiles,'Git','cmd'),join(programFiles,'Git','bin')].join(';'),
    ComSpec:join(system,'System32','cmd.exe'), PATHEXT:'.COM;.EXE;.BAT;.CMD',
    COMPUTERNAME:'OAB-OMP-FIXTURE',
    HOME:home, USERPROFILE:home, APPDATA:join(home,'appdata'), LOCALAPPDATA:join(home,'local'),
    TEMP:folder, TMP:folder, TMPDIR:folder, XDG_RUNTIME_DIR:join(folder,'runtime'),
    XDG_CONFIG_HOME:join(home,'xdg-config'), XDG_DATA_HOME:join(home,'xdg-data'),
    XDG_CACHE_HOME:join(home,'xdg-cache'), XDG_STATE_HOME:join(home,'xdg-state'),
    PI_CODING_AGENT_DIR:join(home,'.omp','agent'),
    OAB_BACKEND_URL:url, AGENT_BRIDGE_IDENTITY:identity,
    AGENT_BRIDGE_STATE_DIR:join(folder,'state'), NO_PROXY:'*',
    GIT_CONFIG_NOSYSTEM:'1', GIT_CONFIG_GLOBAL:join(home,'empty-gitconfig'), GIT_TERMINAL_PROMPT:'0',
    PI_NO_TITLE:'1', PI_NO_PTY:'1',
  };
}
async function command(exe,args,env,cwd,timeout=10000) {
  return await EXEC(exe,args,{cwd,env,timeout,windowsHide:true,encoding:'utf8',maxBuffer:256*1024});
}
function start(exe,args,env,cwd,stdin='ignore') {
  const child = spawn(exe,args,{cwd,env,windowsHide:true,stdio:[stdin,'pipe','pipe']});
  const state = { child, ended:false, code:null, signal:null, err:null, stderr:'' };
  state.closed = new Promise(done => {
    child.once('error', e => { state.err = e; });
    child.once('close',(code,signal) => {
      state.ended=true; state.code=code; state.signal=signal; done(state);
    });
  });
  child.stderr.on('data',data=>{ state.stderr=textTail(state.stderr,data); });
  return state;
}
function ensureRunning(proc, what) {
  if (!proc.child.pid || proc.ended || proc.err) {
    throw new Error(what + ' exited or did not start: ' + (proc.err || proc.code || proc.signal || '?') + '\n' + proc.stderr);
  }
}
async function waitClosed(proc,ms) {
  const ctrl = new AbortController();
  const value = await Promise.race([proc.closed.then(()=>true),sleep(ms,false,{signal:ctrl.signal})]);
  ctrl.abort();
  return value;
}
async function stop(proc,grace) {
  if (!proc) return;
  if (!await waitClosed(proc,grace)) {
    proc.child.kill();
    assert(await waitClosed(proc,5000),'Owned process did not close after terminate');
    throw new Error('Owned process needed forced termination');
  }
  assert.equal(proc.code,0,'Owned process exited nonzero: ' + proc.code + '\n' + proc.stderr);
}

async function until(desc,deadline,probe,signal) {
  while (!signal?.aborted && performance.now() < deadline) {
    const result=await probe();
    if (result !== undefined) return result;
    await sleep(POLL_MS,undefined,{signal});
  }
  throw new Error('Timed out: ' + desc);
}
async function json(url,route,method='GET') {
  const res=await fetch(url+route,{method,signal:AbortSignal.timeout(1200),redirect:'error'});
  assert(res.ok,method + ' ' + route + ' returned ' + res.status);
  return await res.json();
}
async function freePort() {
  const listener=createServer();
  try {
    await new Promise((ok,bad) => {listener.once('error',bad);listener.listen(0,'127.0.0.1',ok);});
    return listener.address().port;
  } finally { if (listener.listening) await new Promise(ok=>listener.close(ok)); }
}
async function makeHub(base,assets,tag) {
  const folder=await mkdtemp(join(base,tag + '-hub-'));
  const port=await freePort(), url='http://127.0.0.1:' + port;
  const db=join(folder,'only.sqlite');
  const identity='fixture-' + randomUUID();
  const env=makeEnv(folder,url,identity);
  const hub={folder,port,url,db,identity,assets,env,process:null,owns:false};
  hub.begin = async () => {
    hub.startAt=performance.now();
    hub.process=start(assets.server,[
      '--headless','--host','127.0.0.1','--port',String(port),'--isolated-root',folder,'--db',db,'--no-tailscale',
    ],env,folder);
    hub.process.child.stdout.resume();
    const endpoint='/api/v1/status?identity='+identity;
    await until('isolated Hub status',hub.startAt+TIMEOUT_MS,async()=>{
      ensureRunning(hub.process,'Hub');
      let status;
      try { status=await json(url,endpoint); }
      catch(e) { if (e instanceof TypeError && e.cause?.code === 'ECONNREFUSED') return; throw e; }
      assert(samePath(status.dbPath ?? '',db),'Unexpected Hub ownership; refusing to use this port');
      assert.equal(status.status,'ok');
      assert.equal(status.version,assets.version,'Unexpected running Hub version');
      assert.equal(status.identity,identity);
      hub.owns=true;
      return true;
    });
    hub.readyAt=performance.now();
  };
  hub.stop = async () => {
    if (!hub.process) return;
    if (hub.owns && !hub.process.ended) {
      try {
        const fresh=await json(url,'/api/v1/status?identity='+identity);
        assert(samePath(fresh.dbPath ?? '',db),'Hub changed ownership before shutdown');
        const res=await fetch(url+'/api/v1/shutdown',{method:'POST',signal:AbortSignal.timeout(2000),redirect:'error'});
        assert(res.ok,'Hub shutdown rejected');
      } catch (err) {
        hub.process.child.kill();
        await waitClosed(hub.process,5000);
        throw err;
      }
    } else if (!hub.owns && !hub.process.ended) {
      hub.process.child.kill();
      assert(await waitClosed(hub.process,5000),'Unready owned Hub did not close');
      return;
    }
    await stop(hub.process,5000);
  };
  return hub;
}

const providerCfg = [
  'providers:',
  '  oab-fixture:',
  '    baseUrl: http://127.0.0.1:1/v1',
  '    api: openai-completions',
  '    auth: none',
  '    models:',
  '      - id: fixture',
  '        name: Offline fixture (no requests)',
  '        contextWindow: 8192',
  '        maxTokens: 128',
  '',
].join('\n');

async function prepare(base,assets,hub,kind) {
  const folder=await mkdtemp(join(base,assets.label+'-'+kind+'-case-'));
  // Keep each owned sample in a fresh scoped identity even when the Hub is warm.
  // /agents intentionally retains disconnected history for previously used identities.
  const identity='fixture-'+randomUUID();
  const project=join(folder,'project'), env=makeEnv(folder,hub.url,identity);
  await Promise.all([project,env.PI_CODING_AGENT_DIR,env.APPDATA,env.LOCALAPPDATA,env.XDG_RUNTIME_DIR,env.AGENT_BRIDGE_STATE_DIR]
    .map(path=>mkdir(path,{recursive:true})));
  await writeFile(join(env.PI_CODING_AGENT_DIR,'models.yml'),providerCfg);
  await command(assets.cli,['setup','omp','--project',project,'--identity',identity,'--backend-url',hub.url],env,project);
  const ext=join(project,'.omp','extensions','open-agent-bridge.ts');
  assert.equal(await hash(ext),assets.sha[FILES[2]],'Installer did not copy exact tracked connector');
  const cfg=join(project,'.omp','mcp.json');
  const raw=JSON.parse(await readFile(cfg,'utf8'));
  const entry=raw.mcpServers?.['open-agent-bridge'];
  assert(entry?.disabled===true && samePath(entry.command,assets.cli),'Unexpected installer entry/parallel MCP');
  assert.deepEqual(entry.args.slice(0,2),['mcp','start']);
  assert(entry.args.includes(identity) && entry.args.includes(hub.url),'Installer entry is not scoped to owned Hub');
  if (assets.label==='B') {
    assert.equal(entry.enabled,false,'Candidate installer must actually disable native OMP MCP');
    assert.equal(entry.env?.OAB_OMP_PARENT_OWNER,entry.command,'Candidate installer did not opt in native owner helper');
  } else {
    assert(!entry.env?.OAB_OMP_PARENT_OWNER,'Baseline unexpectedly uses the native owner helper');
    assert.equal(entry.enabled,undefined,'A is the exact retained pre-fix setup');
    // A unchanged executable+extension, with only an explicit fixture correction so the
    // native loader cannot open a second companion and bias the comparison against B.
    entry.enabled=false;
  }
  // Fixed on both arms: only the harness owns the isolated Hub, never the MCP child.
  if (!entry.args.includes('--no-auto-start')) entry.args.push('--no-auto-start');
  if (kind==='legacy-config') delete entry.env.OAB_OMP_PARENT_OWNER;
  await writeFile(cfg,JSON.stringify(raw,null,2)+'\n');
  return {folder,project,env,ext,identity};
}

// Pinned OMP 19.6.0 exposes top-level tools in dumpTools, but by default
// mounts discoverable extension/MCP tools in the generated command catalog.
// Inspect exact names only. Never record the prompt, command summaries, or raw frame.
function availableTools(dumpTools, systemPrompt) {
  const top = new Set(Array.isArray(dumpTools) ? dumpTools.map(x=>x?.name) : []);
  const blocks = typeof systemPrompt==='string' ? [systemPrompt]
    : Array.isArray(systemPrompt) ? systemPrompt.filter(x=>typeof x==='string') : [];
  const lines=blocks.join('\n').split(/\r?\n/);
  const found=[];
  for(let i=0;i<lines.length;i++) {
    const heading=lines[i].trim();
    if(heading==='## MCP Tool Commands') {
      const mappings=[];
      let documented=false;
      for(let j=i+1;j<lines.length;j++) {
        const line=lines[j].trim();
        if(/^#{1,6}\s/.test(line)) break;
        if(line.startsWith('Run each as a command with the bash tool.')) documented=true;
        const row=/^-\s+"([A-Za-z0-9_]+)"\s+→\s+\x60([A-Za-z0-9_]+)\x60(?:\s+—\s+.+)?$/.exec(line);
        if(row && row[2]==='mcp__open_agent_bridge_'+row[1]) mappings.push(row[2]);
      }
      if(documented) found.push(...mappings);
      continue;
    }
    if(heading!=='## More commands (help on demand)') continue;
    const section=[];
    for(let j=i+1;j<lines.length;j++) {
      const line=lines[j].trim();
      if(line==='Run \x60<tool-name> --help\x60 before first use.') {
        found.push(...section); break;
      }
      if(/^#{1,6}\s/.test(line)) break;
      const row=/^-\s+\x60([A-Za-z0-9_]+)\x60\s+—\s+/.exec(line);
      if(row) section.push(row[1]);
    }
  }
  const mounted=new Set(found);
  return {
    topLevel:TOOL_NAMES.filter(n=>top.has(n)),
    mounted:TOOL_NAMES.filter(n=>mounted.has(n)),
    missing:TOOL_NAMES.filter(n=>!top.has(n)&&!mounted.has(n)),
  };
}

function observeOmp(proc,t0,signal,trace) {
  return new Promise((done,fail)=>{
    const child=proc.child;
    const rl=createInterface({input:child.stdout,crlfDelay:Infinity});
    const id='read-only-state';
    let readyAt, sent=false, finished=false;
    const finish=(error,result)=>{
      if (finished) return;
      finished=true; signal.removeEventListener('abort',onAbort);
      rl.close(); child.stdout.resume();
      if(error) fail(error); else done(result);
    };
    const onAbort=()=>finish(signal.reason ?? new Error('OMP observation cancelled'));
    signal.addEventListener('abort',onAbort,{once:true});
    proc.closed.then(()=>finish(new Error('OMP closed before state proof: '+proc.code)));
    child.stdin.on('error',e=>finish(e));
    rl.on('line',line=>{
      try {
        let frame;
        try { frame=JSON.parse(line); } catch { throw new Error('Invalid OMP RPC frame (contents not retained)'); }
        if (frame.type==='extension_error' && typeof frame.extensionPath==='string'
          && basename(frame.extensionPath)==='open-agent-bridge.ts') {
          trace.extensionErrorCount=(trace.extensionErrorCount??0)+1;
          if (trace.extensionErrorCount<=4 && typeof frame.event==='string' && /^[a-z_]+$/.test(frame.event)) {
            (trace.extensionEvents??=[]).push(frame.event);
            for(const line of safeDiagnosticLines('extension error: '+String(frame.error??'')).slice(0,1)) {
              (trace.extensionErrors??=[]).push(line);
            }
          }
        } else if (frame.type==='ready' && !sent) {
          readyAt=performance.now(); sent=true; trace.readyMs=readyAt-t0;
          assert.equal(frame.protocolVersion,1,'Expected OMP JSONL v1');
          child.stdin.write(JSON.stringify({id,type:'get_state'})+'\n');
        } else if (frame.type==='response' && frame.id===id) {
          assert(frame.success===true && frame.command==='get_state','OMP get_state rejected');
          trace.stateMs=performance.now()-t0;
          const {sessionId, dumpTools, systemPrompt, model}=frame.data;
          assert(typeof sessionId==='string' && sessionId.length>0,'Missing real OMP session ID');
          assert.equal(model?.provider,'oab-fixture','OMP selected a nonfixture provider');
          assert.equal(model?.id,'fixture','OMP selected a nonfixture model');
          const inventory=availableTools(dumpTools,systemPrompt);
          trace.inventory=inventory;
          finish(null,{sid:sessionId,readyMs:readyAt-t0,toolsMs:trace.stateMs,inventory});
        }
      } catch (error) { finish(error); }
    });
  });
}
function exactRow(rows,pid,identity,sid) {
  assert(Array.isArray(rows),'Unexpected /agents reply');
  const candidates=rows.filter(x=>x.pid===pid && x.identity===identity && x.session?.client==='omp'
    && x.sessionStatus==='bound' && x.healthy===true && x.wsConnected===true && x.session?.id
    && (sid===undefined || x.session.id===sid));
  assert(candidates.length<=1,'Duplicate OMP live registrations');
  return candidates[0];
}
function singleExactFixtureRow(rows,pid,identity,sid) {
  assert(Array.isArray(rows),'Unexpected /agents reply');
  const owned=rows.filter(row=>row.identity===identity);
  assert.equal(owned.length,1,'Expected exactly one registration for the fresh fixture identity');
  return exactRow(owned,pid,identity,sid);
}
async function independentProcess(args,ctx) {
  const python=process.env.OAB_PROOF_PYTHON;
  assert(python&&isAbsolute(python)&&/^python(?:3(?:\.\d+)?)?\.exe$/i.test(basename(python)),
    'Expected pinned hosted Python executable path');
  try {
    return (await command(python,[ORACLE,...args],{...ctx.env,GITHUB_ACTIONS:'true'},ctx.folder,9000)).stdout;
  } catch (error) {
    const code=typeof error.code==='number'||(typeof error.code==='string'&&/^[A-Z0-9_]+$/.test(error.code))?error.code:null;
    const sig=typeof error.signal==='string'&&/^SIG[A-Z0-9]+$/.test(error.signal)?error.signal:null;
    const stderr=String(error.stderr??'').trim();
    const details=stderr?safeDiagnosticLines('oracle error: '+stderr).join('; '):'';
    throw new Error('independent oracle exit code='+code+' signal='+sig+' killed='+Boolean(error.killed)+(details?' '+details:''));
  }
}
async function hostFacts(pid,assets,ctx,omp,diagnostic=false) {
  assert(Number.isSafeInteger(pid)&&pid>0,'Invalid owned OMP fixture PID');
  const result=JSON.parse(await independentProcess(['inspect',String(pid),omp,assets.cli],ctx));
  assert(exactTs(result.parentStart),'Independent Windows FILETIME invalid');
  assert(Array.isArray(result.children));
  if (!diagnostic) {
    assert.equal(result.children.length,1,'Expected exactly one persistent MCP companion');
    const child=result.children[0];
    assert(child.rightImage===true && exactTs(child.start) && Number.isSafeInteger(child.id) && child.id>0,
      'Unexpected owned MCP companion identity');
  }
  return result;
}
async function childGone(child,assets,ctx) {
  await independentProcess(['wait-exit',String(child.id),assets.cli,child.start],ctx);
}

function ownInboxPing(pid) {
  assert(Number.isSafeInteger(pid) && pid>0);
  return new Promise(resolve=>{
    const socket=createConnection('\\\\.\\pipe\\open-agent-bridge-inbox-'+pid);
    let data='';
    const finish=result=>{socket.destroy();resolve(result);};
    socket.setTimeout(750,()=>finish({status:'timeout'}));
    socket.on('error',e=>finish({status:'unavailable',code:e.code??null}));
    socket.on('connect',()=>socket.write('{"type":"ping"}\n'));
    socket.on('data',chunk=>{
      data+=chunk;
      const idx=data.indexOf('\n');
      if(data.length>4096) return finish({status:'too-large'});
      if(idx<0) return;
      try {
        const msg=JSON.parse(data.slice(0,idx));
        finish({status:msg.type==='pong'?'pong':'not-pong',sid:typeof msg.sessionId==='string'?msg.sessionId:null});
      } catch { finish({status:'invalid'}); }
    });
    socket.on('end',()=>finish({status:'ended'}));
    socket.on('close',()=>resolve({status:'closed'}));
  });
}
async function sidecarFacts(path,pid,expectedSid) {
  if(!path) return {status:'not-started'};
  try {
    const h=await open(path,'r');
    try {
      const buff=Buffer.alloc(8193);
      const {bytesRead}=await h.read(buff,0,buff.length,0);
      if(bytesRead===buff.length) return {status:'too-large'};
      const parsed=JSON.parse(buff.subarray(0,bytesRead).toString('utf8'));
      return {status:'present',rightPid:parsed.pid===pid,exactFiletime:exactTs(parsed.procStart),
        procStart:typeof parsed.procStart==='string'?parsed.procStart:undefined,
        hasSessionId:typeof parsed.sessionId==='string'&&parsed.sessionId.length>0,
        rightSession:expectedSid===undefined?null:parsed.sessionId===expectedSid,
        rightDomain:parsed.pidDomain==='win32:oab-omp-fixture'};
    } finally { await h.close(); }
  } catch(e) { return {status:e.code==='ENOENT'?'absent':'unavailable',code:e.code??null}; }
}
async function fixtureLogTail(path) {
  try {
    const h=await open(path,'r');
    try {
      const {size}=await h.stat(), buff=Buffer.alloc(1500);
      const {bytesRead}=await h.read(buff,0,buff.length,Math.max(0,size-buff.length));
      return buff.subarray(0,bytesRead).toString('utf8');
    } finally { await h.close(); }
  } catch { return ''; }
}
function safeDiagnosticLines(input) {
  return String(input??'').split(/\r?\n/).filter(line=>line.trim())
    .filter(line=>!/authorization|api[_ -]?key|token|secret|systemPrompt/i.test(line))
    .filter(line=>/open-agent-bridge|bridge|server|error|panic|fail|WS|websocket|starting|started|invalid/i.test(line))
    .slice(-8).map(line=>line.slice(0,300));
}

async function onceSample(base,assets,hub,kind,omp) {
  let proc, ctx, childFacts, signal, sidecar, proof, err, rpc;
  const trace={rpc:{},registry:{polls:0,maxRows:0,matchingPid:0,matchingPidAndSession:0,bound:0,ws:0}};
  const ctrl=new AbortController();
  try {
    ctx=await prepare(base,assets,hub,kind);
    if (kind==='fresh-hub') await hub.begin();
    const t0=performance.now();
    const timer=setTimeout(()=>ctrl.abort(new Error('OMP readiness deadline exceeded')),TIMEOUT_MS);
    try {
      signal=ctrl.signal;
      proc=start(omp,['--mode','rpc','--no-ui','--offline','--provider','oab-fixture','--model','fixture',
        '--trusted-extension',ctx.ext],ctx.env,ctx.project,'pipe');
      const pid=proc.child.pid;
      ensureRunning(proc,'OMP');
      sidecar=join(ctx.env.XDG_RUNTIME_DIR,'open-agent-bridge','omp-session-'+pid+'.json');
      const route='/agents?entryType=client&identity='+ctx.identity;
      const [rpcObserved, onlineObserved]=await Promise.allSettled([
        observeOmp(proc,t0,signal,trace.rpc).then(result=>{rpc=result;return result;}),
        until('OMP exact bound and WS online',t0+TIMEOUT_MS,async()=>{
          ensureRunning(proc,'OMP');
          const rows=await json(hub.url,route);
          assert(Array.isArray(rows),'Unexpected /agents reply');
          const candidate=rows.filter(x=>x.pid===pid && x.identity===ctx.identity);
          trace.registry.polls++;
          trace.registry.maxRows=Math.max(trace.registry.maxRows,rows.length);
          trace.registry.matchingPid=Math.max(trace.registry.matchingPid,candidate.length);
          trace.registry.matchingPidAndSession=Math.max(trace.registry.matchingPidAndSession,
            candidate.filter(x=>rpc&&x.session?.id===rpc.sid).length);
          trace.registry.bound=Math.max(trace.registry.bound,candidate.filter(x=>x.sessionStatus==='bound').length);
          trace.registry.ws=Math.max(trace.registry.ws,candidate.filter(x=>x.wsConnected===true).length);
          const row=exactRow(rows,pid,ctx.identity);
          if (row) { const at=performance.now(); trace.registry.onlineMs=at-t0; return {row,at}; }
        },signal),
      ]);
      const rpcFailed=rpcObserved.status==='rejected', wsFailed=onlineObserved.status==='rejected';
      if(rpcFailed||wsFailed) {
        throw new Error([rpcFailed&&'RPC: '+String(rpcObserved.reason?.message??rpcObserved.reason),
          wsFailed&&'WS: '+String(onlineObserved.reason?.message??onlineObserved.reason)]
          .filter(Boolean).join('; '));
      }
      const online=onlineObserved.value;
      assert(rpc.inventory.missing.length===0,'Missing expected OAB capabilities: '+rpc.inventory.missing.join(', '));
      assert.equal(online.row.session.id,rpc.sid,'WS registration is not the actual OMP native session');
      assert(online.row.agentId && samePath(online.row.projectPath,ctx.project),'WS registration escaped the test project');
      const binding=JSON.parse(await readFile(sidecar,'utf8'));
      assert.equal(binding.pid,pid); assert.equal(binding.sessionId,rpc.sid);
      assert.equal(binding.pidDomain,'win32:oab-omp-fixture');
      assert(exactTs(binding.procStart),'OMP emitted invalid exact FILETIME');
      childFacts=await hostFacts(pid,assets,ctx,omp);
      assert.equal(binding.procStart,childFacts.parentStart,'OMP FILETIME did not match independent OS evidence');
      const pong=await ownInboxPing(pid);
      assert(pong.status==='pong'&&pong.sid===rpc.sid,'Named pipe did not confirm the exact OMP session');
      const finalRows=await json(hub.url,route);
      const finalRow=singleExactFixtureRow(finalRows,pid,ctx.identity,rpc.sid);
      assert.equal(finalRow?.agentId,online.row.agentId,'Owned exact registration changed during verification');
      proof={
        readyMs:rpc.readyMs, toolsMs:rpc.toolsMs, wsOnlineMs:online.at-t0,
        readyToToolsMs:rpc.toolsMs-rpc.readyMs, readyToWsMs:online.at-t0-rpc.readyMs,
        hubReadyMs:kind==='fresh-hub'?hub.readyAt-hub.startAt:null,
        hubToWsMs:kind==='fresh-hub'?online.at-hub.startAt:null,
        exactIdMatch:true, filetimeMatches:true, oneCompanion:true, namedPipeMatches:true,
        inventory:rpc.inventory,
      };
    } finally { clearTimeout(timer); ctrl.abort(); }
  } catch(e) {
    err=e;
    if (proc?.child.pid && ctx) {
      const pid=proc.child.pid;
      const [record,ping,mcpLog]=await Promise.all([
        sidecarFacts(sidecar,pid,rpc?.sid),
        proc.ended?{status:'exited'}:ownInboxPing(pid),
        fixtureLogTail(join(ctx.env.HOME,'.omp','agent','logs','open-agent-bridge.log')),
      ]);
      const {procStart,...sidecarTrace}=record;
      trace.sidecar=sidecarTrace;
      trace.pipe={status:ping.status,code:ping.code??null,
        matchesSession:rpc===undefined?null:ping.sid===rpc.sid};
      trace.ompStderr=safeDiagnosticLines(proc.stderr);
      trace.mcpStderr=safeDiagnosticLines(mcpLog);
      trace.hubStderr=safeDiagnosticLines(hub.process?.stderr);
      trace.ompExited=proc.ended;
      if (!proc.ended && !childFacts) {
        try {
          const facts=await hostFacts(pid,assets,ctx,omp,true);
          trace.sidecar.filetimeMatches=procStart===undefined?null:facts.parentStart===procStart;
          trace.companions=facts.children.length;
          const child=facts.children[0];
          if (facts.children.length===1&&child.rightImage===true&&exactTs(child.start)&&Number.isSafeInteger(child.id)&&child.id>0) {
            childFacts=facts;
          }
        } catch(e) { trace.companionCheck=String(e?.message??e).slice(0,240); }
      }
    }
  }
  try {
    if (proc) {
      if (proc.child.stdin && !proc.child.stdin.destroyed) proc.child.stdin.end();
      await stop(proc,8000);
    }
    if (childFacts) await childGone(childFacts.children[0],assets,ctx);
    if (sidecar) {
      let removed=false;
      try { await access(sidecar); } catch(e) { if(e.code!=='ENOENT') throw e; removed=true; }
      assert(removed,'Owned OMP session sidecar remained after graceful EOF');
    }
  } catch(e) { err ??= e; }
  return err ? {ok:false,error:String(err?.message ?? err),trace} : {ok:true,...proof};
}

function stats(samples) {
  const good=samples.filter(x=>x.ok);
  const metrics=['readyMs','toolsMs','wsOnlineMs','readyToToolsMs','readyToWsMs','hubReadyMs','hubToWsMs'];
  return {n:samples.length,pass:good.length,fail:samples.length-good.length,metrics:
    Object.fromEntries(metrics.map(k=>[k,summary(good.map(x=>x[k]).filter(x=>x!==null))]))};
}
function paired(records,kind) {
  const groups=new Map();
  for(const rec of records.filter(x=>x.kind===kind)){
    if(!groups.has(rec.pair)) groups.set(rec.pair,{});
    groups.get(rec.pair)[rec.arm]=rec;
  }
  const good=[...groups.values()].filter(x=>x.A?.ok && x.B?.ok);
  return {attempted:groups.size,complete:good.length,
    wsWins:good.filter(p=>p.B.wsOnlineMs<p.A.wsOnlineMs).length,
    aMinusBWsMs:summary(good.map(x=>x.A.wsOnlineMs-x.B.wsOnlineMs)),
    aMinusBToolsMs:summary(good.map(x=>x.A.toolsMs-x.B.toolsMs))};
}
function redact(text,root,assets,omp) {
  let val=String(text);
  for (const [from,to] of [[root,'[fixture]'],[assets.A.root,'[A]'],[assets.B.root,'[B]'],[omp,'[OMP]']])
    val=val.split(from).join(to);
  return val.slice(-8000);
}

async function generationDiagnostics(root,b,omp) {
  const report=[];
  const script=await readFile(fileURLToPath(new URL('./omp-generation-probe.ts',import.meta.url)));
  for(const [pair,mode] of [[1,'cmdlet'],[1,'dotnet'],[2,'dotnet'],[2,'cmdlet']]) {
    const folder=await mkdtemp(join(root,'probe-'+mode+'-'));
    const project=join(folder,'project');
    const env=makeEnv(folder,'http://127.0.0.1:1','fixture-probe-'+randomUUID());
    const ext=join(folder,'omp-generation-probe.ts'), trace=join(folder,'generation-trace.json');
    Object.assign(env,{ OAB_HOSTED_DIAG:'1', OAB_DIAG_MODE:mode, OAB_DIAG_TRACE:trace });
    await Promise.all([project,env.PI_CODING_AGENT_DIR,env.APPDATA,env.LOCALAPPDATA,env.XDG_RUNTIME_DIR,env.AGENT_BRIDGE_STATE_DIR]
      .map(dir=>mkdir(dir,{recursive:true})));
    await writeFile(join(env.PI_CODING_AGENT_DIR,'models.yml'),providerCfg);
    await writeFile(ext,script,{flag:'wx'});
    if (report.length===0) {
      // Exercise the single Python path and creation API in the scrubbed fixture environment.
      const sameHost=await hostFacts(process.pid,b,{env,folder},process.execPath,true);
      assert(exactTs(sameHost.parentStart),'Independent oracle fixture preflight failed');
    }
    const ctl=new AbortController(), rpcTrace={};
    let proc, ownedStopOk=false;
    const deadline=setTimeout(()=>ctl.abort(new Error('Owned fixture RPC did not become ready')),TIMEOUT_MS);
    const out={pair,mode};
    try {
      const t0=performance.now();
      proc=start(omp,['--mode','rpc','--no-ui','--offline','--provider','oab-fixture','--model','fixture',
        '--trusted-extension',ext],env,project,'pipe');
      ensureRunning(proc,'OMP generation fixture');
      await observeOmp(proc,t0,ctl.signal,rpcTrace);
      const h=await open(trace,'r');
      try {
        const buf=Buffer.alloc(4097), read=await h.read(buf,0,buf.length,0);
        assert(read.bytesRead<buf.length,'Invalid oversized probe trace');
        const result=JSON.parse(buf.subarray(0,read.bytesRead).toString('utf8'));
        assert.equal(result.mode,mode);
        assert(typeof result.runtimeBun==='string','Expected official OMP bundled Bun');
        assert(result.generationDigest===null||/^[a-f0-9]{64}$/.test(result.generationDigest));
        out.proof=result;
      } finally { await h.close(); }
      const facts=await hostFacts(proc.child.pid,b,{env,folder},omp,true);
      assert.equal(facts.children.length,0,'Generation-only fixture should have no OAB MCP child');
      out.filetimeMatches=out.proof.generationDigest===null?null:
        out.proof.generationDigest===createHash('sha256').update(facts.parentStart).digest('hex');
      delete out.proof.generationDigest;
    } catch(e) {
      out.error=String(e?.code??e?.message??e).slice(0,200).split(/\r?\n/)[0];
      out.stderr=safeDiagnosticLines(proc?.stderr).map(line=>redact(line,root,{A:b,B:b},omp));
      if(out.proof) delete out.proof.generationDigest;
    } finally {
      clearTimeout(deadline); ctl.abort();
      if(proc) {
        if(proc.child.stdin&&!proc.child.stdin.destroyed) proc.child.stdin.end();
        try { await stop(proc,6000); ownedStopOk=true; } catch(e) {
          out.stopError=String(e?.code??e?.message??e).slice(0,100).split(/\r?\n/)[0];
        }
      }
    }
    report.push({...out,ownedStopOk,rpc:{ readyMs:rpcTrace.readyMs??null, stateMs:rpcTrace.stateMs??null }});
  }
  return report;
}

async function main(f) {
  assert(windows && arch()==='x64','Requires a native Windows x64 runner');
  assert.equal(process.env.GITHUB_ACTIONS,'true','Run only on an authorized GitHub Actions Windows runner');
  for (const x of ['a-root','b-root','a-manifest','b-manifest','omp']) assert(f[x],'Missing --'+x);
  const a=await stage('A',f['a-root'],f['a-manifest']);
  const b=await stage('B',f['b-root'],f['b-manifest']);
  assert(!samePath(a.root,b.root),'A and B packages must be separate');
  assert.notEqual(a.sha[FILES[2]],b.sha[FILES[2]],'Expected different tracked OMP connector versions');
  const omp=await realpath(f.omp);
  assert(/\.exe$/i.test(basename(omp)),'Expected the Windows OMP executable');
  assert.equal(await hash(omp),OMP_PIN,'Official OMP 19.6.0 x64 digest mismatch');
  const warmN=count(f['warm-pairs'],f.smoke?1:30,f.smoke?1:30,100,'warm-pairs');
  const coldN=count(f['cold-pairs'],f.smoke?0:3,0,20,'cold-pairs');
  const legacyN=count(f['fallback-samples'],f.smoke?1:2,0,10,'fallback-samples');
  const output=f.output&&resolve(f.output);
  if(output) {
    await access(dirname(output));
    await assert.rejects(access(output),{code:'ENOENT'},'Output must be a new file');
  }
  const temp=await realpath(tmpdir());
  const root=await mkdtemp(join(temp,'oab-omp-ab-'));
  const ownScratch = actual => samePath(actual,root) && samePath(dirname(actual),temp)
    && /^oab-omp-ab-[A-Za-z0-9]+$/.test(basename(actual));
  assert(ownScratch(await realpath(root)),'Unexpected fixture root');
  if(f['generation-diagnostic']) {
    let probes, cleanupOk=false;
    try { probes=await generationDiagnostics(root,b,omp); }
    finally {
      assert(ownScratch(await realpath(root)),'Refusing to clean a changed fixture path');
      await rm(root,{recursive:true,force:true,maxRetries:10,retryDelay:200});
      cleanupOk=true;
    }
    const diagnostic={mode:'owned Windows PowerShell cmdlet vs direct .NET phase diagnostic, not a benchmark',pins:PINS,
      omp:{version:'19.6.0',sha256:OMP_PIN}, exactStage:{A:a.sha,B:b.sha}, deadlineMs:15000, cleanupOk, probes};
    const text=JSON.stringify(diagnostic,null,2)+'\n';
    if(output) await writeFile(output,text,{flag:'wx'});
    process.stdout.write(text);
    // A timeout or empty output is a useful observed outcome, not a passed product gate.
    if(probes.length!==4 || probes.some(x=>!x.ownedStopOk||!x.proof||x.error||x.filetimeMatches===false)) process.exitCode=1;
    return;
  }
  const assets={A:a,B:b}, records=[], hubs=[], orchestration=[];
  const warm={};
  const record = async (arm,kind,pair,hub) => {
    const result=await onceSample(root,assets[arm],hub,kind,omp);
    if(result.error) result.error=redact(result.error,root,assets,omp);
    if (result.trace) {
      for (const key of ['ompStderr','mcpStderr','hubStderr']) {
        result.trace[key]=result.trace[key]?.map(line=>redact(line,root,assets,omp));
      }
      if(result.trace.rpc.extensionErrors) {
        result.trace.rpc.extensionErrors=result.trace.rpc.extensionErrors.map(line=>redact(line,root,assets,omp));
      }
      if(result.trace.companionCheck) result.trace.companionCheck=redact(result.trace.companionCheck,root,assets,omp);
    }
    records.push({arm,kind,pair,...result});
    process.stderr.write(arm+' '+kind+' '+pair+': '+(result.ok?'pass':'failed '+result.error)+'\n');
  };
  const cleanup=async h=>{try {await h.stop();} catch(e){orchestration.push(redact(e.message,root,assets,omp));}};
  try {
    for(const arm of ['A','B']){
      const h=await makeHub(root,assets[arm],'warm-'+arm);
      hubs.push(h); warm[arm]=h; await h.begin();
    }
    for(let n=1;n<=warmN;n++){
      for(const arm of n%2===(f.smoke?1:0) ? ['A','B'] : ['B','A']) await record(arm,'warm-hub',n,warm[arm]);
    }
    for(let n=1;n<=legacyN;n++) await record('B','legacy-config',n,warm.B);
    for(const h of hubs.splice(0)) await cleanup(h);
    for(let n=1;n<=coldN;n++){
      for(const arm of n%2 ? ['B','A'] : ['A','B']){
        const h=await makeHub(root,assets[arm],'fresh-'+arm);
        hubs.push(h);
        try {await record(arm,'fresh-hub',n,h);} finally {hubs.pop(); await cleanup(h);}
      }
    }
  } catch(e) { orchestration.push(redact(e.message,root,assets,omp)); }
  finally {
    for(const h of hubs) await cleanup(h);
    try {
      assert(ownScratch(await realpath(root)),'Refusing to clean a changed fixture path');
      await rm(root,{recursive:true,force:true,maxRetries:10,retryDelay:200});
    } catch(e){orchestration.push('Fixture cleanup failed: '+redact(e.message,root,assets,omp));}
  }
  const grouped={};
  for(const kind of ['warm-hub','fresh-hub','legacy-config']){
    grouped[kind]=Object.fromEntries(['A','B'].map(arm=>[arm,stats(records.filter(r=>r.kind===kind&&r.arm===arm))]));
    if(kind!=='legacy-config') grouped[kind].paired=paired(records,kind);
  }
  const report={
    mode:f.smoke?'functional smoke, not a benchmark':'matched startup benchmark',
    os:release(),arch:arch(),node:process.version,
    omp:{version:'19.6.0',sha256:OMP_PIN}, pins:PINS, inputs:{A:{version:a.version,sha:a.sha},B:{version:b.version,sha:b.sha}},
    conditions:{
      pollMs:POLL_MS,warmPairs:warmN,freshHubPairs:coldN,legacyConfigSamples:legacyN,
      phase:'Fresh OMP process using the same pre-read executable; the timed campaign follows functional smoke and alternates arm order. Each sample uses a fresh fixture identity. Warm Hubs are ready; a fresh Hub starts with an empty database, not an OS reboot or default auto-start.',
      tools:'OMP v1 get_state after session_start; exact OAB tool names from top-level or the default mounted command catalogs. No prompts recorded, commands invoked, or model calls.',
      config:'Same native loader disabled on both arms: A pre-fix generated entry receives enabled:false only in this fixture; B generated it. Legacy control only removes B native owner marker. No OMP tool settings changed.',
      endpoint:'First polling observation of healthy, bound, wsConnected exact OMP registration, verified against native RPC ID.',
      verification:'Independent Python/Win32 exact FILETIME and one persistent direct companion, plus bound named pipe and no extra fixture registration. All out of the timed path.',
    },
    summary:grouped,samples:records,errors:orchestration,
  };
  const outputJson=JSON.stringify(report,null,2)+'\n';
  if(output) await writeFile(output,outputJson,{flag:'wx'});
  process.stdout.write(outputJson);
  if(orchestration.length || records.some(x=>!x.ok) || records.length!==2*(warmN+coldN)+legacyN) process.exitCode=1;
}

const flags=parseFlags();
if(flags.help){
  console.log('node omp-startup-ab.mjs --a-root DIR --b-root DIR --a-manifest JSON --b-manifest JSON --omp FILE [--output JSON] [--warm-pairs 30] [--cold-pairs 3] [--fallback-samples 2] [--smoke]');
} else if(flags['self-test']){
  assert.deepEqual(summary([]),{n:0,p50Ms:null,p95Ms:null,minMs:null,maxMs:null});
  assert.deepEqual(summary([5,1,-7,2]),{n:4,p50Ms:1.5,p95Ms:5,minMs:-7,maxMs:5});
  assert(exactTs('134103711000000001')); assert(!exactTs(134103711000000001)); assert(!exactTs('18446744073709551616'));
  const row={pid:123,identity:'test',wsConnected:true,healthy:true,sessionStatus:'bound',session:{client:'omp',id:'s'}};
  assert.equal(exactRow([row],123,'test','s'),row);
  assert.equal(exactRow([{...row,wsConnected:false}],123,'test'),undefined);
  assert.equal(exactRow([row],123,'another'),undefined);
  assert.throws(()=>exactRow([row,row],123,'test'),/Duplicate/);
  const retained={...row,identity:'different-old-sample',wsConnected:false};
  assert.equal(singleExactFixtureRow([retained,row],123,'test','s'),row);
  const duplicate={...row,pid:124,sessionStatus:'unbound',wsConnected:false};
  assert.throws(()=>singleExactFixtureRow([retained,row,duplicate],123,'test','s'),/exactly one registration/);
  const name=TOOL_NAMES[0], tick='\x60';
  const exactCatalog=[
    '## More commands (help on demand)', '- '+tick+name+tick+' — fixture',
    'Run '+tick+'<tool-name> --help'+tick+' before first use.',
  ].join('\n');
  assert.deepEqual(availableTools([],exactCatalog).mounted,[name]);
  assert.deepEqual(availableTools([],['another block',exactCatalog]).mounted,[name]);
  assert.deepEqual(availableTools([],'# Elsewhere\n- '+tick+name+tick+' — fixture').mounted,[]);
  assert.deepEqual(availableTools([],exactCatalog.replace(name,name+'_different')).mounted,[]);
  assert.deepEqual(availableTools([{name}],null).topLevel,[name]);
  assert.deepEqual(availableTools([],exactCatalog.replace('More commands','Other text')).missing,TOOL_NAMES);
  const mcpCatalog=['## MCP Tool Commands','Run each as a command with the bash tool.',
    '- "send" → '+tick+name+tick+' — fixture'].join('\n');
  assert.deepEqual(availableTools([],[mcpCatalog]).mounted,[name]);
  assert.deepEqual(availableTools([],mcpCatalog.replace('"send"','"other"')).mounted,[]);
  assert.deepEqual(availableTools([],mcpCatalog.replace('Run each as a command with the bash tool.','Other content')).mounted,[]);
  assert.deepEqual(availableTools([],mcpCatalog.replace('"send"','send')).mounted,[]);
  console.log('self-test: OK (only deterministic pure helpers; no binaries)');
} else await main(flags).catch(e=>{console.error(String(e?.message ?? e));process.exitCode=1;});
