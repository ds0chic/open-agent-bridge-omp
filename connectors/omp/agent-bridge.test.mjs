import assert from 'node:assert/strict';
import { access, copyFile, mkdir, mkdtemp, readFile, readdir, rm, rmdir, writeFile } from 'node:fs/promises';
import { createConnection } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';

test('each OMP extension resolves its own installation config when the workspace changes', async () => {
  const root = await mkdtemp(join(tmpdir(), 'oab-omp-install-'));
  const previous = process.cwd();
  try {
    const project = join(root, 'workspace');
    const profile = join(root, 'profile', 'agent');
    const local = join(project, '.omp');
    async function install(dir, label) {
      const ext = join(dir, 'extensions', 'open-agent-bridge.mts');
      await mkdir(join(dir, 'extensions'), { recursive: true });
      await copyFile(new URL('./agent-bridge.ts', import.meta.url), ext);
      const entry = { command: join(dir, 'bin', label), args: ['mcp', 'start'], env: { LABEL: label }, cwd: 'bin' };
      await writeFile(join(dir, 'mcp.json'), JSON.stringify({ mcpServers: { 'open-agent-bridge': entry } }));
      return (await import(pathToFileURL(ext).href)).readBridgeServer;
    }
    const globalConfig = await install(profile, 'profile-tool');
    const localConfig = await install(local, 'project-tool');
    process.chdir(project);
    assert.deepEqual(globalConfig(), { command: join(profile, 'bin', 'profile-tool'), args: ['mcp', 'start'], env: { LABEL: 'profile-tool' }, cwd: join(profile, 'bin') });
    assert.equal(localConfig().command, join(local, 'bin', 'project-tool'));
    await writeFile(join(profile, 'mcp.json'), '{}');
    assert.throws(globalConfig, /MCP entry/);
  } finally {
    process.chdir(previous);
    await rm(root, { recursive: true, force: true });
  }
});

test('Windows parent proof preserves the exact decimal token and only accepts the expected PID', async () => {
  const { parseWindowsParentOwner: parse } = await import('./agent-bridge.ts');
  const pid = process.pid;
  const exact = '133491181234567891';
  assert.equal(parse(JSON.stringify({ pid, procStart: exact }), pid), exact);
  assert.equal(parse(JSON.stringify({ pid, procStart: '18446744073709551615' }), pid), '18446744073709551615');
  assert.equal(parse(JSON.stringify({ pid: pid + 1, procStart: exact }), pid), undefined);
  for (const procStart of [Number(exact), '', '0', '001', '1.1', '18446744073709551616']) {
    assert.equal(parse(JSON.stringify({ pid, procStart }), pid), undefined);
  }
  assert.equal(parse('not a parent-owner response', pid), undefined);
});

test('Windows fallback queries only this process and writes exact invariant FILETIME', async () => {
  const { windowsGenerationCommand } = await import('./agent-bridge.ts');
  assert.equal(windowsGenerationCommand(),
    "$ErrorActionPreference='Stop'; $owner=[System.Diagnostics.Process]::GetProcessById(" + process.pid
    + "); try { [Console]::Out.WriteLine($owner.StartTime.ToUniversalTime().ToFileTimeUtc().ToString("
    + "[System.Globalization.CultureInfo]::InvariantCulture)) } finally { $owner.Dispose() }");
});

test('Windows generation query diagnostics separate an actual child deadline from cancellation and do not emit its command', { timeout: 10_000 }, async () => {
  const { runForGeneration, windowsGenerationFailure } = await import('./agent-bridge.ts');
  const running = new AbortController();
  const args = ['-e', 'setInterval(() => {}, 1000)'];
  await assert.rejects(
    runForGeneration(process.execPath, args, running.signal, 200),
    error => {
      assert.equal(windowsGenerationFailure(error, running.signal).message,
        'Windows OMP process generation lookup exceeded its timeout');
      return true;
    },
  );
  const cancelled = new AbortController();
  const work = runForGeneration(process.execPath, args, cancelled.signal, 5_000)
    .catch(error => { throw windowsGenerationFailure(error, cancelled.signal); });
  cancelled.abort();
  await assert.rejects(work, { name: 'AbortError', message: 'Windows OMP process generation lookup cancelled' });
  const rejected = windowsGenerationFailure({ code: 2, message: "fixture command with private args" }, running.signal);
  assert.equal(rejected.message, 'Windows OMP process generation lookup exited (2)');
});

function requestPipe(path, frame) {
  return new Promise((resolve, reject) => {
    const connection = createConnection(path);
    let data = '';
    connection.setEncoding('utf8');
    connection.once('error', reject);
    connection.once('close', () => reject(new Error('fixture inbox closed without a reply')));
    connection.setTimeout(3_000, () => connection.destroy(new Error('fixture inbox timed out')));
    connection.once('connect', () => connection.write(JSON.stringify(frame) + '\n'));
    connection.on('data', chunk => {
      data += chunk;
      if (!data.includes('\n')) return;
      connection.destroy();
      resolve(JSON.parse(data.split('\n', 1)[0]));
    });
  });
}

async function withStartupFixture(stall, run, onMessage = () => {}) {
  const root = await mkdtemp(join(tmpdir(), 'oab-omp-start-'));
  const keys = ['XDG_RUNTIME_DIR', 'HOME', 'USERPROFILE'];
  const previous = keys.map(key => process.env[key]);
  for (const key of keys) process.env[key] = root;
  const handlers = new Map(), tools = new Map(), accepted = [];
  const ext = join(root, 'extensions', 'open-agent-bridge.mts');
  const binding = join(root, 'open-agent-bridge', 'omp-session-' + process.pid + '.json');
  const pipe = process.platform === 'win32'
    ? '\\\\.\\pipe\\open-agent-bridge-inbox-' + process.pid
    : join(root, 'open-agent-bridge', 'inbox-' + process.pid + '.sock');
  const trace = join(root, 'trace.ndjson');
  const release = join(root, 'release-fixture');
  let last;
  const context = (id, { cwd = root, name } = {}) => ({
    cwd, agent: { kind: 'main' },
    sessionManager: { getSessionId: () => id, getSessionName: () => name },
  });
  const emit = (event, id, details) => {
    if (event !== 'session_shutdown' && id) last = id;
    return handlers.get(event)({}, context(id, details));
  };
  try {
    await mkdir(join(root, 'extensions'));
    await copyFile(new URL('./agent-bridge.ts', import.meta.url), ext);
    await writeFile(join(root, 'mcp.json'), JSON.stringify({ mcpServers: {
      'open-agent-bridge': {
        command: process.execPath,
        args: [fileURLToPath(new URL('./fixtures/stdio-mcp.mjs', import.meta.url))],
        disabled: true,
        env: {
          OAB_TEST_OMP_BINDING: binding,
          OAB_TEST_OMP_PIPE: pipe,
          OAB_TEST_OMP_TRACE: trace,
          OAB_TEST_OMP_STALL: stall === true ? '*' : stall || '',
          OAB_TEST_OMP_RELEASE: release,
        },
      },
    } }));
    const mod = await import(pathToFileURL(ext).href);
    mod.default({
      on: (event, handler) => handlers.set(event, handler),
      sendMessage: msg => { accepted.push(msg.content); return onMessage(msg.content); },
      registerTool: tool => { tools.set(tool.name, tool); },
      getAllTools: () => Array.from(tools.values()),
      typebox: { Type: { Unsafe: schema => schema } },
    });
    await run({ root, binding, pipe, trace, release, emit, tools, accepted });
  } finally {
    if (handlers.has('session_shutdown')) await emit('session_shutdown', last);
    keys.forEach((key, index) => {
      if (previous[index] === undefined) delete process.env[key];
      else process.env[key] = previous[index];
    });
    await rm(root, { recursive: true, force: true });
  }
}

async function readTrace(path) {
  return (await readFile(path, 'utf8')).trim().split('\n').map(line => JSON.parse(line));
}

async function firstBridgeStarted(path) {
  const deadline = Date.now() + 8_000;
  for (;;) {
    try {
      return await readTrace(path);
    } catch (err) {
      if (err.code !== 'ENOENT' || Date.now() >= deadline) throw err;
      await delay(10);
    }
  }
}

test('OMP cold startup initializes only after the exact latest sidecar and inbox, with one MCP child', async () => {
  await withStartupFixture(false, async ({ root, binding, pipe, trace, emit, tools, accepted }) => {
    await emit('session_start', undefined);
    await assert.rejects(access(binding), { code: 'ENOENT' });
    await assert.rejects(access(trace), { code: 'ENOENT' });

    await Promise.all([emit('session_start', 'first-session'), emit('session_switch', 'second-session')]);
    const record = JSON.parse(await readFile(binding, 'utf8'));
    assert.equal(record.sessionId, 'second-session');
    assert.equal(record.pid, process.pid);
    assert.ok(record.procStart);
    assert.equal((await requestPipe(pipe, { type: 'ping' })).sessionId, 'second-session');
    assert.equal((await requestPipe(pipe, { type: 'rebind' })).ok, true);
    const observed = await readTrace(trace);
    assert.equal(observed.length, 1);
    assert.equal(observed[0].sessionId, 'second-session');

    const tool = tools.get('mcp__open_agent_bridge_observe_second_session');
    assert.deepEqual((await tool.execute('fixture', {})).content, [{ type: 'text', text: 'own fixture called' }]);
    const frame = { type: 'user', id: 'fixture-id', sessionId: 'second-session', message: { content: 'fixture' } };
    assert.equal((await requestPipe(pipe, frame)).type, 'ack');
    assert.equal((await requestPipe(pipe, frame)).type, 'ack');
    assert.deepEqual(accepted, ['fixture']);

    await emit('session_shutdown', 'first-session');
    await access(binding); // a late shutdown for the old session is ignored
    await emit('session_shutdown', 'second-session');
    await assert.rejects(access(binding), { code: 'ENOENT' });
    assert.ok(!(await readdir(join(root, 'open-agent-bridge'))).some(name => name.endsWith('.tmp')));
  });
});

test('OMP session switch preserves receipt attribution and scopes duplicate IDs by session', { timeout: 15_000 }, async () => {
  let release, entered;
  const delayed = new Promise(resolve => { release = resolve; });
  const enteredOldCallback = new Promise(resolve => { entered = resolve; });
  try {
    await withStartupFixture(false, async ({ pipe, emit, accepted }) => {
      const frame = (sessionId, id, content) => ({ type: 'user', sessionId, id, message: { content } });
      await emit('session_start', 'native-a');
      const before = await requestPipe(pipe, frame('native-a', 'dedupe', 'completed in a'));
      assert.deepEqual(before, { type: 'ack', id: 'dedupe', ok: true, sessionId: 'native-a' });

      const pending = requestPipe(pipe, frame('native-a', 'crossing', 'slow in a'));
      void pending.catch(() => {}); // keep teardown safe if the fixture transport closes first
      await enteredOldCallback;
      await emit('session_switch', 'native-b');
      assert.deepEqual(await requestPipe(pipe, frame('native-b', 'dedupe', 'completed in b')),
        { type: 'ack', id: 'dedupe', ok: true, sessionId: 'native-b' });
      release();
      assert.deepEqual(await pending, { type: 'rejected', id: 'crossing', sessionId: 'native-a',
        reason: 'delivery unknown: OMP session binding changed during handoff' });

      await emit('session_switch', 'native-a');
      assert.deepEqual(await requestPipe(pipe, frame('native-a', 'dedupe', 'no duplicate callback')), before);
      assert.equal((await requestPipe(pipe, frame('native-a', 'crossing', 'no ambiguous replay'))).type, 'rejected');
      assert.deepEqual(accepted, ['completed in a', 'slow in a', 'completed in b']);
    }, content => { if (content === 'slow in a') { entered(); return delayed; } });
  } finally {
    release();
  }
});

test('OMP shutdown cancels an in-progress handshake without tools, stale sidecar or a second child', async () => {
  await withStartupFixture(true, async ({ binding, trace, emit, tools }) => {
    const starting = emit('session_start', 'closing-session');
    const records = await firstBridgeStarted(trace);
    await Promise.all([starting, emit('session_shutdown', 'closing-session')]);
    assert.equal(records.length, 1);
    assert.equal((await readTrace(trace)).length, 1);
    assert.equal(tools.size, 0);
    await assert.rejects(access(binding), { code: 'ENOENT' });
    assert.throws(() => process.kill(records[0].childPid, 0), { code: 'ESRCH' });
  });
});

test('a superseded MCP handshake cannot publish tools or overlap the latest child', async () => {
  await withStartupFixture('old-handshake', async ({ root, binding, trace, release, emit, tools }) => {
    const old = emit('session_start', 'old-handshake', { name: 'Old session' });
    const [first] = await firstBridgeStarted(trace);
    assert.equal(tools.size, 0);
    const cwd = join(root, 'second-workspace');
    await mkdir(cwd);
    const current = emit('session_switch', 'new-handshake', { cwd });
    await writeFile(release, '');
    await Promise.all([old, current]);
    const records = await readTrace(trace);
    assert.deepEqual(records.map(row => row.sessionId), ['old-handshake', 'new-handshake']);
    assert.throws(() => process.kill(first.childPid, 0), { code: 'ESRCH' });
    assert.deepEqual(Array.from(tools.keys()), ['mcp__open_agent_bridge_observe_new_handshake']);
    const record = JSON.parse(await readFile(binding, 'utf8'));
    assert.equal(record.sessionId, 'new-handshake');
    assert.equal(record.projectPath, cwd);
    assert.equal(record.name, undefined);

    // A no-session start on the same host cannot reuse the old binding.
    await emit('session_start', undefined);
    await assert.rejects(access(binding), { code: 'ENOENT' });
    assert.equal((await readTrace(trace)).length, 2);
  });
});

test('failed OMP publication rejects rebind, then a later rebind repairs only the latest session', async () => {
  await withStartupFixture(false, async ({ root, binding, pipe, trace, emit, accepted }) => {
    await emit('session_start', 'previous-session', { name: 'Previous title' });
    await rm(binding);
    await mkdir(binding); // An ordinary blocked atomic replace under our fixture root.
    const next = join(root, 'new-cwd');
    await mkdir(next);
    try {
      assert.equal((await requestPipe(pipe, { type: 'rebind' })).type, 'rejected');
      await emit('session_switch', 'new-session', { cwd: next });
      assert.equal((await requestPipe(pipe, { type: 'ping' })).type, 'rejected');
      assert.equal((await requestPipe(pipe, {
        type: 'user', id: 'unpublished', sessionId: 'new-session', message: { content: 'fixture' },
      })).type, 'rejected');
      assert.deepEqual(accepted, []);
    } finally {
      await rmdir(binding);
    }
    const repaired = await requestPipe(pipe, { type: 'rebind' });
    assert.deepEqual(repaired, { type: 'rebound', ok: true, sessionId: 'new-session', projectPath: next });
    const record = JSON.parse(await readFile(binding, 'utf8'));
    assert.equal(record.sessionId, 'new-session');
    assert.equal(record.projectPath, next);
    assert.equal(record.name, undefined);
    assert.deepEqual(accepted, []);
    assert.equal((await readTrace(trace)).length, 1);
  });
});

test('OMP MCP client closes a failed spawn or early exit without waiting for an absent event', { timeout: 2_000 }, async () => {
  const { McpProcessClient } = await import('./agent-bridge.ts');
  const root = await mkdtemp(join(tmpdir(), 'oab-omp-absent-'));
  try {
    for (const [file, args] of [[join(root, 'missing-exe'), []], [process.execPath, ['-e', 'process.exit(0)']]]) {
      const client = new McpProcessClient(file, args, process.env, root, null);
      await assert.rejects(client.start());
      await client.close();
      assert.equal(client.alive, false);
    }
  } finally {
    await rmdir(root);
  }
});
