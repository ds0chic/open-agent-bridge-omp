import { appendFileSync, existsSync, readFileSync } from 'node:fs';
import { createConnection } from 'node:net';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';

function ping() {
  return new Promise((resolve, reject) => {
    const connection = createConnection(process.env.OAB_TEST_OMP_PIPE);
    let data = '';
    connection.setEncoding('utf8');
    connection.once('error', reject);
    connection.once('close', () => reject(new Error('fixture inbox closed without a reply')));
    connection.setTimeout(3_000, () => connection.destroy(new Error('test inbox timed out')));
    connection.once('connect', () => connection.write('{"type":"ping"}\n'));
    connection.on('data', chunk => {
      data += chunk;
      if (!data.includes('\n')) return;
      connection.destroy();
      resolve(JSON.parse(data.split('\n', 1)[0]));
    });
  });
}

let sessionId;
for await (const line of createInterface({ input: process.stdin })) {
  const request = JSON.parse(line);
  if (request.id === undefined) continue;
  let result;
  switch (request.method) {
    case 'initialize': {
      const binding = JSON.parse(readFileSync(process.env.OAB_TEST_OMP_BINDING, 'utf8'));
      const pong = await ping();
      if (pong.type !== 'pong' || pong.sessionId !== binding.sessionId) {
        throw new Error('initialize came before the matching binding and inbox');
      }
      appendFileSync(process.env.OAB_TEST_OMP_TRACE, JSON.stringify({
        childPid: process.pid, sessionId: binding.sessionId,
      }) + '\n');
      if (binding.projectPath !== process.env.AGENT_BRIDGE_PROJECT) {
        throw new Error('initialize came with a stale project path');
      }
      sessionId = binding.sessionId;
      const hold = process.env.OAB_TEST_OMP_STALL;
      if (hold === '*') continue;
      if (hold === sessionId) {
        while (!existsSync(process.env.OAB_TEST_OMP_RELEASE)) await delay(10);
      }
      result = { protocolVersion: '2025-06-18', capabilities: { tools: {} } };
      break;
    }
    case 'tools/list':
      result = { tools: [{ name: 'observe_' + sessionId.replaceAll('-', '_'), inputSchema: { type: 'object' } }] };
      break;
    case 'tools/call':
      result = { content: [{ type: 'text', text: 'own fixture called' }] };
      break;
    default:
      throw new Error('unexpected fixture request: ' + request.method);
  }
  process.stdout.write(JSON.stringify({ jsonrpc: '2.0', id: request.id, result }) + '\n');
}
