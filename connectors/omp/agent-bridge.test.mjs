import assert from 'node:assert/strict';
import { copyFile, mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { pathToFileURL } from 'node:url';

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
