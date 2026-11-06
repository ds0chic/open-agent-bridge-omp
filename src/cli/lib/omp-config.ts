// Where OMP reads the two halves of the bridge: the extension module and the
// MCP server entry. Mirrors OMP's own path rules
// (docs: mcp-config.md "Preferred config locations" / extension-loading.md):
//
//   project  → <cwd>/.omp/extensions/ and <cwd>/.omp/mcp.json
//   user     → <agentDir>/extensions/ and <agentDir>/mcp.json
//   agentDir → $PI_CODING_AGENT_DIR, else
//              <configRoot>/profiles/<OMP_PROFILE|PI_PROFILE>/agent when a named
//              profile is active, else <configRoot>/agent
//   configRoot → $PI_CONFIG_DIR, else ~/.omp
//
// oab cannot ask OMP for this (OMP derives the same values itself), so keep the
// rules in one place here.
import { homedir } from "node:os";
import { join, resolve } from "node:path";

export function ompConfigRoot(env: NodeJS.ProcessEnv = process.env): string {
  return env.PI_CONFIG_DIR ? resolve(env.PI_CONFIG_DIR) : join(homedir(), ".omp");
}

export function ompAgentDir(env: NodeJS.ProcessEnv = process.env): string {
  if (env.PI_CODING_AGENT_DIR) return resolve(env.PI_CODING_AGENT_DIR);
  const profile = env.OMP_PROFILE ?? env.PI_PROFILE;
  return profile
    ? join(ompConfigRoot(env), "profiles", profile, "agent")
    : join(ompConfigRoot(env), "agent");
}

/** `undefined` project → the user scope. */
export function ompExtensionPath(projectPath?: string, env: NodeJS.ProcessEnv = process.env): string {
  return projectPath
    ? resolve(projectPath, ".omp", "extensions", "open-agent-bridge.ts")
    : join(ompAgentDir(env), "extensions", "open-agent-bridge.ts");
}

/** `undefined` project → the user scope. */
export function ompMcpConfigPath(projectPath?: string, env: NodeJS.ProcessEnv = process.env): string {
  return projectPath ? resolve(projectPath, ".omp", "mcp.json") : join(ompAgentDir(env), "mcp.json");
}
