// `oab omp install-extension` — install the open-agent-bridge extension for OMP
// (oh-my-pi coding agent) and wire the MCP server.
//
// Unlike pi, OMP has no extension API to register an MCP server and its MCP
// client ignores notifications, so setup has two halves:
//   1. copy the extension (in-process turn delivery) into .omp/extensions/;
//   2. merge the MCP server entry into .omp/mcp.json (or the agent dir's mcp.json).
// Both are single files OMP reads directly; there is no build step for the
// extension and no global install required in `local` mode.
import { copyFileSync, existsSync, mkdirSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type { Command } from "commander";
import chalk from "chalk";
import { buildMcpServerEntry, defaultMcpMode, writeMcpConfig, type McpConfigMode } from "../lib/mcp-config.js";
import { ompExtensionPath, ompMcpConfigPath } from "../lib/omp-config.js";

const __dirname = dirname(fileURLToPath(import.meta.url));

/** The extension source, next to this command in both dist/ and src/ trees. */
function extensionSource(): string {
  const file = resolve(__dirname, "../../client/omp-extension/agent-bridge.ts");
  if (!existsSync(file)) throw new Error(`OMP extension not found at ${file} — run \`pnpm build\` first`);
  return file;
}

export function registerOmpCommand(program: Command): void {
  const omp = program.command("omp").description("OMP (oh-my-pi) utilities");

  omp
    .command("install-extension")
    .description(
      "Install the open-agent-bridge extension for OMP and register the MCP server: " +
        "channel messages then arrive as a new turn in the live OMP session",
    )
    .option("--project <path>", "Install into <path>/.omp/extensions/ + <path>/.omp/mcp.json (user agent dir without it)")
    .option("--identity <id>", "Channel namespace to bake into the MCP server env (default: global)")
    .option("--mode <mode>", "MCP command mode: linked|local (default: auto)")
    .option("--no-mcp", "Only copy the extension; leave the OMP MCP config alone")
    .action((options: { project?: string; identity?: string; mode?: string; mcp?: boolean }) => {
      const projectPath = options.project ? resolve(options.project) : undefined;
      const mode: McpConfigMode =
        options.mode === "local" ? "local" : options.mode === "linked" ? "linked" : defaultMcpMode();

      let source: string;
      try {
        source = extensionSource();
      } catch (err) {
        console.error(chalk.red("✗ ") + (err instanceof Error ? err.message : String(err)));
        process.exit(1);
      }

      // 1. Extension module.
      const extensionPath = ompExtensionPath(projectPath);
      mkdirSync(dirname(extensionPath), { recursive: true });
      copyFileSync(source, extensionPath);
      console.log(chalk.green("✓") + ` OMP extension installed at ${extensionPath}`);

      // 2. MCP server entry — OMP cannot register it from the extension.
      if (options.mcp === false) {
        console.log(chalk.yellow("⚠") + " Skipped the MCP server entry (--no-mcp); the bridge tools need it.");
      } else {
        const mcpPath = ompMcpConfigPath(projectPath);
        const entry = buildMcpServerEntry({ projectPath: projectPath ?? process.cwd(), identity: options.identity, mode });
        const { merged } = writeMcpConfig(mcpPath, entry);
        console.log(
          chalk.green("✓") +
            ` MCP server ${merged ? "merged into" : "written to"} ${mcpPath} ${chalk.dim(`(mode: ${mode}, identity: ${options.identity ?? "global"})`)}`,
        );
      }

      console.log(chalk.dim("  Restart OMP (or /reload). Incoming messages then arrive as a new turn."));
      if (!projectPath) {
        console.log(chalk.dim("  This is the user scope; pass --project <path> to keep it inside one project."));
      }
    });
}
