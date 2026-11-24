// `oab omp install-extension` — install the OMP extension and configure its
// extension-owned MCP connection.
//
// OMP's MCP manager is lazy and cannot be controlled through ExtensionAPI.
// The extension starts the configured MCP child during session_start, so OMP's
// own copy stays disabled to avoid registering two adapters for one session.
// The host inbox remains a separate in-process socket.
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
      "Install the OMP extension and configure its session-start MCP connection: " +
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

      // 2. Store the command for the extension-owned MCP connection, but prevent OMP's lazy manager from launching a duplicate.
      if (options.mcp === false) {
        console.log(chalk.yellow("⚠") + " Skipped the MCP server entry (--no-mcp); the bridge tools need it.");
      } else {
        const mcpPath = ompMcpConfigPath(projectPath);
        const entry = buildMcpServerEntry({ projectPath: projectPath ?? process.cwd(), identity: options.identity, mode, enabled: false });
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
