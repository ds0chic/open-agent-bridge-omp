// `oab claude` — launch Claude Code fully wired to open-agent-bridge in one
// command. Ensures the registry is up, writes .mcp.json if missing, sets the
// identity in the environment, and spawns Claude. Push delivery uses Claude
// Code's own inbox socket, so the dev-channels flag is only added for releases
// older than 2.1.224 (or when --legacy-channels asks for it).
//
// Replaces the user's `claude-oab` shell alias.
import { spawn, spawnSync } from "node:child_process";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { extname, resolve } from "node:path";
import type { Command } from "commander";
import chalk from "chalk";
import { ensureRegistry, DEFAULT_REGISTRY_PORT, whichBinary } from "../lib/runtime.js";
import { buildMcpServerEntry, writeMcpConfig, defaultMcpMode, MCP_SERVER_NAME } from "../lib/mcp-config.js";
import { claudeSupportsInboxSocket } from "../../client/claude-inbox-socket.js";

export interface ClaudeLaunchCommand {
  command: string;
  args: string[];
  /** Human-readable form for the launch banner (never passed to a shell). */
  display: string;
}

export interface ClaudeLaunchOptions {
  launcher?: string;
  ccrScript?: string;
  claudeArgs: string[];
  platform?: NodeJS.Platform;
  env?: NodeJS.ProcessEnv;
  findBinary?: (name: string) => string | null;
}

/**
 * Resolve the ccr wrapper. The Windows wrapper is a PowerShell script
 * (`ccr.ps1`), so it must run through `powershell -File` with an argv array —
 * never a concatenated command string. `ccr.cmd`/`ccr.bat` are deliberately
 * rejected: routing them through cmd.exe would re-parse user-provided Claude
 * arguments.
 */
function resolveCcrScript(opts: {
  ccrScript?: string;
  platform: NodeJS.Platform;
  env: NodeJS.ProcessEnv;
  findBinary: (name: string) => string | null;
}): string {
  const explicit = opts.ccrScript ?? opts.env.OAB_CCR_SCRIPT;
  if (explicit) {
    const path = resolve(explicit);
    if (!existsSync(path)) {
      throw new Error(`CCR launcher not found at ${path} (from --ccr-script/OAB_CCR_SCRIPT).`);
    }
    return path;
  }

  const candidates = opts.platform === "win32" ? ["ccr.ps1", "ccr"] : ["ccr"];
  for (const candidate of candidates) {
    const found = opts.findBinary(candidate);
    if (found) {
      if (/\.(cmd|bat)$/i.test(found)) {
        throw new Error(
          `Found ${found}, but cmd/bat wrappers cannot be launched without shell re-parsing. ` +
            "Pass the PowerShell script instead: --ccr-script <ccr.ps1> or OAB_CCR_SCRIPT.",
        );
      }
      return found;
    }
  }
  throw new Error(
    "CCR launcher not found. Install Claude Code Router (ccr.ps1 on PATH) " +
      "or pass --ccr-script <path> / set OAB_CCR_SCRIPT.",
  );
}

/** Build the exact command for the selected launcher. Pure: no spawning. */
export function buildClaudeLaunchCommand(opts: ClaudeLaunchOptions): ClaudeLaunchCommand {
  const launcher = (opts.launcher ?? "claude").toLowerCase();
  if (launcher !== "claude" && launcher !== "ccr") {
    throw new Error(`Unknown launcher "${opts.launcher}". Use --launcher claude or --launcher ccr.`);
  }

  if (launcher === "claude") {
    return { command: "claude", args: opts.claudeArgs, display: `claude ${opts.claudeArgs.join(" ")}`.trim() };
  }

  const platform = opts.platform ?? process.platform;
  const env = opts.env ?? process.env;
  const script = resolveCcrScript({
    ...(opts.ccrScript ? { ccrScript: opts.ccrScript } : {}),
    platform,
    env,
    findBinary: opts.findBinary ?? whichBinary,
  });

  if (extname(script).toLowerCase() === ".ps1") {
    const powershell = platform === "win32" ? "powershell.exe" : "pwsh";
    const args = ["-NoProfile", "-ExecutionPolicy", "Bypass", "-File", script, ...opts.claudeArgs];
    return { command: powershell, args, display: `${powershell} ${args.join(" ")}` };
  }

  return { command: script, args: opts.claudeArgs, display: `${script} ${opts.claudeArgs.join(" ")}`.trim() };
}

/** Keep an existing open-agent-bridge entry pointed at the registry this
 *  launcher ensured, without touching other servers or fields. Does nothing
 *  when the entry is absent (e.g. the Claude plugin owns the declaration). */
function pinMcpRegistryUrl(mcpPath: string, registryUrl: string): void {
  let raw: string;
  try {
    raw = readFileSync(mcpPath, "utf8");
  } catch (err) {
    // An unreadable config is not "nothing to pin": do not launch Claude with it.
    throw new Error(
      `${mcpPath}: could not read — refusing to launch (${err instanceof Error ? err.message : String(err)})`,
    );
  }
  let root: { mcpServers?: Record<string, { args?: unknown }> };
  try {
    root = JSON.parse(raw) as typeof root;
  } catch (err) {
    // Same contract as the config writers: never continue on a config we
    // cannot parse, and never report success for it.
    throw new Error(
      `${mcpPath}: invalid JSON — refusing to launch (${err instanceof Error ? err.message : String(err)})`,
    );
  }
  const entry = root.mcpServers?.[MCP_SERVER_NAME];
  if (!entry || !Array.isArray(entry.args) || !entry.args.every((arg) => typeof arg === "string")) return;

  const args = [...(entry.args as string[])];
  const index = args.indexOf("--registry-url");
  if (index >= 0) {
    if (args[index + 1] === registryUrl) return;
    args[index + 1] = registryUrl;
  } else {
    args.push("--registry-url", registryUrl);
  }
  entry.args = args;
  writeFileSync(mcpPath, `${JSON.stringify(root, null, 2)}\n`, "utf8");
}

export function registerLaunchCommand(program: Command): void {
  program
    .command("claude")
    .description("Launch Claude Code wired to open-agent-bridge (registry + .mcp.json + native push)")
    .option("--identity <id>", "Channel namespace — only sessions sharing it see each other (default: global)")
    .option("--project <path>", "Project path (default: cwd)")
    .option("-p, --port <number>", "Registry port", String(DEFAULT_REGISTRY_PORT))
    .option("--launcher <name>", "Claude Code launcher: claude (default) or ccr", "claude")
    .option("--ccr-script <path>", "ccr.ps1 wrapper for --launcher ccr (or set OAB_CCR_SCRIPT)")
    .option(
      "--legacy-channels",
      "Also pass --dangerously-load-development-channels (automatic on Claude Code < 2.1.224)",
    )
    .allowUnknownOption(true) // pass any extra flags straight through to `claude`
    .allowExcessArguments(true)
    .action(async (options, command) => {
      const projectPath = resolve(options.project ?? process.cwd());
      const port = Number(options.port);
      const identity: string | undefined = options.identity;

      // Build the launch command BEFORE touching the registry: an unknown
      // launcher or a missing ccr script must fail closed without side effects.
      const passthrough: string[] = command.args ?? [];
      // Probe the installed `claude` even for ccr: ccr.ps1 delegates to it, and
      // invoking the wrapper just for `--version` would start a whole router.
      const legacyChannels =
        options.legacyChannels === true ||
        !claudeSupportsInboxSocket(spawnSync("claude", ["--version"], { encoding: "utf8" }).stdout);
      const args = [
        ...(legacyChannels ? ["--dangerously-load-development-channels", "server:open-agent-bridge"] : []),
        ...passthrough,
      ];

      let launch: ClaudeLaunchCommand;
      try {
        launch = buildClaudeLaunchCommand({
          launcher: options.launcher,
          ...(options.ccrScript ? { ccrScript: options.ccrScript } : {}),
          claudeArgs: args,
        });
      } catch (err) {
        console.error(chalk.red("✗") + " " + (err instanceof Error ? err.message : String(err)));
        process.exit(1);
      }

      // 1. Ensure the registry is reachable (start a daemon if needed).
      try {
        const { started } = await ensureRegistry({ port, cwd: projectPath });
        console.log(chalk.green("✓") + (started ? ` Registry started on :${port}` : ` Registry already up on :${port}`));
      } catch (err) {
        console.error(chalk.red("✗") + " Could not start registry: " + (err instanceof Error ? err.message : String(err)));
        process.exit(1);
      }

      // 2. Ensure .mcp.json exists for this project.
      const mcpPath = resolve(projectPath, ".mcp.json");
      const registryUrl = `http://localhost:${port}`;
      try {
        if (!existsSync(mcpPath)) {
          const entry = buildMcpServerEntry({ projectPath, identity, mode: defaultMcpMode() });
          // The adapter defaults to :4999; pin the port this launcher actually
          // ensured so a custom `--port` still finds the registry.
          entry.args = [...entry.args, "--registry-url", registryUrl];
          writeMcpConfig(mcpPath, entry);
          console.log(chalk.green("✓") + " Wrote .mcp.json");
        } else {
          // A config written by `oab init` may pin the default port; keep the
          // existing entry (and its identity) but follow this launcher's port.
          pinMcpRegistryUrl(mcpPath, registryUrl);
        }
      } catch (err) {
        console.error(
          chalk.red("✗") + " Could not prepare .mcp.json: " + (err instanceof Error ? err.message : String(err)),
        );
        process.exit(1);
      }

      // 3. Build env + passthrough args, then launch Claude. Session identity
      // comes from Claude's own sessions/<pid>.json, so nothing has to be
      // shared with a hook.
      const env: NodeJS.ProcessEnv = {
        ...process.env,
        AGENT_BRIDGE_PROJECT: projectPath,
      };
      if (identity) env.AGENT_BRIDGE_IDENTITY = identity;

      console.log(chalk.dim(`  Launcher:  ${options.launcher}`));
      console.log(chalk.dim(`  Launching: ${launch.display}`));
      if (identity) console.log(chalk.dim(`  Identity:  ${identity}`));
      console.log();

      // argv array + shell:false — user-supplied Claude flags never pass through
      // a shell or a re-quoted command string.
      const child = spawn(launch.command, launch.args, { stdio: "inherit", cwd: projectPath, env, shell: false });

      child.on("error", (err: NodeJS.ErrnoException) => {
        if (err.code === "ENOENT") {
          console.error(
            chalk.red("✗") +
              ` \`${launch.command}\` was not found. ` +
              (options.launcher === "ccr"
                ? "Install Claude Code Router or pass --ccr-script <ccr.ps1>."
                : "Install Claude Code, then retry."),
          );
        } else {
          console.error(chalk.red("✗") + ` Failed to launch ${launch.command}: ` + err.message);
        }
        process.exit(1);
      });

      // The registry is a shared daemon — do NOT stop it when Claude exits.
      child.on("exit", (code) => process.exit(code ?? 0));
    });
}
