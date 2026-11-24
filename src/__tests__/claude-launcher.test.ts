import { beforeEach, afterEach, describe, expect, it } from "vitest";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { buildClaudeLaunchCommand } from "../cli/commands/launch.js";

describe("buildClaudeLaunchCommand", () => {
  let dir: string;
  let script: string;

  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), "oab-ccr-"));
    script = join(dir, "ccr.ps1");
    writeFileSync(script, "");
  });

  afterEach(() => {
    rmSync(dir, { recursive: true, force: true });
  });

  it("defaults to the claude binary and keeps args as separate argv entries", () => {
    const args = ["--model", "a b", "--append-system-prompt", 'quote"x'];
    expect(buildClaudeLaunchCommand({ claudeArgs: args })).toEqual({
      command: "claude",
      args,
      display: `claude ${args.join(" ")}`,
    });
  });

  it("rejects an unknown launcher", () => {
    expect(() => buildClaudeLaunchCommand({ launcher: "other", claudeArgs: [] })).toThrow(/Unknown launcher/);
  });

  it("runs an explicit ccr.ps1 through powershell -File without string concatenation", () => {
    const claudeArgs = ["--model", "a b", "--resume", "session id"];
    const launch = buildClaudeLaunchCommand({
      launcher: "ccr",
      ccrScript: script,
      claudeArgs,
      platform: "win32",
    });
    expect(launch.command).toBe("powershell.exe");
    expect(launch.args).toEqual(["-NoProfile", "-ExecutionPolicy", "Bypass", "-File", resolve(script), ...claudeArgs]);
    // Each Claude argument stays its own element.
    expect(launch.args.slice(5)).toEqual(claudeArgs);
  });

  it("discovers ccr.ps1 on PATH when no script is supplied", () => {
    const launch = buildClaudeLaunchCommand({
      launcher: "ccr",
      claudeArgs: [],
      platform: "win32",
      env: {},
      findBinary: (name) => (name === "ccr.ps1" ? script : null),
    });
    expect(launch.command).toBe("powershell.exe");
    expect(launch.args).toContain(resolve(script));
  });

  it("honours OAB_CCR_SCRIPT", () => {
    const launch = buildClaudeLaunchCommand({
      launcher: "ccr",
      claudeArgs: ["--version"],
      platform: "win32",
      env: { OAB_CCR_SCRIPT: script },
      findBinary: () => null,
    });
    expect(launch.args).toContain(resolve(script));
    expect(launch.args.at(-1)).toBe("--version");
  });

  it("fails closed when ccr cannot be found", () => {
    expect(() =>
      buildClaudeLaunchCommand({ launcher: "ccr", claudeArgs: [], platform: "win32", env: {}, findBinary: () => null }),
    ).toThrow(/CCR launcher not found/);
  });

  it("fails when an explicit ccr script does not exist", () => {
    expect(() =>
      buildClaudeLaunchCommand({ launcher: "ccr", ccrScript: join(dir, "missing.ps1"), claudeArgs: [] }),
    ).toThrow(/not found/);
  });

  it.skipIf(process.platform !== "win32")("delivers awkward Claude args to a real PowerShell -File script unchanged", () => {
    const ps1 = join(dir, "echo-args.ps1");
    const output = join(dir, "args.json");
    writeFileSync(
      ps1,
      `$args | ConvertTo-Json -Compress | Set-Content -Path '${output.replace(/'/g, "''")}' -Encoding utf8\nexit 7\n`,
    );
    const claudeArgs = ["--model", "a b", "--append-system-prompt", 'quote"x', "--resume", "session id"];
    const launch = buildClaudeLaunchCommand({ launcher: "ccr", ccrScript: ps1, claudeArgs, platform: "win32" });
    const result = spawnSync(launch.command, launch.args, { encoding: "utf8" });
    expect(result.status).toBe(7);
    expect(JSON.parse(readFileSync(output, "utf8").replace(/^\uFEFF/, ""))).toEqual(claudeArgs);
  });

  it("rejects cmd/bat wrappers instead of shell re-parsing the args", () => {
    const cmd = join(dir, "ccr.cmd");
    writeFileSync(cmd, "");
    expect(() =>
      buildClaudeLaunchCommand({
        launcher: "ccr",
        claudeArgs: [],
        platform: "win32",
        env: {},
        findBinary: (name) => (name === "ccr" ? cmd : null),
      }),
    ).toThrow(/cmd\/bat/);
  });
});
