// Synthetic extension for the exact hosted OMP/Bun diagnostics only.
import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { isAbsolute, join } from "node:path";
import { performance } from "node:perf_hooks";

const DEADLINE = 15_000; // Same as corrected production fallback.
const modes = ["cmdlet", "dotnet"];

function classify(e) {
  const code = typeof e?.code === "number" ? e.code
    : typeof e?.code === "string" && /^[A-Z][A-Z0-9_]{1,30}$/.test(e.code) ? e.code : null;
  const signal = typeof e?.signal === "string" && /^SIG[A-Z0-9]+$/.test(e.signal) ? e.signal : null;
  return { code, signal, killed: e?.killed === true };
}

async function observe(ps, mode) {
  // Never accept an externally supplied target PID or arbitrary command.
  const obtain = mode === "cmdlet"
    ? "$p = Get-Process -Id " + process.pid
    : "$p = [System.Diagnostics.Process]::GetProcessById(" + process.pid + ")";
  const command = [
    "$ErrorActionPreference = 'Stop'",
    "[Console]::Out.WriteLine('oab-probe-entered')",
    obtain,
    "[Console]::Out.WriteLine('oab-probe-process')",
    "$start = $p.StartTime",
    "[Console]::Out.WriteLine('oab-probe-starttime')",
    "$value = $start.ToUniversalTime().ToFileTimeUtc()",
    "[Console]::Out.WriteLine($value.ToString([System.Globalization.CultureInfo]::InvariantCulture))",
    "[Console]::Out.WriteLine('oab-probe-returned')",
    "$p.Dispose()",
  ].join("; ");
  const args = ["-NoProfile", "-NonInteractive", "-Command", command];
  const start = performance.now(), phases = {};
  const mark = (name) => { phases[name] ??= Math.round((performance.now() - start) * 100) / 100; };
  const controller = new AbortController();
  return await new Promise(resolve => {
    let child, stdout = "", stderrBytes = 0;
    let callback, childError;
    let exitCode = null, exitSignal = null;
    let settled = false;
    let tail;
    const done = () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      clearTimeout(tail);
      const lines = stdout.split(/\r?\n/).map(x => x.trim());
      const decimal = lines.find(x => /^[1-9][0-9]{0,19}$/.test(x) && BigInt(x) <= 0xffff_ffff_ffff_ffffn);
      resolve({ mode, phases, callback, childError, exitCode, exitSignal, stderrBytes,
        stdoutBytes: Buffer.byteLength(stdout), runtimeBun: process.versions.bun ?? null,
        generationDigest: decimal ? createHash("sha256").update(decimal).digest("hex") : null,
        pidAssigned: Number.isSafeInteger(child?.pid),
        entered: lines.includes("oab-probe-entered"), processObject: lines.includes("oab-probe-process"),
        startTimeRead: lines.includes("oab-probe-starttime"), returned: lines.includes("oab-probe-returned") });
    };
    const timer = setTimeout(() => {
      mark("deadlineMs");
      controller.abort();
      if (child && child.exitCode === null && child.signalCode === null && !child.killed) child.kill();
      // Record late teardown without extending the subprocess's deadline.
      tail = setTimeout(done, 750);
    }, DEADLINE);
    try {
      child = execFile(ps, args, { encoding: "utf8", windowsHide: true, maxBuffer: 4096,
          timeout: DEADLINE, signal: controller.signal }, error => {
          mark("callbackMs");
          callback = classify(error);
        });
      child.once("spawn", () => mark("spawnMs"));
      child.once("error", e => { mark("errorMs"); childError = classify(e); });
      child.stdout?.on("data", data => {
        mark("firstStdoutMs");
        stdout += String(data);
        if (Buffer.byteLength(stdout) > 4096) {
          mark("outputLimitMs");
          stdout = stdout.slice(0, 4096);
          controller.abort();
        }
        if (stdout.includes("oab-probe-entered")) mark("enteredMs");
        if (stdout.includes("oab-probe-process")) mark("processObjectMs");
        if (stdout.includes("oab-probe-starttime")) mark("startTimeReadMs");
        if (stdout.includes("oab-probe-returned")) mark("returnedMs");
      });
      child.stderr?.on("data", data => { mark("firstStderrMs"); stderrBytes += Buffer.byteLength(data); });
      child.once("exit", (code, signal) => { mark("exitMs"); exitCode = code; exitSignal = signal; });
      child.once("close", (code, signal) => {
        mark("closeMs"); exitCode ??= code; exitSignal ??= signal; setImmediate(done);
      });
    } catch (error) {
      mark("startErrorMs");
      childError = classify(error);
      done();
    }
  });
}

export default function register(api) {
  api.on("session_start", async () => {
    const root = process.env.SystemRoot;
    const target = process.env.OAB_DIAG_TRACE;
    const mode = modes.find(m => m === process.env.OAB_DIAG_MODE);
    if (process.platform !== "win32" || process.env.OAB_HOSTED_DIAG !== "1"
      || !root || !target || !mode || !isAbsolute(root) || !isAbsolute(target)) {
      throw new Error("Not the isolated Windows OMP diagnostic fixture");
    }
    const ps = join(root, "System32", "WindowsPowerShell", "v1.0", "powershell.exe");
    const proof = await observe(ps, mode);
    await writeFile(target, JSON.stringify(proof) + "\n", { flag: "wx" });
  });
}
