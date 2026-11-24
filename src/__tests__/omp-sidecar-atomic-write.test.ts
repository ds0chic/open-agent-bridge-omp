import { spawn, type ChildProcess } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import openAgentBridge from "../client/omp-extension/agent-bridge.js";
import { sessionRuntimeDir } from "../client/native-session.js";

/**
 * ID-4 (real OMP lifecycle probe, 2026-11-08): the bridge rewrote its sidecar
 * with `rmSync` + `renameSync`, and a concurrent reader observed the binding
 * absent on 101 of 100 real `/new`-equivalent transitions. The fix is a
 * rename-over replace with retry (Windows rejects a rename-over while a reader
 * holds the file with EPERM), so the rewrite must never expose an absent file.
 *
 * The observer is a separate process: an in-process poller cannot interleave
 * with the synchronous rm/rename pair.
 */

type Handler = (event: unknown, ctx: unknown) => unknown;

const runtimeDirs: string[] = [];
const children: ChildProcess[] = [];
const savedRuntime = process.env.XDG_RUNTIME_DIR;

const observerSource = String.raw`
const { readdirSync, readFileSync } = require("node:fs");
const dir = process.argv[1];
const deadline = Date.now() + 60000;
let started = false;
let state = "present";
while (Date.now() < deadline) {
  let entries = [];
  try {
    entries = readdirSync(dir).filter((name) => /^omp-session-\d+\.json$/.test(name));
  } catch {
    entries = [];
  }
  let next = "missing";
  if (entries.length > 0) {
    try {
      readFileSync(dir + "/" + entries[0], "utf8");
      next = "present";
    } catch {
      next = "unreadable";
    }
  }
  if (!started) {
    if (next === "present") {
      started = true;
      console.log("ready");
    }
    continue;
  }
  if (next !== state) {
    console.log(next);
    state = next;
  }
}
`;

function context(sessionId: string) {
	return {
		mode: "print",
		agent: { kind: "main" as const },
		cwd: "/proj",
		sessionManager: {
			getSessionId: () => sessionId,
			getSessionName: () => "probe",
			getCwd: () => "/proj",
		},
	};
}

afterEach(() => {
	for (const child of children.splice(0)) child.kill();
	for (const dir of runtimeDirs.splice(0)) rmSync(dir, { recursive: true, force: true });
	if (savedRuntime === undefined) delete process.env.XDG_RUNTIME_DIR;
	else process.env.XDG_RUNTIME_DIR = savedRuntime;
});

describe("OMP sidecar rewrite is atomic for a concurrent reader", () => {
	it("never exposes an absent binding while the session rewrites its sidecar", async () => {
		const runtime = mkdtempSync(join(tmpdir(), "oab-omp-atomic-"));
		runtimeDirs.push(runtime);
		process.env.XDG_RUNTIME_DIR = runtime;

		const handlers = new Map<string, Handler>();
		openAgentBridge({
			on: (event: string, handler: Handler) => handlers.set(event, handler),
			sendMessage: () => {},
		} as never);
		const handler = (name: string): Handler => {
			const found = handlers.get(name);
			if (!found) throw new Error(`handler ${name} was not registered`);
			return found;
		};

		await handler("session_start")(null, context("s-0"));

		const child = spawn(process.execPath, ["-e", observerSource, sessionRuntimeDir(process.env)], {
			stdio: ["ignore", "pipe", "inherit"],
		});
		children.push(child);
		let transcript = "";
		await new Promise<void>((resolve, reject) => {
			// Real cross-process filesystem schedule: fake timers cannot model it.
			// The timer only bounds the observer's readiness, it is not a sleep.
			const timer = setTimeout(() => reject(new Error("sidecar observer never saw a binding")), 10_000);
			child.stdout?.on("data", (chunk: Buffer | string) => {
				transcript += String(chunk);
				if (transcript.includes("ready")) {
					clearTimeout(timer);
					resolve();
				}
			});
			child.on("error", reject);
		});

		for (let index = 1; index <= 300; index++) {
			await handler("session_switch")(null, context(`s-${index}`));
		}

		child.kill();
		await new Promise<void>((resolve) => child.on("exit", () => resolve()));
		const absences = transcript
			.split("\n")
			.slice(1)
			.filter((line) => line === "missing" || line === "unreadable");
		expect(absences).toEqual([]);

		await handler("session_shutdown")(null, context("s-300"));
	}, 30_000);
});
