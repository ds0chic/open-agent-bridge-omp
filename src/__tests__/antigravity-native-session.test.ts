import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { afterEach, describe, expect, it, vi } from "vitest";
import { cascadeWorkspacePath, writeAgyConversation } from "../client/antigravity-ls-client.js";
import { EXACT_SESSION_CLIENTS, resolveHostSessionBinding } from "../client/native-session.js";

// Antigravity used to register as "unbound — not addressable": only Claude,
// Codex and OMP were bound to a native session id.
const dirs: string[] = [];
afterEach(() => {
  for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true });
});

describe("Antigravity native session", () => {
  it("is an exact-session client", () => {
    expect(EXACT_SESSION_CLIENTS.has("antigravity")).toBe(true);
  });

  it("has no session before attach records one", () => {
    const env = { XDG_RUNTIME_DIR: mkdtempSync(join(tmpdir(), "oab-agy-")) };
    dirs.push(env.XDG_RUNTIME_DIR);
    expect(resolveHostSessionBinding("antigravity", { env, hostPid: 2312 })).toBeNull();
  });

  it("binds to the attached conversation of its own host process", () => {
    const env = { XDG_RUNTIME_DIR: mkdtempSync(join(tmpdir(), "oab-agy-")) };
    dirs.push(env.XDG_RUNTIME_DIR);
    writeAgyConversation(
      2312,
      { url: "http://localhost:53611", csrf: "t", cascadeId: "de17b080", projectPath: "C:\work\demo" },
      env,
    );
    const resolved = resolveHostSessionBinding("antigravity", { env, hostPid: 2312 });
    expect(resolved?.binding).toEqual({ client: "antigravity", id: "de17b080" });
    expect(resolved?.projectPath).toBe("C:\work\demo");
    expect(resolveHostSessionBinding("antigravity", { env, hostPid: 9999 })).toBeNull();
  });
});

describe("cascadeWorkspacePath", () => {
  afterEach(() => vi.unstubAllGlobals());
  const stubLs = (responses: Record<string, unknown>) =>
    vi.stubGlobal("fetch", async (url: string) => {
      const method = url.split("/").pop() as string;
      return new Response(JSON.stringify(responses[method]), { status: 200 });
    });
  const target = { url: "http://127.0.0.1:1", csrf: "t" };
  const home = process.platform === "win32" ? "C:\\Users\\u" : "/home/u";
  const ws = process.platform === "win32" ? "C:\\work\\proj" : "/work/proj";

  it("returns the conversation's workspace folder", async () => {
    stubLs({ GetAllCascadeTrajectories: { trajectorySummaries: { c1: { workspaces: [{ workspaceFolderAbsoluteUri: pathToFileURL(ws).href }] } } } });
    expect(await cascadeWorkspacePath(target, "c1")).toBe(ws);
  });

  it("falls back to the LS home directory for an Outside-of-Project conversation", async () => {
    stubLs({ GetAllCascadeTrajectories: { trajectorySummaries: { c1: {} } }, GetWorkspaceInfos: { homeDirPath: home } });
    expect(await cascadeWorkspacePath(target, "c1")).toBe(home);
  });
});
