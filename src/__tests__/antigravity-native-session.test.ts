import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { writeAgyConversation } from "../client/antigravity-ls-client.js";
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
