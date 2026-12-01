import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { sessionBindingPath } from "../client/omp-extension/agent-bridge.js";
import { ompSessionBindingPath, sessionRuntimeDir } from "../client/native-session.js";

// 2026-12-01: temp cleanup deleted every OMP sidecar under %TEMP%, and each
// adapter deregistered its live session as "unbound".
const savedRuntime = process.env.XDG_RUNTIME_DIR;
afterEach(() => {
  if (savedRuntime === undefined) delete process.env.XDG_RUNTIME_DIR;
  else process.env.XDG_RUNTIME_DIR = savedRuntime;
});

describe("OMP sidecar location", () => {
  it.runIf(process.platform === "win32")("keeps Windows sidecars out of %TEMP%", () => {
    delete process.env.XDG_RUNTIME_DIR;
    const dir = sessionRuntimeDir(process.env);
    expect(dir).toBe(join(process.env.LOCALAPPDATA as string, "open-agent-bridge", "run"));
    expect(dir.startsWith(tmpdir())).toBe(false);
  });

  it("the extension writes where the adapter reads", () => {
    delete process.env.XDG_RUNTIME_DIR;
    expect(sessionBindingPath(4242)).toBe(ompSessionBindingPath(4242, process.env));
    process.env.XDG_RUNTIME_DIR = join(tmpdir(), "oab-xdg");
    expect(sessionBindingPath(4242)).toBe(ompSessionBindingPath(4242, process.env));
  });
});
