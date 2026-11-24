import { defineConfig } from "vitest/config";

// Without an explicit exclude, vitest also picked up the COMPILED tests in
// dist/__tests__: every suite ran twice, and stale tests from an older build
// kept passing long after their source was deleted — which made the reported
// test count drift with whatever happened to be in dist/.
const exclude = ["**/node_modules/**", "dist/**", "dashboard/**"];

// These suites listen on the host inbox for `process.ppid` (the vitest main
// process, shared by every worker). On Windows that is one fixed named pipe
// (`\\.\pipe\open-agent-bridge-inbox-<pid>`) — XDG_RUNTIME_DIR cannot scope it —
// so running them in parallel files fails with EADDRINUSE. Run them one at a time.
const hostInboxSuites = [
  "src/__tests__/exact-session-routing.test.ts",
  "src/__tests__/host-inbox-socket.test.ts",
  "src/__tests__/omp-adapter.test.ts",
  "src/__tests__/rebind-window.test.ts",
];

export default defineConfig({
  test: {
    projects: [
      {
        test: {
          name: "unit",
          include: ["src/**/*.test.ts"],
          exclude: [...exclude, ...hostInboxSuites],
        },
      },
      {
        test: {
          name: "host-inbox",
          include: hostInboxSuites,
          exclude,
          maxWorkers: 1,
        },
      },
    ],
  },
});
