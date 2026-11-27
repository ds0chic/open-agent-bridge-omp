import { EventEmitter } from "node:events";
import { spawn } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { createHash } from "node:crypto";
import { basename } from "node:path";
import type { AddressInfo } from "node:net";
import { WebSocket, WebSocketServer } from "ws";
import { CodexAppServerClient, type InjectionContext } from "./codex-app-server-client.js";
import { ChannelTransport } from "./channel-transport.js";
import { ChannelClientRuntime } from "./channel-client-runtime.js";
import { BoundedIdSet } from "./bounded-id-set.js";
import { RegistryClient } from "./registry-client.js";
import { buildInjectionPrompt } from "./injection-prompt.js";
import { loadPromptTemplate } from "./prompt-template.js";
import { codexSessionBindingPath, removeSessionBinding, writeSessionBinding } from "./native-session.js";
import { POST_ACCEPT_FAILURE, PRE_NATIVE_FAILURE } from "./delivery-status.js";
import type { AgentRegistration, ChannelMessage } from "../types/messages.js";

/** Complete MCP stdio entry the app-server must launch. Supplying command,
 *  args AND env together avoids Codex creating an invalid env-only entry. */
export interface McpServerLaunchConfig {
  command: string;
  args: string[];
  env: Record<string, string>;
}

export interface CodexAppServerBridgeOptions {
  registryUrl?: string;
  projectPath?: string;
  /** Channel namespace. Only sessions sharing it see each other. Default: global */
  identity?: string;
  /** Port for the codex app-server process. Default: 4500 */
  appServerPort?: number;
  /** Reasoning effort for channel turns; `ultra` = proactive sub-agent delegation. */
  effort?: string;
  /** Create a bridge-owned thread (default true, headless app-bridge). Set
   *  false for `oab codex start`: the TUI's native thread is adopted, so
   *  resume/new/fork keep the user's real session addressable. */
  ownThread?: boolean;
  /** Complete open-agent-bridge MCP entry for the app-server's `-c` override. */
  mcpServer?: McpServerLaunchConfig;
}

interface QueuedMessage {
  message: ChannelMessage;
  retries: number;
  enqueuedAt: number;
}

const MAX_QUEUE_SIZE = 10;
const MAX_RETRIES = 3;
const RETRY_DELAY_MS = 5_000;
const QUEUE_STALE_CHECK_MS = 5_000;
const NO_TUI_QUEUE_TIMEOUT_MS = 30_000;
const MAX_APP_SERVER_RESTARTS = 5;
const MAX_CLIENT_RECONNECTS = 5;

/**
 * Full Codex app-server bridge daemon.
 *
 * Start flow:
 *  1. Spawns `codex app-server --listen ws://127.0.0.1:<appServerPort>`
 *  2. Waits for the app-server to be ready (polls /readyz)
 *  3. Connects to the app-server directly via CodexAppServerClient (initialize handshake)
 *  4. Connects to the registry via ChannelClientRuntime
 *  5. On channel.message: injects into Codex via client.injectMessage()
 *  6. On agentMessage from client: sends reply back to registry
 *
 * The Codex TUI connects directly to the app-server:
 *   codex --remote ws://127.0.0.1:<appServerPort>
 */
/**
 * The thread a TUI thread/start|resume|fork response puts the user in, or null.
 * The Codex TUI (0.172+) also starts `ephemeral` helper threads through the
 * same connection; the app-server closes them about a minute later. Adopting
 * one moved delivery off the user's conversation and every later message was
 * rejected with "thread not found".
 */
export function tuiConversationThreadId(result: unknown): string | null {
  if (!result || typeof result !== "object") return null;
  const r = result as { thread?: { id?: unknown; ephemeral?: unknown }; threadId?: unknown };
  if (r.thread?.ephemeral === true) return null;
  const id = r.thread?.id ?? r.threadId;
  return typeof id === "string" && id ? id : null;
}

export class CodexAppServerBridge extends EventEmitter {
  private readonly identity: string;
  private readonly registryUrl: string;
  private readonly projectPath: string;
  private readonly appServerPort: number;
  private readonly ownThread: boolean;
  private readonly mcpServer: McpServerLaunchConfig | null;
  /** WebSocket proxy the launched TUI connects through. It observes the TUI's
   *  own thread/start|resume|fork request/response, which is the exact native
   *  thread context — not a broadcast/status guess. */
  private tuiProxy: WebSocketServer | null = null;
  private tuiProxyPort: number | null = null;

  private readonly client: CodexAppServerClient;
  private readonly channelTransport: ChannelTransport;
  private readonly channelRuntime: ChannelClientRuntime;
  private readonly registry: RegistryClient;

  private appServerProcess: ChildProcess | null = null;
  private clientAgentId: string | null = null;
  private stopped = false;

  /** Queue of messages waiting for Codex to become idle */
  private readonly pendingQueue: QueuedMessage[] = [];

  /** MessageIds that have been (or are being) delivered to the underlying Codex
   *  process. Built from (a) successful injections, and (b) terminal acks from
   *  this same bridge actor when syncing the registry on startup/reconnect.
   *  Used to avoid double-injection on revive/retry/replay. Bounded to keep
   *  memory predictable in long-running daemons. */
  private readonly injectedMessageIds = new BoundedIdSet(5_000);
  private syncInFlight = false;
  /** Periodic re-sync (defense-in-depth): every 5 min the bridge pulls the
   *  registry's snapshot to recover any messages missed via the live WS path
   *  (e.g. half-open socket, lost broadcast). */
  private periodicSyncTimer: NodeJS.Timeout | null = null;
  /** Checks queued messages that cannot be injected because no Codex TUI has
   *  attached to the app-server thread yet. */
  private queueHealthTimer: NodeJS.Timeout | null = null;
  private noTuiWarningTimer: NodeJS.Timeout | null = null;
  private restartTimer: NodeJS.Timeout | null = null;
  private appServerRestarts = 0;
  private clientReconnects = 0;

  constructor(options: CodexAppServerBridgeOptions = {}) {
    super();
    this.registryUrl = options.registryUrl ?? "http://localhost:4999";
    this.projectPath = options.projectPath ?? process.cwd();
    this.identity = options.identity ?? process.env["AGENT_BRIDGE_IDENTITY"] ?? "global";
    this.appServerPort = options.appServerPort ?? 4500;
    this.ownThread = options.ownThread ?? true;
    this.mcpServer = options.mcpServer ?? null;

    this.client = new CodexAppServerClient({
      appServerUrl: `ws://127.0.0.1:${this.appServerPort}`,
      cwd: this.projectPath,
      // Channel traffic is answered in a bridge-owned thread, so we declare its
      // permissions explicitly instead of inheriting whatever the TUI negotiated.
      sandbox: "read-only",
      effort: options.effort ?? null,
      ownThread: options.ownThread ?? true,
    });

    this.channelTransport = new ChannelTransport({ registryUrl: this.registryUrl });
    this.channelRuntime = new ChannelClientRuntime({
      transport: this.channelTransport,
      reconnectDelayMs: 5_000,
      maxReconnectAttempts: 10,
    });
    this.registry = new RegistryClient(this.registryUrl);
  }

  // ── Public API ──────────────────────────────────────────────────────────────

  get status(): {
    ready: boolean;
    threadId: string | null;
    turnInProgress: boolean;
    appServerWsUrl: string;
    tuiWsUrl: string | null;
    queueSize: number;
  } {
    return {
      ready: this.client.currentThreadId !== null,
      threadId: this.client.currentThreadId,
      turnInProgress: this.client.turnInProgress,
      appServerWsUrl: `ws://127.0.0.1:${this.appServerPort}`,
      tuiWsUrl: this.tuiProxyPort ? `ws://127.0.0.1:${this.tuiProxyPort}` : null,
      queueSize: this.pendingQueue.length,
    };
  }

  async start(): Promise<void> {
    this.stopped = false;

    // 1. Spawn codex app-server
    await this.spawnAppServer();

    // 2. Connect bridge client directly to app-server (initialize handshake)
    await this.client.connect();

    // 3. Wire client events + the TUI proxy
    this.wireClientEvents();
    if (!this.ownThread) {
      try {
        await this.startTuiProxy();
      } catch (err) {
        // Direct remote still works for the initial thread; only live /new
        // tracking is lost. Do not fail the whole launch on a proxy bind.
        console.error(`[Bridge] TUI proxy unavailable: ${err instanceof Error ? err.message : err}`);
      }
    }

    // 4. Register as client in registry — activateClient now connects WS and waits for open
    await this.registerWithRegistry();
    this.wireRuntimeEvents();

    // 5. Recover any messages that arrived while this bridge was offline.
    //    Uses the registry's persisted ack ledger as source of truth.
    await this.syncMissedMessages();

    // 6. Periodic re-sync as defense-in-depth.
    this.startPeriodicSync();
    this.startQueueHealthCheck();
    this.scheduleNoTuiWarning();

    const appServerWsUrl = `ws://127.0.0.1:${this.appServerPort}`;
    if (this.client.ownsThread) {
      console.error(`[Bridge] Ready — answering channel messages in thread ${this.client.currentThreadId}.`);
      console.error(`  Attach a TUI any time with: codex --remote ${appServerWsUrl}`);
    } else {
      console.error(`[Bridge] Ready. Start Codex TUI with:`);
      console.error(`  codex --remote ${appServerWsUrl}`);
    }
  }

  private startPeriodicSync(periodMs = 5 * 60_000): void {
    if (this.periodicSyncTimer) return;
    this.periodicSyncTimer = setInterval(() => {
      void this.syncMissedMessages();
    }, periodMs);
  }

  private startQueueHealthCheck(periodMs = QUEUE_STALE_CHECK_MS): void {
    if (this.queueHealthTimer) return;
    this.queueHealthTimer = setInterval(() => {
      void this.failStaleQueuedMessages();
    }, periodMs);
  }

  private scheduleNoTuiWarning(delayMs = 10_000): void {
    // Owning a thread means delivery never depends on a TUI — nothing to warn about.
    if (this.client.ownsThread) return;
    if (this.noTuiWarningTimer) return;
    this.noTuiWarningTimer = setTimeout(() => {
      this.noTuiWarningTimer = null;
      if (this.stopped || this.client.currentThreadId) return;
      console.error(
        `[Bridge] WARN: No Codex TUI attached. Bridge will queue messages until you run:\n` +
          `  codex --remote ws://127.0.0.1:${this.appServerPort}`,
      );
    }, delayMs);
  }

  async stop(): Promise<void> {
    this.stopped = true;
    if (this.restartTimer) {
      clearTimeout(this.restartTimer);
      this.restartTimer = null;
    }
    // Cancel a turn we started rather than leaving Codex burning tokens on an
    // answer nobody will read.
    if (this.client.turnInProgress) {
      await this.client.interruptTurn();
    }
    if (this.periodicSyncTimer) {
      clearInterval(this.periodicSyncTimer);
      this.periodicSyncTimer = null;
    }
    if (this.queueHealthTimer) {
      clearInterval(this.queueHealthTimer);
      this.queueHealthTimer = null;
    }
    if (this.noTuiWarningTimer) {
      clearTimeout(this.noTuiWarningTimer);
      this.noTuiWarningTimer = null;
    }

    for (const client of this.tuiProxy?.clients ?? []) {
      try { client.terminate(); } catch { /* ignore */ }
    }
    this.tuiProxy?.close();
    this.tuiProxy = null;
    this.tuiProxyPort = null;
    removeSessionBinding(codexSessionBindingPath(this.appServerWsUrl));
    this.client.disconnect();
    if (this.appServerProcess && !this.appServerProcess.killed) {
      this.appServerProcess.kill("SIGTERM");
    }
    if (this.clientAgentId) {
      try {
        await this.channelRuntime.deactivateClient?.();
      } catch { /* ignore */ }
    }
  }

  /** `-c` overrides for a complete MCP stdio entry. */
  private mcpConfigArgs(): string[] {
    if (!this.mcpServer) return [];
    const prefix = "mcp_servers.open-agent-bridge";
    const overrides = [
      `${prefix}.command=${JSON.stringify(this.mcpServer.command)}`,
      `${prefix}.args=${JSON.stringify(this.mcpServer.args)}`,
      ...Object.entries(this.mcpServer.env).map(
        ([key, value]) => `${prefix}.env.${key}=${JSON.stringify(value)}`,
      ),
      `${prefix}.env.AGENT_BRIDGE_CODEX_WS_URL=${JSON.stringify(this.appServerWsUrl)}`,
    ];
    return overrides.flatMap((override) => ["-c", override]);
  }

  /** Proxy the launched TUI's WS. A thread/start|resume|fork response names the
   *  exact native thread that client is now in, which is the only safe switch
   *  signal (broadcasts/status changes are shared with subagents/other UIs). */
  private async startTuiProxy(): Promise<void> {
    const proxy = new WebSocketServer({ host: "127.0.0.1", port: 0 });
    await new Promise<void>((resolve, reject) => {
      proxy.once("listening", () => resolve());
      proxy.once("error", reject);
    });
    this.tuiProxy = proxy;
    this.tuiProxyPort = (proxy.address() as AddressInfo).port;
    console.error(`[Bridge] TUI thread proxy at ws://127.0.0.1:${this.tuiProxyPort}`);
    proxy.on("connection", (tui) => this.bridgeTuiSocket(tui));
  }

  private bridgeTuiSocket(tui: WebSocket): void {
    const upstream = new WebSocket(this.appServerWsUrl);
    const pending = new Map<number, string>();
    const buffered: string[] = [];
    const forwardToApp = (text: string) => {
      if (upstream.readyState === WebSocket.OPEN) upstream.send(text);
      else buffered.push(text);
    };
    tui.on("message", (raw) => {
      const text = raw.toString();
      try {
        const message = JSON.parse(text) as { id?: number; method?: string };
        if (
          message.id !== undefined &&
          (message.method === "thread/start" || message.method === "thread/resume" || message.method === "thread/fork")
        ) {
          pending.set(message.id, message.method);
        }
      } catch {
        // not JSON — forward verbatim
      }
      forwardToApp(text);
    });
    upstream.on("open", () => {
      for (const text of buffered.splice(0)) upstream.send(text);
    });
    upstream.on("message", (raw) => {
      const text = raw.toString();
      try {
        const message = JSON.parse(text) as { id?: number; result?: unknown };
        if (message.id !== undefined && pending.has(message.id)) {
          pending.delete(message.id);
          const threadId = tuiConversationThreadId(message.result);
          if (threadId) this.adoptTuiThread(threadId);
        }
      } catch {
        // not JSON
      }
      if (tui.readyState === WebSocket.OPEN) tui.send(text);
    });
    const closeBoth = () => {
      try { tui.close(); } catch { /* ignore */ }
      try { upstream.close(); } catch { /* ignore */ }
    };
    tui.on("close", closeBoth);
    upstream.on("close", closeBoth);
    tui.on("error", closeBoth);
    upstream.on("error", closeBoth);
  }

  private adoptTuiThread(threadId: string): void {
    if (threadId === this.client.currentThreadId) return;
    console.error(`[Bridge] TUI selected native thread ${threadId}`);
    this.client.adoptThreadId(threadId);
  }

  // ── App-server spawning ─────────────────────────────────────────────────────

  private async spawnAppServer(): Promise<void> {
    const listenUrl = `ws://127.0.0.1:${this.appServerPort}`;
    console.error(`[Bridge] Spawning codex app-server on ${listenUrl}`);

    // The app-server — not the TUI — is what launches Codex's MCP servers, so
    // this is where our identity has to be injected. A Codex session registers
    // two entries (this bridge and the MCP client inside Codex); without this
    // the inner client stayed in `global` while the bridge sat in the requested
    // namespace, splitting the pair across the identity wall.
    const appServerEnv: NodeJS.ProcessEnv = {
      ...process.env,
      AGENT_BRIDGE_PROJECT: this.projectPath,
      // The adapter inherits this either from the app-server env or, on builds
      // that build MCP env from config, from the -c override below.
      AGENT_BRIDGE_CODEX_WS_URL: listenUrl,
    };
    if (this.identity && this.identity !== "global") {
      appServerEnv.AGENT_BRIDGE_IDENTITY = this.identity;
    }

    this.appServerProcess = spawn(
      "codex",
      [
        "app-server",
        "--enable",
        "tui_app_server",
        "--listen",
        listenUrl,
        // Codex builds MCP servers from their declaration. An env-only `-c`
        // creates an entry without a transport, so pass the COMPLETE entry
        // (command + args + env) that this launch actually needs.
        ...this.mcpConfigArgs(),
      ],
      {
        stdio: ["ignore", "pipe", "pipe"],
        cwd: this.projectPath,
        env: appServerEnv,
      },
    );

    this.appServerProcess.stdout?.on("data", (d: Buffer) => {
      process.stderr.write(`[app-server] ${d.toString()}`);
    });
    this.appServerProcess.stderr?.on("data", (d: Buffer) => {
      process.stderr.write(`[app-server] ${d.toString()}`);
    });
    this.appServerProcess.on("exit", (code) => {
      if (this.stopped) return;
      console.error(`[Bridge] app-server exited (code ${code ?? "unknown"})`);
      this.scheduleAppServerRestart();
    });

    await this.waitForAppServer(listenUrl);
  }

  /**
   * Reconnect after the WebSocket drops while the app-server is still alive —
   * which happens in practice, e.g. when a TUI attaches. Previously the bridge
   * only logged the disconnect and stayed registered as healthy while being
   * unable to deliver anything.
   *
   * Only handles the socket: if the process itself died, its `exit` handler
   * owns the recovery and respawns, so we stay out of its way.
   */
  private scheduleClientReconnect(): void {
    if (this.stopped || this.restartTimer) return;
    const processAlive =
      this.appServerProcess && !this.appServerProcess.killed && this.appServerProcess.exitCode === null;
    if (!processAlive) return; // the exit handler will respawn it

    if (this.clientReconnects >= MAX_CLIENT_RECONNECTS) {
      console.error(`[Bridge] gave up reconnecting to the app-server after ${this.clientReconnects} attempts`);
      return;
    }
    const attempt = ++this.clientReconnects;
    const delayMs = Math.min(500 * 2 ** (attempt - 1), 10_000);
    console.error(`[Bridge] reconnecting to app-server in ${delayMs}ms (attempt ${attempt}/${MAX_CLIENT_RECONNECTS})`);

    this.restartTimer = setTimeout(() => {
      this.restartTimer = null;
      void (async () => {
        if (this.stopped) return;
        try {
          await this.client.connect();
          this.clientReconnects = 0;
          this.writeSessionBindingFile();
          await this.ensureRegistrationSession();
          console.error("[Bridge] reconnected to app-server");
          this.drainQueue();
        } catch (err) {
          console.error(`[Bridge] reconnect failed: ${err instanceof Error ? err.message : err}`);
          this.scheduleClientReconnect();
        }
      })();
    }, delayMs);
  }

  /**
   * Bring the app-server back after an unexpected exit. Without this the bridge
   * stayed alive but permanently unable to deliver: it kept accepting channel
   * messages into its queue with no runtime behind them.
   *
   * Reconnecting re-runs `thread/start`, so the bridge owns a fresh thread —
   * the previous one died with the process anyway.
   */
  private scheduleAppServerRestart(): void {
    if (this.stopped || this.restartTimer) return;
    if (this.appServerRestarts >= MAX_APP_SERVER_RESTARTS) {
      console.error(
        `[Bridge] app-server exited ${this.appServerRestarts} times — giving up. ` +
          `Restart the bridge once Codex is healthy.`,
      );
      return;
    }
    const attempt = ++this.appServerRestarts;
    const delayMs = Math.min(1_000 * 2 ** (attempt - 1), 15_000);
    console.error(`[Bridge] restarting app-server in ${delayMs}ms (attempt ${attempt}/${MAX_APP_SERVER_RESTARTS})`);

    this.restartTimer = setTimeout(() => {
      this.restartTimer = null;
      void (async () => {
        if (this.stopped) return;
        try {
          this.client.disconnect();
          await this.spawnAppServer();
          await this.client.connect();
          this.writeSessionBindingFile();
          await this.ensureRegistrationSession();
          console.error("[Bridge] app-server restarted and reconnected");
          this.drainQueue();
        } catch (err) {
          console.error(`[Bridge] app-server restart failed: ${err instanceof Error ? err.message : err}`);
          this.scheduleAppServerRestart();
        }
      })();
    }, delayMs);
  }

  private async waitForAppServer(wsUrl: string, maxWaitMs = 15_000): Promise<void> {
    const healthUrl = wsUrl.replace("ws://", "http://") + "/readyz";
    const deadline = Date.now() + maxWaitMs;

    while (Date.now() < deadline) {
      try {
        const res = await fetch(healthUrl, { signal: AbortSignal.timeout(1_000) });
        if (res.ok) {
          console.error(`[Bridge] app-server ready at ${healthUrl}`);
          return;
        }
      } catch { /* not ready yet */ }
      await new Promise((r) => setTimeout(r, 300));
    }
    throw new Error(`Codex app-server did not become ready within ${maxWaitMs}ms`);
  }

  // ── Client event wiring ─────────────────────────────────────────────────────

  private wireClientEvents(): void {
    this.client.on("threadDetected", (threadId) => {
      console.error(`[Bridge] Thread detected: ${threadId}`);
      this.writeSessionBindingFile();
      void this.ensureRegistrationSession();
      this.drainQueue();
    });

    this.client.on("turnStarted", (turnId) => {
      console.error(`[Bridge] Turn started: ${turnId}`);
    });

    this.client.on("turnCompleted", (turnId) => {
      console.error(`[Bridge] Turn completed: ${turnId}`);
      void this.drainQueue();
    });

    this.client.on("injectionAccepted", (ctx) => {
      void this.channelTransport.postChannelAck({
        conversationId: ctx.conversationId,
        messageId: ctx.messageId,
        attemptCount: ctx.attemptCount,
        state: "displayed_to_client",
        actorId: this.clientAgentId ?? "codex-app-bridge",
        actorType: "bridge",
        detail: "turn accepted by the native Codex thread",
      });
    });

    this.client.on("agentMessage", (text, ctx) => {
      if (!ctx) return;
      console.error(`[Bridge] agentMessage captured (${text.length} chars), sending reply`);
      void this.sendReplyToRegistry(text, ctx);
    });

    // The message was already acked displayed_to_client when turn/start went
    // out; without this a rejected or failed turn leaves the sender waiting forever.
    this.client.on("injectionRejected", (ctx, reason, kind) => {
      if (kind === "rejected") {
        // turn/start itself was refused: the native session never accepted it,
        // so a manual resend is safe (and must bypass the in-memory dedup).
        this.injectedMessageIds.delete(ctx.messageId);
      }
      void this.channelTransport.postChannelAck({
        conversationId: ctx.conversationId,
        messageId: ctx.messageId,
        attemptCount: ctx.attemptCount,
        state: "failed",
        actorId: this.clientAgentId ?? "codex-app-bridge",
        actorType: "bridge",
        detail:
          kind === "rejected"
            ? `${PRE_NATIVE_FAILURE} Codex rejected turn/start: ${reason}`
            : `${POST_ACCEPT_FAILURE} Codex turn failed after acceptance: ${reason}`,
      });
    });

    this.client.on("disconnected", () => {
      console.error(`[Bridge] App-server client disconnected`);
      this.scheduleClientReconnect();
    });
  }

  // ── Registry client setup ───────────────────────────────────────────────────

  private get appServerWsUrl(): string {
    return `ws://127.0.0.1:${this.appServerPort}`;
  }

  /** Publish the exact thread id for the MCP adapter(s) running inside this
   *  app-server. Keyed by the explicit WS endpoint, so a different launch (or
   *  a different app-server) can never read it. */
  private writeSessionBindingFile(): void {
    const threadId = this.client.currentThreadId;
    if (!threadId) return;
    writeSessionBinding(codexSessionBindingPath(this.appServerWsUrl), {
      version: 1,
      client: "codex",
      sessionId: threadId,
      endpoint: this.appServerWsUrl,
      projectPath: this.projectPath,
      updatedAt: Date.now(),
    });
  }

  private async registerWithRegistry(): Promise<void> {
    this.writeSessionBindingFile();
    this.clientAgentId = this.buildClientAgentId(this.client.currentThreadId);
    await this.channelRuntime.activateClient(this.buildRegistration());
    if (!this.client.currentThreadId) {
      console.error("[Bridge] Waiting for the Codex TUI to create/resume its native thread...");
    }
    console.error(`[Bridge] Registered with registry as ${this.clientAgentId}`);
  }

  private buildRegistration(): AgentRegistration {
    const projectName = basename(this.projectPath);
    const threadId = this.client.currentThreadId;
    return {
      agentId: this.clientAgentId!,
      name: projectName,
      url: "",
      wsUrl: "",
      port: 0,
      projectPath: this.projectPath,
      projectName,
      projectType: "unknown",
      card: {
        name: projectName,
        description: `Codex app-server bridge — ${projectName}`,
        url: "",
        version: "0.1.0",
        protocolVersion: "0.3.0",
        capabilities: {
          streaming: false,
          pushNotifications: false,
          stateTransitionHistory: false,
        },
        defaultInputModes: ["text"],
        defaultOutputModes: ["text"],
        skills: [],
      },
      registeredAt: Date.now(),
      entryType: "client",
      identity: this.identity,
      clientInfo: { clientName: "codex", clientVersion: "app-server-bridge" },
      ...(threadId
        ? { session: { client: "codex", id: threadId, transport: { kind: "ws", endpoint: this.appServerWsUrl } } }
        : { sessionStatus: "unbound" as const }),
    };
  }

  private buildClientAgentId(threadId: string | null): string {
    const subject = threadId
      ? `codex-app-bridge\n${this.identity}\n${threadId}`
      : `codex-app-bridge\n${this.projectPath}\n${this.identity}\nunbound`;
    const hash = createHash("sha1")
      .update(subject)
      .digest("hex")
      .slice(0, 12);
    return `client-codex-bridge-${hash}`;
  }

  /** Follow a TUI-created thread (legacy mode) with a new exact address. */
  private async ensureRegistrationSession(): Promise<void> {
    const threadId = this.client.currentThreadId;
    if (!threadId) return;
    this.writeSessionBindingFile();
    const nextAgentId = this.buildClientAgentId(threadId);
    if (nextAgentId === this.clientAgentId) return;
    console.error(`[Bridge] Exact thread changed: ${this.clientAgentId} → ${nextAgentId}`);
    this.clientAgentId = nextAgentId;
    try {
      await this.channelRuntime.deactivateClient();
      await this.channelRuntime.activateClient(this.buildRegistration());
    } catch (err) {
      console.error(`[Bridge] re-registering the new thread failed: ${err instanceof Error ? err.message : err}`);
    }
  }

  // ── Runtime event wiring ───────────────────────────────────────────────────

  private wireRuntimeEvents(): void {
    this.channelRuntime.on("ws.open", () => {
      console.error("[Bridge] WebSocket connected to registry");
      // Re-identify so the registry maps this WS to our agentId for targeted delivery.
      this.channelRuntime.identify();
      // Recover any messages that may have arrived while the WS was disconnected.
      void this.syncMissedMessages();
    });

    this.channelRuntime.on("channel.message", (message) => {
      if (message.toAgentId && message.toAgentId !== this.clientAgentId) return;
      if (message.fromAgentId === this.clientAgentId) return;

      // Dedup: the same channel.message can arrive multiple times — e.g. when the
      // sender retries `POST /channel/messages`, when a conversation is revived,
      // or when a sync replays a snapshot that overlaps with live broadcasts.
      // A validated manual resend carries attemptCount > 1 and is allowed.
      if ((message.attemptCount ?? 1) > 1) this.injectedMessageIds.delete(message.messageId);
      if (this.injectedMessageIds.has(message.messageId)) {
        console.error(
          `[Bridge] Skipping already-injected ${message.messageId} (conv: ${message.conversationId})`,
        );
        return;
      }

      console.error(
        `[Bridge] Channel message received from ${message.fromAgentId} (conv: ${message.conversationId})`,
      );
      void this.channelTransport.postChannelAck({
        conversationId: message.conversationId,
        messageId: message.messageId,
        state: "delivered_to_bridge",
        actorId: this.clientAgentId ?? "codex-app-bridge",
        actorType: "bridge",
        detail: "Codex app-server bridge received channel message",
      });
      this.enqueueOrInject(message);
    });
  }

  // ── Registry sync ───────────────────────────────────────────────────────────

  /** Replay any messages from the registry that this bridge hasn't yet displayed.
   *
   *  We treat the registry's persisted ack ledger as the source of truth for
   *  "did this bridge already submit this message to Codex?". A message is
   *  considered handled only after this bridge records `displayed_to_client`,
   *  `answered`, or `failed`. `delivered_to_bridge` is intentionally not
   *  terminal: it only means the daemon saw the channel message, and those are
   *  exactly the messages sync must recover if injection was interrupted. */
  private async syncMissedMessages(): Promise<void> {
    if (this.syncInFlight) return;
    if (!this.clientAgentId) return;
    this.syncInFlight = true;
    try {
      const entries = await this.registry.listChannelConversations();
      let replayed = 0;
      for (const entry of entries) {
        const snapshot = await this.registry.getChannelConversation(entry.conversationId);
        if (!snapshot) continue;

        // Build the set of messageIds that this bridge actor has already handled.
        for (const ack of snapshot.acknowledgements ?? []) {
          if (
            ack.actorId === this.clientAgentId &&
            (ack.state === "displayed_to_client" ||
              ack.state === "answered" ||
              ack.state === "failed")
          ) {
            this.injectedMessageIds.add(ack.messageId);
          }
        }

        // Replay messages that target us (or are broadcast) and haven't been handled.
        for (const msg of snapshot.messages) {
          if (msg.fromAgentId === this.clientAgentId) continue;
          if (msg.toAgentId && msg.toAgentId !== this.clientAgentId) continue;
          if (this.injectedMessageIds.has(msg.messageId)) continue;
          if (msg.expiresAt && msg.expiresAt <= Date.now()) continue;
          console.error(
            `[Bridge] Replaying missed message ${msg.messageId} from ${msg.fromAgentId} (conv: ${msg.conversationId})`,
          );
          this.enqueueOrInject(msg);
          replayed++;
        }
      }
      if (replayed > 0) {
        console.error(`[Bridge] Sync replayed ${replayed} missed message(s) from registry`);
      }
    } catch (err) {
      console.error(
        `[Bridge] Registry sync failed: ${err instanceof Error ? err.message : String(err)}`,
      );
    } finally {
      this.syncInFlight = false;
    }
  }

  // ── Message injection ───────────────────────────────────────────────────────

  private enqueueOrInject(message: ChannelMessage): void {
    // A validated manual resend (attemptCount > 1) must bypass the dedup that
    // blocked the original failed attempt; retries are only issued by the
    // registry after pre-native failure proof.
    if ((message.attemptCount ?? 1) > 1) this.injectedMessageIds.delete(message.messageId);
    if (this.pendingQueue.some((item) => item.message.messageId === message.messageId)) {
      console.error(`[Bridge] Skipping already-queued ${message.messageId}`);
      return;
    }
    if (!this.client.turnInProgress && this.client.currentThreadId) {
      this.injectNow(message);
    } else {
      if (this.pendingQueue.length >= MAX_QUEUE_SIZE) {
        const dropped = this.pendingQueue.shift();
        console.error(`[Bridge] Queue full, dropping oldest: ${dropped?.message.messageId}`);
      }
      this.pendingQueue.push({ message, retries: 0, enqueuedAt: Date.now() });
      console.error(`[Bridge] Queued message (queue size: ${this.pendingQueue.length})`);
    }
  }

  private injectNow(message: ChannelMessage, retries = 0): void {
    const ctx: InjectionContext = {
      conversationId: message.conversationId,
      messageId: message.messageId,
      attemptCount: message.attemptCount,
      fromAgentId: message.fromAgentId,
      expectsResponse: message.expectsResponse === true,
    };

    const prompt = buildInjectionPrompt(message, { relayed: true, template: loadPromptTemplate() });
    const injected = this.client.injectMessage(prompt, ctx);

    if (!injected) {
      console.error(`[Bridge] Injection failed, re-queuing ${message.messageId}`);
      this.pendingQueue.unshift({ message, retries: retries + 1, enqueuedAt: Date.now() });
      setTimeout(() => this.drainQueue(), RETRY_DELAY_MS);
    } else {
      // Record the injection BEFORE the ack so a re-broadcast that races with the
      // ack-write can't slip through the dedup check.
      this.injectedMessageIds.add(message.messageId);
      void this.channelTransport.postChannelAck({
        conversationId: message.conversationId,
        messageId: message.messageId,
        state: "displayed_to_client",
        attemptCount: message.attemptCount,
        actorId: this.clientAgentId ?? "codex-app-bridge",
        actorType: "bridge",
        detail: "turn/start sent to Codex app-server",
      });
    }
  }

  private drainQueue(): void {
    if (this.pendingQueue.length === 0) return;
    if (this.client.turnInProgress) return;
    if (!this.client.currentThreadId) return;

    const item = this.pendingQueue.shift();
    if (item) {
      if (item.retries >= MAX_RETRIES) {
        console.error(`[Bridge] Dropping message ${item.message.messageId} after ${MAX_RETRIES} retries`);
        void this.channelTransport.postChannelAck({
          conversationId: item.message.conversationId,
          messageId: item.message.messageId,
          state: "failed",
          actorId: this.clientAgentId ?? "codex-app-bridge",
          actorType: "bridge",
          detail: `Dropped after ${MAX_RETRIES} injection retries`,
        });
        return;
      }
      this.injectNow(item.message, item.retries);
    }
  }

  private async failStaleQueuedMessages(now = Date.now()): Promise<void> {
    if (this.pendingQueue.length === 0) return;
    if (this.client.currentThreadId) return;

    const stillPending: QueuedMessage[] = [];
    const stale: QueuedMessage[] = [];
    for (const item of this.pendingQueue) {
      if (now - item.enqueuedAt >= NO_TUI_QUEUE_TIMEOUT_MS) stale.push(item);
      else stillPending.push(item);
    }

    if (stale.length === 0) return;
    this.pendingQueue.length = 0;
    this.pendingQueue.push(...stillPending);

    const detail =
      `No Codex TUI attached to bridge app-server. Run: ` +
      `codex --remote ws://127.0.0.1:${this.appServerPort}`;
    for (const item of stale) {
      console.error(`[Bridge] Failing queued message ${item.message.messageId}: ${detail}`);
      await this.channelTransport.postChannelAck({
        conversationId: item.message.conversationId,
        messageId: item.message.messageId,
        state: "failed",
        actorId: this.clientAgentId ?? "codex-app-bridge",
        actorType: "bridge",
        detail,
      });
    }
  }

  // The injection prompt is built by the shared `injection-prompt` module so the
  // bridge emits consistent, prompt-engineered text into the Codex CLI.

  // ── Reply sending ───────────────────────────────────────────────────────────

  private async sendReplyToRegistry(text: string, ctx: InjectionContext): Promise<void> {
    if (!ctx.expectsResponse) {
      console.error(`[Bridge] Suppressing channel reply for fire-and-forget message ${ctx.messageId}`);
      return;
    }

    try {
      await this.channelTransport.postChannelMessage({
        fromAgentId: this.clientAgentId!,
        toAgentId: ctx.fromAgentId,
        conversationId: ctx.conversationId,
        replyTo: ctx.messageId,
        content: text,
        kind: "chat",
        expectsResponse: false,
      });

      await this.channelTransport.postChannelAck({
        conversationId: ctx.conversationId,
        messageId: ctx.messageId,
        state: "answered",
        actorId: this.clientAgentId ?? "codex-app-bridge",
        actorType: "bridge",
        detail: "Codex responded via agentMessage",
      });

      console.error(`[Bridge] Reply sent for conversation ${ctx.conversationId}`);
    } catch (err) {
      console.error(
        `[Bridge] Failed to send reply: ${err instanceof Error ? err.message : err}`,
      );
    }
  }
}
