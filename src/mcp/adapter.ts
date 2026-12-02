/**
 * MCP Adapter — Bridges the channel system as MCP tools for Claude Code, OpenCode, Codex, and Antigravity
 *
 * AUTO MODE (default):
 *   If no registry is running at localhost:4999, starts one in-process.
 *   Also auto-starts a local agent for the current working directory.
 *   This means `mcp start` is fully self-contained — no manual setup needed.
 *
 * MANUAL MODE:
 *   Run registry + agents separately, then `mcp start` discovers them.
 *
 * Exposed tools (4):
 *   list_agents            — discover connected agents and client sessions
 *   message_client_session — send a channel message to a client session
 *   reply                  — reply to an incoming channel message
 *   channel_inbox          — inspect pending channel conversations
 */

import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import type { Transport } from "@modelcontextprotocol/sdk/shared/transport.js";
import type { Server as HttpServer } from "node:http";
import { createHash } from "node:crypto";
import { writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { basename, join } from "node:path";
import { fileURLToPath } from "node:url";
import { z } from "zod";
import { detectProjectType } from "../agent/project-detector.js";
import { RegistryClient } from "../client/registry-client.js";
import { ChannelTransport } from "../client/channel-transport.js";
import { ChannelClientRuntime } from "../client/channel-client-runtime.js";
import { ConversationService } from "../client/conversation-service.js";
import { DefaultClientProfileResolver, type ClientBehaviorProfile } from "../client/client-profile-resolver.js";
import { BoundedIdSet } from "../client/bounded-id-set.js";
import { buildInjectionPrompt } from "../client/injection-prompt.js";
import { loadPromptTemplate } from "../client/prompt-template.js";
import {
  claudeInboxSocketAvailable,
  deliverViaClaudeInboxSocket,
  sameClaudeInboxSocket,
} from "../client/claude-inbox-socket.js";
import { deliverViaCodexThread } from "../client/codex-daemon-socket.js";
import {
  DELIVERY_UNKNOWN,
  POST_ACCEPT_FAILURE,
  PRE_NATIVE_FAILURE,
} from "../client/delivery-status.js";
import { classifyMessageStatus } from "../client/message-status.js";
import { deliverViaHostInbox, parentHostInboxSocket } from "../client/host-inbox-socket.js";
import {
  EXACT_SESSION_CLIENTS,
  type ResolvedSessionBinding,
  type SessionBinding,
  resolveHostSessionBinding,
  sameNativeSession,
} from "../client/native-session.js";
import { readAgyConversation, sendUserCascadeMessage } from "../client/antigravity-ls-client.js";
import { deliverViaGrokLeader, isGrokLeader } from "../client/grok-leader-client.js";

/** Clients whose in-process component (plugin / extension) opens a host inbox socket. */
const HOST_INBOX_CLIENTS = new Set(["opencode", "omp"]);

/** Terminal ACK recovery: fast retries, then an in-memory pending queue with
 *  slow retries and replay on the next WS identify. */
const ACK_FAST_ATTEMPTS = 30;
const ACK_FAST_RETRY_MS = 2_000;
const ACK_SLOW_RETRY_MS = 10_000;
const REGISTRY_START_RACE_TIMEOUT_MS = 10_000;
const REGISTRY_START_RACE_RETRY_MS = 200;

interface ChannelAckRequest {
  conversationId: string;
  messageId: string;
  state: "queued" | "delivered_to_bridge" | "displayed_to_client" | "answered" | "failed";
  actorId: string;
  actorType: "registry" | "bridge" | "client" | "agent";
  detail?: string;
  attemptCount?: number;
}

interface PendingTerminalAck {
  ack: ChannelAckRequest;
  timer: NodeJS.Timeout | null;
  retrying: boolean;
}
import { selectConversationsToClear } from "./clear-scope.js";
import { RegistryServer } from "../registry/server.js";
import type {
  RegistryEntry,
  AgentMessage,
  ChannelMessage,
  ChannelConversationSnapshot,
  AgentRegistration,
} from "../types/messages.js";

export interface McpAdapterOptions {
  registryUrl?: string;
  /** Auto-start registry if none found (default: true) */
  auto?: boolean;
  /** Project path used for client registration (default: cwd) */
  projectPath?: string;
  /** Channel namespace for this session. Only sessions sharing the same identity
   *  see each other's messages/peers. Defaults to "global". */
  identity?: string;
}

/**
 * Canonical taxonomy of peers reachable through open-agent-bridge.
 *
 * - `claude-code`      Claude Code session (single registry entry per session).
 * - `opencode-code`    OpenCode MCP session — used by the LLM for tool calls.
 *                      Always paired with `opencode-bridge` when the plugin is
 *                      installed.
 * - `opencode-bridge`  OpenCode plugin bridge — injects messages as new turns
 *                      via `session.prompt_async`. Analogous to `codex-bridge`.
 * - `codex-bridge`     Codex daemon that injects messages as new turns into the
 *                      Codex CLI. Always paired with `codex-inner` for the same
 *                      `projectPath`.
 * - `codex-inner`      Inner MCP client running inside a Codex session — used
 *                      by Codex's LLM to call `reply` and to poll `channel_inbox`.
 * - `antigravity-inner` Inner MCP client inside an Antigravity (`agy`) session.
 *                      Antigravity has no bridge daemon — it reaches the channel
 *                      via MCP tools plus its native Stop/SessionStart hooks.
 * - `dashboard-ui`     The local dashboard web UI (never a valid send target).
 * - `unknown`          Catch-all for anything that doesn't match the heuristics.
 */
/** Subset of MCP client capabilities we care about for server→client push.
 *  `sampling` lets the bridge call `createMessage` (autonomous delegation);
 *  `elicitation` lets it inject an interaction into the live agent flow. */
export interface ClientCapabilitiesSnapshot {
  sampling?: unknown;
  elicitation?: unknown;
  roots?: unknown;
  [key: string]: unknown;
}

/** Build a stable address from (clientName, identity, nativeSessionId).
 *  Resuming the same native session keeps its address across directories;
 *  /new, /clear, fork and switching to another session change it.
 *  Clients without a native id retain project-scoped addresses. */
export function buildStableClientAgentId(
  clientName: string,
  projectPath: string,
  identity = "global",
  nativeSessionId?: string,
): string {
  const subject = nativeSessionId
    ? `${clientName}\n${identity}\n${nativeSessionId}`
    : `${clientName}\n${projectPath}\n${identity}`;
  const digest = createHash("sha1").update(subject).digest("hex").slice(0, 12);
  return `client-${clientName}-${digest}`;
}

export type PeerType =
  | "claude-code"
  | "codex-bridge"
  | "codex-inner"
  | "antigravity-inner"
  | "opencode-code"
  | "opencode-bridge"
  | "omp-code"
  | "grok-code"
  | "dashboard-ui"
  | "unknown";

/** Classify a registry entry into one of the well-known peer types so callers
 *  (and the LLM consuming `list_agents` / `channel_inbox` output) can tell at
 *  a glance whether a row is Claude Code, a Codex bridge daemon, or the inner
 *  MCP client of one of those agents.
 *
 *  Heuristic: `clientVersion` is authoritative for the Codex bridge
 *  (`app-server-bridge`); for everything else we read `clientName`. The
 *  dashboard UI is recognized by its stable agentId. Pure function — safe to
 *  import in tests. */
export function getPeerType(entry: RegistryEntry): PeerType {
  if (entry.agentId === "client-dashboard-ui") return "dashboard-ui";
  const clientName = (entry.clientInfo?.clientName ?? "").toLowerCase();
  const clientVersion = entry.clientInfo?.clientVersion ?? "";
  if (clientName === "claude-code" || clientName === "claude") return "claude-code";
  if (clientVersion === "opencode-plugin-bridge") return "opencode-bridge";
  if (clientName === "opencode" || clientName.includes("opencode")) return "opencode-code";
  if (clientVersion === "app-server-bridge") return "codex-bridge";
  if (clientName.includes("codex")) return "codex-inner";
  if (clientName.includes("antigravity") || clientName === "agy") return "antigravity-inner";
  // OMP's MCP client identifies itself as `omp-coding-agent`.
  if (clientName === "omp" || clientName.startsWith("omp-") || clientName.includes("oh-my-pi")) return "omp-code";
  // Grok Build's MCP client identifies itself as `grok-shell-<server name>`.
  if (clientName === "grok" || clientName.startsWith("grok-shell-")) return "grok-code";
  return "unknown";
}

/** Human-friendly label derived from the peer type — used as a `[Codex bridge]`
 *  prefix in the textual rendering of `list_agents` / `channel_inbox`. */
export function getPeerTypeLabel(entry: RegistryEntry): string {
  switch (getPeerType(entry)) {
    case "claude-code":
      return "Claude Code";
    case "opencode-code":
      return "OpenCode";
    case "opencode-bridge":
      return "OpenCode bridge";
    case "codex-bridge":
      return "Codex bridge";
    case "codex-inner":
      return "Codex inner";
    case "antigravity-inner":
      return "Antigravity inner";
    case "omp-code":
      return "OMP";
    case "grok-code":
      return "Grok Build";
    case "dashboard-ui":
      return "Dashboard UI";
    default:
      return entry.clientInfo?.clientName ?? "unknown";
  }
}

/** Infer whether a proactive channel message is asking the recipient to answer.
 *  Explicit tool input still wins; this only handles omitted `expectsResponse`.
 *
 *  Default is **true** (reply expected). Agent-to-agent channel messages are a
 *  conversation contract — the receiver should answer unless the sender
 *  explicitly opted into fire-and-forget. This matches the previous behavior
 *  pre-inference where `?? true` was the literal default in the adapter.
 *
 *  The earlier "look for question marks, confirma, ack…" approach inverted the
 *  default and made plain conversational messages ("hola mundo", "el deploy
 *  terminó") fall into informational/no-reply, leaving the sender hanging. */
export function inferExpectsResponse(message: string): boolean {
  const normalized = message
    .toLowerCase()
    .normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "");

  // Only these explicit markers downgrade the message to informational.
  // Anything else is treated as conversational and SHOULD be replied to.
  const noResponsePatterns = [
    /\bno (?:hace falta|necesito|requiero|requiere|respondas|responder|respuesta)\b/,
    /\b(?:sin|no) respuesta\b/,
    /\bno reply\b/,
    /\bno response (?:needed|required)\b/,
    /\bfyi\b/,
    /\bf\.?y\.?i\.?\b/,
    /\bsolo inform(?:o|ativo|acion)\b/,
    /\bjust (?:fyi|info|letting you know)\b/,
    /\bfor your (?:information|info)\b/,
    /\binformational only\b/,
    /\b(?:no need|don'?t need)\s+to (?:reply|respond|answer)\b/,
  ];
  if (noResponsePatterns.some((pattern) => pattern.test(normalized))) return false;

  return true;
}

type AgentBridgeGuideTopic =
  | "overview"
  | "setup"
  | "send"
  | "reply"
  | "acks"
  | "troubleshooting"
  | "all";

function buildAgentBridgeGuide(topic: AgentBridgeGuideTopic): string {
  const sections: Record<Exclude<AgentBridgeGuideTopic, "all">, string> = {
    overview: [
      "# open-agent-bridge MCP guide",
      "",
      "Use this MCP server to send channel messages between Claude Code, Codex, OpenCode, OMP, and Antigravity (`agy`) sessions.",
      "",
      "Tools:",
      "- `agent_bridge_guide(topic?)`: read this usage guide.",
      "- `list_agents(includeClients=true)`: discover peers. Client rows include labels such as `[Claude Code]`, `[Codex inner]`, `[OpenCode]`, `[OMP]`, `[Antigravity inner]`.",
      "- `message_client_session(...)`: proactively send a message to another client session.",
      "- `channel_inbox(pendingOnly=true)`: inspect inbound pending conversations and get `replyWith` values.",
      "- `reply(...)`: respond to an inbound pending message using `replyWith` verbatim.",
      "",
      "Every client receives a message as a new turn in its live session: Claude Code (≥ 2.1.224) through its inbox socket, Codex (≥ 0.162) through its app-server daemon, OpenCode 2 and OMP through their plugin / extension, and `agy` through its language server once the session is attached. The receiver answers with `reply`. A Codex session started with `oab codex start` also registers a bridge daemon; routing then auto-redirects its inner client to the bridge. OpenCode sessions auto-create channels with all visible peers on startup.",
    ].join("\n"),
    setup: [
      "# Setup",
      "",
      "Claude Code:",
      "- Run `open-agent-bridge init` once (writes `.mcp.json`), or install the `oab` plugin.",
      "- Start `claude` normally: Claude Code ≥ 2.1.224 gets messages as a new turn through its inbox socket. Older releases: `open-agent-bridge claude --legacy-channels`.",
      "",
      "OpenCode:",
      "- Install the plugin once: `open-agent-bridge opencode install-plugin` (project) or `--global`. It registers the MCP server itself; no `opencode.json` edit.",
      "- Restart OpenCode. On OpenCode 2 the plugin is `<plugins>/open-agent-bridge/{index.ts,tui.ts}`: the server half queues each message in the session you are working in (or in an `open-agent-bridge` session when none is open), and the terminal half opens that session from the home screen or shows a toast when you are in another one.",
      "",
      "",
      "OMP (`omp`):",
      "- Install once: `open-agent-bridge omp install-extension` (`--project` for `.omp/extensions/` plus `.omp/mcp.json`). It copies the extension and writes the MCP server entry, since OMP cannot register an MCP server from an extension.",
      "- Restart `omp`; messages arrive as a new turn, queued behind the running turn when it is busy.",
      "",
      "Codex:",
      "- Run `open-agent-bridge init --client codex` once (registers the MCP server in ~/.codex/config.toml), or install the `oab` plugin.",
      "- Start `codex` normally: codex ≥ 0.162 gets messages as a new turn in the live TUI through its app-server daemon.",
      "- Exact thread binding: `open-agent-bridge codex start --project <path>` owns the native Codex thread and publishes its exact id + WS endpoint; a harness can set `AGENT_BRIDGE_CODEX_THREAD_ID` and `AGENT_BRIDGE_CODEX_WS_URL` per MCP entry.",
      "",
      "Antigravity (`agy`):",
      "- Run `open-agent-bridge antigravity install-plugin` once (agy ≥ 1.3: installs the `oab` plugin — MCP server, SessionStart/Stop hooks, skill), then restart `agy`.",
      "- On the first turn the SessionStart hook asks agy's agent to run `open-agent-bridge antigravity attach` once; only commands agy's agent runs receive the language-server token. After that, messages start a turn in the live conversation (right away when idle, after the running turn otherwise).",
      "- Not attached yet: messages stay pending and the Stop hook delivers them at the end of the next turn.",
    ].join("\n"),
    send: [
      "# Sending messages",
      "",
      "Workflow:",
      "1. Call `list_agents(includeClients=true)`.",
      "2. Pick a peer by `agentId`, project, or client type.",
      "3. Call `message_client_session(clientId | project, message, expectsResponse?)`.",
      "",
      "`expectsResponse` contract:",
      "- Pass `expectsResponse=true` when you need a reply.",
      "- Pass `expectsResponse=false` for FYI/fire-and-forget messages.",
      "- If omitted, the adapter infers the value from the message text. Questions, `ack`, `confirm`, `revisa`, `valida`, blockers, and A/B/C option prompts infer true. FYI/no-response phrasing infers false.",
      "",
      "Examples:",
      "- Needs reply: `message_client_session(project=\"api\", message=\"Revisa este diff y confirma si hay blocker\", expectsResponse=true)`.",
      "- No reply: `message_client_session(project=\"api\", message=\"FYI: build verde, no response needed\", expectsResponse=false)`.",
    ].join("\n"),
    reply: [
      "# Replying to inbound messages",
      "",
      "Workflow:",
      "1. Call `channel_inbox(pendingOnly=true, includeMessages=true)`.",
      "2. Read the target conversation's `replyWith` block.",
      "3. Call `reply(agentId=replyWith.agentId, conversationId=replyWith.conversationId, replyTo=replyWith.replyTo, message=...)`.",
      "",
      "Do not re-derive or substitute `replyWith.agentId`. For Codex peers it may already be routed to the bridge daemon while preserving `originalFromAgentId` for traceability.",
      "",
      "`reply` is only for answering a pending inbound message. Use `message_client_session` to start or continue proactive work.",
    ].join("\n"),
    acks: [
      "# Delivery states",
      "",
      "- `queued`: registry created the message row.",
      "- `delivered_to_bridge`: recipient bridge/adapter received the WS event.",
      "- `displayed_to_client`: message was submitted to the recipient runtime or pushed to the client.",
      "- `answered`: recipient replied to the original message.",
      "- `failed`: permanent delivery failure.",
      "",
      "`delivered_to_bridge` does not mean the peer LLM read the message. Wait for `displayed_to_client` (handed to the live session) or `answered`. A Codex turn that cannot run (unsupported model, quota…) is marked `failed` with the reason.",
    ].join("\n"),
    troubleshooting: [
      "# Troubleshooting",
      "",
      "- No peers in `list_agents`: start registry/clients and pass `includeClients=true`.",
      "- Message to Codex does not appear in the TUI: run `open-agent-bridge doctor` — it needs codex ≥ 0.162 and the MCP server registered with Codex. With two Codex TUIs in the same project, the newest one receives it. Older Codex: `open-agent-bridge codex start`.",
      "- Stuck at `delivered_to_bridge`: the adapter received the message but could not hand it to the session. A busy session receives it when its current turn ends (up to 5 minutes); otherwise check `open-agent-bridge doctor`.",
      "- `channel_inbox(pendingOnly=true)` is empty: message was fire-and-forget, already answered, expired/failed, or not addressed to this session.",
      "- Agent answers when it should not: pass `expectsResponse=false` explicitly and phrase the message as FYI/no-response.",
    ].join("\n"),
  };

  if (topic === "all") {
    return [
      sections.overview,
      sections.setup,
      sections.send,
      sections.reply,
      sections.acks,
      sections.troubleshooting,
    ].join("\n\n---\n\n");
  }
  return sections[topic];
}

function formatAgentsSummary(agents: RegistryEntry[]): string {
  if (agents.length === 0) {
    return "No agents currently connected. Start one with: open-agent-bridge start <project-path>";
  }
  const runnableAgents = agents.filter((a) => a.entryType !== "client" || a.card.skills.length > 0);
  // Exclude internal infrastructure from the visible client list:
  //   - dashboard UI (agentId: client-dashboard-ui)
  //   - the Codex bridge daemon (`app-server-bridge`) — it pairs 1:1 with an
  //     inner client that already represents the same session, and routing to
  //     the bridge is handled automatically by `resolveDeliverableTarget`.
  const clients = agents.filter((a) => {
    if (a.entryType !== "client") return false;
    if (a.card.skills.length !== 0) return false;
    const peerType = getPeerType(a);
    return peerType !== "dashboard-ui" && peerType !== "codex-bridge" && peerType !== "opencode-bridge";
  });

  return [
    `${agents.length} entry(ies) connected via open-agent-bridge:\n`,
    runnableAgents.length > 0 ? "Agents with skills:\n" : "Agents with skills:\n  (none)",
    ...runnableAgents.map((a) => {
      const skills = a.card.skills.map((s) => `    • ${s.id}: ${s.description}`).join("\n");
      return [
        // Use the agentId SUFFIX (unique hash), not the prefix — every client
        // shares `client-{claude,codex,antigravity,dashboard}-...` so slicing from
        // the front would render every row as the same `[client-c]`.
        `Agent: ${a.name}  [${a.agentId.slice(-8)}]`,
        `  Project: ${a.projectPath}`,
        `  Type:    ${a.projectType}${a.entryType === "client" ? " (client — no skills)" : ""}`,
        `  Status:  ${a.healthy ? "healthy" : "unhealthy"}`,
        `  Skills:\n${skills}`,
      ].join("\n");
    }),
    "",
    clients.length > 0 ? "Client sessions via channels:\n" : "Client sessions via channels:\n  (none)",
    ...clients.map((a) => [
      // See note above on `slice(-8)` — using the unique suffix lets the user
      // tell two same-project peers (e.g. `[Claude Code]` and `[Codex inner]`)
      // apart at a glance instead of both rendering as `[client-c]`.
      `[${getPeerTypeLabel(a)}]  ${a.name}  [${a.agentId.slice(-8)}]`,
      `  agentId: ${a.agentId}`,
      `  Project: ${a.projectPath}`,
      `  Client:  ${a.clientInfo?.clientName ?? "unknown"} ${a.clientInfo?.clientVersion ?? ""}`.trimEnd(),
      `  Status:  ${a.healthy ? "healthy" : "unhealthy"}`,
      a.session?.id
        ? `  Session: ${a.session.client}:${a.session.id}${a.session.name ? `  (${a.session.name})` : ""}`
        : "  Session: (unbound — not addressable; finish the client's launch path)",
      "  Use:     message_client_session(clientId | sessionId) — exact; no directory routing",
    ].join("\n")),
  ].join("\n");
}

export class McpAgentBridge {
  private server: McpServer;
  /** Tool groups already registered on this server instance. */
  private readonly registeredToolGroups = new Set<string>();
  private closed = false;
  private httpListener: HttpServer | null = null;
  private ppidWatchdogTimer: NodeJS.Timeout | null = null;
  private readonly signalHandlers: Array<{ signal: NodeJS.Signals; handler: () => void }> = [];
  private stdioPipeClosed: (() => void) | null = null;
  private stdioTransport: StdioServerTransport | null = null;
  private registry: RegistryClient;
  private channelTransport: ChannelTransport;
  private channelRuntime: ChannelClientRuntime;
  private conversationService: ConversationService;
  private readonly profileResolver = new DefaultClientProfileResolver();
  private clientProfile: ClientBehaviorProfile;
  private options: Required<McpAdapterOptions>;
  private clientAgentId: string | null = null;
  private clientActivating = false;
  /** True once the first registration succeeded. Distinguishes the pre-init
   *  buffer from a later unbind (which must deregister, not buffer). */
  private clientActivated = false;
  private sessionWatchTimer: NodeJS.Timeout | null = null;
  /** Exact native identity for Claude/Codex/OMP. Null means unbound: the
   *  session is registered but NOT addressable (fail closed). */
  private nativeSession: SessionBinding | null = null;
  private sessionSourcePath: string | null = null;
  private sessionRebindInFlight = false;
  /** Ids this adapter used before a rebind. A message addressed to one of them
   *  is rejected explicitly instead of being retargeted to the new session. */
  private retiredAgentIds = new Set<string>();
  /** Registration fields captured at initialize, reused when a session rebinds. */
  private detectedClientName = "";
  private detectedClientVersion = "";
  private detectedProjectName = "";
  private detectedProjectType = "unknown";
  private embeddedRegistry: RegistryServer | null = null;
  private surfacedInboxMessageIds = new BoundedIdSet(5_000);
  /** Terminal ACKs whose fast retry budget expired; coalesced by semantic
   *  identity and replayed after the next WS identify. Process-local only. */
  private readonly pendingTerminalAcks = new Map<string, PendingTerminalAck>();
  private readonly ackRetryWaiters = new Set<() => void>();
  /** Tail of the Codex daemon deliveries, which run one at a time (never rejects). */
  private codexDeliveries: Promise<boolean> = Promise.resolve(true);
  private pendingPreInitMessages: ChannelMessage[] = [];
  private syncInFlight = false;
  /** AgentIds of bridge daemons (`client-codex-bridge-*`) that share
   *  this MCP client's project path. A Codex session registers two entries
   *  — the bridge and the inner MCP client — and the auto-redirect rewrites
   *  outbound `toAgentId` to the bridge. The inner client must still recognize
   *  those rewritten messages as locally addressable so they surface in
   *  `channel_inbox(pendingOnly=true)`. Refreshed on every registry sync. */
  private siblingBridgeAgentIds: Set<string> = new Set();
  /** The project path actually registered with the registry. Initialized to
   *  the constructor default (cwd) and replaced in `setupClientDetection` once
   *  the MCP roots protocol resolves the real path. Used to look up sibling
   *  bridges without mutating `this.options.projectPath`. */
  private resolvedProjectPath: string = process.cwd();
  /** Periodic sync as defense-in-depth: every 5 min the adapter pulls the
   *  registry's snapshot to recover any messages that slipped through the live
   *  WS path (e.g. half-open socket the runtime hasn't yet detected). */
  private periodicSyncTimer: NodeJS.Timeout | null = null;
  /** One-shot delayed sync triggered after a permanent push failure. Bounds the
   *  worst-case "lost message" window to ~15 s instead of waiting for the next
   *  ws.open or scheduled sync. */
  private delayedSyncTimer: NodeJS.Timeout | null = null;

  constructor(options: McpAdapterOptions = {}) {
    this.options = {
      registryUrl: "http://localhost:4999",
      auto: true,
      projectPath: process.cwd(),
      identity: "global",
      ...options,
    };
    // Normalize: an explicit `identity: undefined` in options must not defeat the default.
    if (!this.options.identity) this.options.identity = "global";
    this.registry = new RegistryClient(this.options.registryUrl);
    this.channelTransport = new ChannelTransport({ registryUrl: this.options.registryUrl });
    this.channelRuntime = new ChannelClientRuntime({
      transport: this.channelTransport,
      reconnectDelayMs: 5_000,
      maxReconnectAttempts: 5,
    });
    this.conversationService = new ConversationService(this.channelRuntime);
    // Default to Claude profile until the real client identifies itself
    this.clientProfile = this.profileResolver.resolve({ clientName: "claude-code" });
    this.server = new McpServer(
      { name: "open-agent-bridge", version: "0.1.0" },
      {
        capabilities: { experimental: { "claude/channel": {} } },
        instructions:
          "open-agent-bridge — multi-agent communication hub.\n\n" +
          "Tools:\n" +
          "  • agent_bridge_guide(topic='all') — usage guide for setup, sending, replies, ACK states, and troubleshooting.\n" +
          "  • list_agents(includeClients=true) — discover peers; client-session rows include a peer-type label " +
          "such as `[Claude Code]`, `[Codex inner]`, `[OpenCode]`, `[OMP]`, or `[Antigravity inner]`.\n" +
          "  • message_client_session(clientId | project, message) — message a peer (one thread per pair of agents). " +
          "Routing is automatic; for a Codex session pass any agentId from its pair (it registers two — both work).\n" +
          "  • channel_inbox(pendingOnly=true) — list pending conversations; each entry has a `replyWith` block.\n" +
          "  • reply(agentId, conversationId, replyTo, message) — respond to a pending message; " +
          "copy `replyWith` fields verbatim.\n\n" +
          "Incoming messages arrive as a new turn in your live session; answer them with `reply`. " +
          "OpenCode sessions auto-create channels with all visible peers on startup. " +
          "For workflow patterns, peer-type semantics, and troubleshooting, load the `agent-bridge` skill.",
      },
    );
    this.setupChannelRuntime();
  }

  /** Connect this MCP server to a transport. The tool surface is registered
   *  once, so every production path (stdio, SSE) and an embedded test client
   *  reach the same tools without accessing the private server. */
  async connect(transport: Transport): Promise<void> {
    this.registerMetaTools();
    await this.server.connect(transport);
  }

  /** Close the MCP server and its transport. Idempotent. */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.clearSyncTimers();
    this.clearPendingAcks();
    if (this.ppidWatchdogTimer) {
      clearInterval(this.ppidWatchdogTimer);
      this.ppidWatchdogTimer = null;
    }
    for (const { signal, handler } of this.signalHandlers.splice(0)) {
      process.removeListener(signal, handler);
    }
    if (this.stdioPipeClosed) {
      process.stdin.removeListener("end", this.stdioPipeClosed);
      process.stdin.removeListener("close", this.stdioPipeClosed);
      this.stdioPipeClosed = null;
    }
    if (this.stdioTransport) {
      this.stdioTransport.onclose = undefined;
      this.stdioTransport = null;
    }
    if (this.httpListener) {
      const listener = this.httpListener;
      this.httpListener = null;
      await new Promise<void>((resolve) => listener.close(() => resolve()));
    }
    try {
      // Stops heartbeat, reconnect and activation timers, closes the WS, and
      // clears queued work; a closed bridge must never come back to life.
      await this.channelRuntime.destroyRuntime();
    } catch {
      // Best effort: the runtime may already be destroyed.
    }
    try {
      await this.server.close();
    } catch {
      // The transport may already be gone (stdio EOF / host shutdown).
    }
  }

  async start(transport: "stdio" | "http" = "stdio", httpPort = 6000): Promise<void> {
    // ── 1. Ensure registry is running ─────────────────────────────────────
    await this.ensureInfrastructure();

    // ── 1b. Register shutdown cleanup ─────────────────────────────────────
    // Deregister this client from the registry so its row disappears
    // immediately (instead of lingering until the heartbeat times out), then
    // stop any embedded registry. Guarded so it runs at most once.
    let shuttingDown = false;
    const shutdown = async () => {
      if (shuttingDown) return;
      shuttingDown = true;
      if (this.ppidWatchdogTimer) {
        clearInterval(this.ppidWatchdogTimer);
        this.ppidWatchdogTimer = null;
      }
      this.clearSyncTimers();
      // deactivateClient stops the heartbeat AND deregisters from the registry,
      // so the client's row disappears at once instead of lingering until the
      // heartbeat times out.
      try { await this.channelRuntime.deactivateClient?.(); } catch { /* ignore */ }
      if (this.embeddedRegistry) {
        try { await this.embeddedRegistry.stop(); } catch { /* ignore */ }
        this.embeddedRegistry = null;
      }
      await this.close();
    };
    for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"] as const) {
      const handler = () => void shutdown().then(() => process.exit(0));
      process.once(signal, handler);
      this.signalHandlers.push({ signal, handler });
    }

    // ── 1b-ii. Parent-death watchdog ──────────────────────────────────────
    // When the spawning host (claude / agy / an IDE ACP runtime) dies, the OS
    // reparents us — typically to init (ppid 1) or a subreaper, never back to
    // the original parent. Without this we would keep heartbeating forever and
    // linger as a zombie row in the registry (the stdin/SIGHUP handlers above
    // only fire when the host closes the pipe cleanly, which a crashed or
    // detached host does not). Poll ppid and self-deregister on reparent.
    const initialPpid = process.ppid;
    this.ppidWatchdogTimer = setInterval(() => {
      const ppid = process.ppid;
      if (ppid !== initialPpid || ppid === 1) {
        console.error(`[MCP] Parent process gone (ppid ${initialPpid} → ${ppid}); deregistering and exiting.`);
        void shutdown().then(() => process.exit(0));
      }
    }, 10_000);
    this.ppidWatchdogTimer.unref?.();

    // ── 1c. Connect WS to registry for channel events ─────────────────────
    this.channelRuntime.connect();

    // ── 1d. Periodic re-sync (defense-in-depth) ───────────────────────────
    this.startPeriodicSync();

    // ── 2. Register tools ─────────────────────────────────────────────────
    this.registerMetaTools();

    // ── 3. Setup client detection (must be before connect) ─────────────────
    this.setupClientDetection();

    // ── 4. Connect transport ───────────────────────────────────────────────
    if (transport === "stdio") {
      const stdioTransport = new StdioServerTransport();
      // When the parent client (Claude / agy / Codex …) closes the stdio pipe,
      // exit instead of lingering as an orphan that keeps heartbeating and
      // pollutes the registry. Cover both the transport's own close event and
      // a raw stdin EOF as a belt-and-suspenders signal.
      const onPipeClosed = () => void shutdown().then(() => process.exit(0));
      stdioTransport.onclose = onPipeClosed;
      this.stdioTransport = stdioTransport;
      this.stdioPipeClosed = onPipeClosed;
      process.stdin.once("end", onPipeClosed);
      process.stdin.once("close", onPipeClosed);
      await this.connect(stdioTransport);
      console.error("[MCP] open-agent-bridge ready.");
    } else {
      await this.startHttpTransport(httpPort);
    }
  }

  // ── Channel runtime event wiring ──────────────────────────────────────────

  private setupChannelRuntime(): void {
    this.channelRuntime.on("ws.open", () => {
      console.error("[MCP] WebSocket connected to registry");
      // A restarted registry has neither our row nor our WS mapping. Re-announce
      // immediately instead of waiting for the next 30s heartbeat.
      void this.channelRuntime
        .refreshRegistration()
        .finally(() => this.syncRegistryToLocalStore());
    });

    this.channelRuntime.on("ws.close", () => {
      // nothing to clear — runtime manages its own WS state
    });

    // A slow activation probe heals a client whose fast registration budget
    // expired; finish the same post-registration work the initial path does.
    this.channelRuntime.on("activation.recovered", () => {
      this.clientActivating = false;
      this.clientActivated = true;
      console.error("[MCP] Client activation recovered; syncing and draining buffered messages.");
      void this.syncRegistryToLocalStore().finally(() => this.drainPendingPreInitMessages());
    });

    // A confirmed identify means the registry can accept acks again; replay
    // terminal acks that exhausted their fast retry budget.
    this.channelRuntime.on("ws.identified", () => {
      this.replayPendingTerminalAcks();
    });

    this.channelRuntime.on("channel.message", (channelMessage) => {
      if (!this.clientActivated && this.clientAgentId === null && channelMessage.toAgentId) {
        if (this.pendingPreInitMessages.length >= 100) {
          const dropped = this.pendingPreInitMessages.shift();
          console.error(`[MCP] Pre-init buffer full, dropping oldest message: ${dropped?.messageId}`);
        }
        this.pendingPreInitMessages.push(channelMessage);
        return;
      }
      if (EXACT_SESSION_CLIENTS.has(this.clientProfile.id)) {
        // Global broadcasts include other sessions and the sibling Codex
        // bridge. Only an address owned here may refresh or fail delivery.
        if (
          channelMessage.toAgentId &&
          channelMessage.toAgentId !== this.clientAgentId &&
          !this.retiredAgentIds.has(channelMessage.toAgentId)
        ) return;
        // A message addressed to the id this adapter used before a /new,
        // /clear or resume is rejected at the delivery boundary — never
        // silently retargeted to whatever session now occupies the directory.
        if (channelMessage.toAgentId && this.retiredAgentIds.has(channelMessage.toAgentId)) {
          this.failExactDelivery(
            channelMessage,
            `target session ${channelMessage.toAgentId} is offline (native session changed); retarget the live session`,
          );
          return;
        }
        const changed = this.refreshNativeSession();
        if (changed) {
          if (!channelMessage.toAgentId || channelMessage.toAgentId !== this.clientAgentId) {
            if (channelMessage.toAgentId) {
              this.failExactDelivery(
                channelMessage,
                `native session changed from ${this.clientAgentId}; this message was addressed to the previous session`,
              );
            }
            return;
          }
        }
      }
      // Broadcast messages (no toAgentId) are accepted by all profiles even with null selfAgentId
      if (
        !this.clientProfile.acceptsChannelMessage(channelMessage, this.clientAgentId, {
          siblingBridgeAgentIds: this.siblingBridgeAgentIds,
          selfIdentity: this.options.identity,
        })
      )
        return;
      this.deliverChannelMessage(channelMessage);
    });

    this.channelRuntime.on("legacy.notify", (notify) => {
      const notification = this.clientProfile.mapLegacyNotify(notify);
      if (!notification) return;
      void this.server.server.notification(notification);
    });

    this.channelRuntime.on("agent.message", (agentMsg) => {
      if (agentMsg.type === "task.request") {
        if (!this.clientAgentId || agentMsg.toAgentId !== this.clientAgentId) return;
        const notification = this.clientProfile.mapTaskRequestMessage(agentMsg as AgentMessage);
        if (!notification) return;
        void this.server.server.notification(notification);
      }
    });
  }

  private deliverChannelMessage(channelMessage: ChannelMessage): void {
    // The live WS handler and the registry sync both land here; without this a
    // reconnect replay during an in-flight delivery surfaces the message twice.
    const deliveryKey = this.inboxMessageKey(channelMessage);
    if (this.surfacedInboxMessageIds.has(deliveryKey)) return;

    // Claude Code / Codex / OMP are addressed by exact native session. Their
    // delivery path is deliberately separate: no notification fallback, no
    // pending/replay, and a failure is reported as `failed`.
    if (this.isExactSessionClient()) {
      this.deliverExactChannelMessage(channelMessage);
      return;
    }

    const isPassiveInnerClientMirror =
      (this.clientProfile.id === "codex" || this.clientProfile.id === "antigravity") &&
      typeof channelMessage.toAgentId === "string" &&
      this.siblingBridgeAgentIds.has(channelMessage.toAgentId);

    if (!isPassiveInnerClientMirror) {
      void this.postChannelAck({
        conversationId: channelMessage.conversationId,
        messageId: channelMessage.messageId,
        attemptCount: channelMessage.attemptCount,
        state: "delivered_to_bridge",
        actorId: this.clientAgentId ?? "mcp-adapter",
        actorType: "bridge",
        detail: "Message received by MCP bridge",
      });
    }

    const notification = this.clientProfile.mapChannelMessage(channelMessage);
    if (!notification) return;

    // Claude Code native push: sessions with cross-session messaging (CC ≥
    // 2.1.224) export their inbox socket to child processes, and the adapter
    // is one. Injecting the message as a `user` frame starts a real turn even
    // when the session is idle — strictly more reliable than the
    // notifications/claude/channel path, which Claude only reads when it
    // happens to look. Falls back to the notification path on any failure.
    // Both async branches claim the id up front (released on failure): each
    // duplicate here is a whole extra turn, not just a repeated notification.
    // Not `mcp__open-agent-bridge__reply`: a plugin install prefixes it as `mcp__plugin_…`.
    const injectTurn = (
      deliver: (prompt: string) => Promise<boolean>,
      detail: string,
      { notifyOnFailure = true }: { notifyOnFailure?: boolean } = {},
    ) => {
      this.surfacedInboxMessageIds.add(deliveryKey);
      const prompt = buildInjectionPrompt(channelMessage, {
        replyTool: "reply (open-agent-bridge MCP tool)",
        template: loadPromptTemplate(),
      });
      void deliver(prompt).then((delivered) => {
        if (!delivered) {
          this.surfacedInboxMessageIds.delete(channelMessage.messageId);
          if (notifyOnFailure) this.pushNotificationAndAck(notification, channelMessage, isPassiveInnerClientMirror);
        } else if (!isPassiveInnerClientMirror) {
          void this.postChannelAck({
            conversationId: channelMessage.conversationId,
            messageId: channelMessage.messageId,
            attemptCount: channelMessage.attemptCount,
            state: "displayed_to_client",
            actorId: this.clientAgentId ?? "mcp-adapter",
            actorType: "bridge",
            detail,
          });
        }
      });
    };

    // Claude and Codex are handled by deliverExactChannelMessage above; nothing
    // here may fall back to a directory/creation-time target.
    const ownedBySiblingBridge =
      isPassiveInnerClientMirror || (!channelMessage.toAgentId && this.siblingBridgeAgentIds.size > 0);

    // OpenCode and OMP can only start a turn from inside their own process
    // (plugin / extension). That component listens on an inbox socket named
    // after the agent's pid, and this adapter is the agent's child. Same frames
    // as Claude Code; these agents ignore MCP notifications, so a miss stays
    // pending for the next registry sync.
    const hostInbox =
      HOST_INBOX_CLIENTS.has(this.clientProfile.id) && !ownedBySiblingBridge ? parentHostInboxSocket(process.env, this.resolvedProjectPath) : null;
    if (hostInbox) {
      this.surfacedInboxMessageIds.add(deliveryKey);
      const prompt = buildInjectionPrompt(channelMessage, {
        replyTool: "reply (open-agent-bridge MCP tool)",
        template: loadPromptTemplate(),
      });
      // Wait for the in-host component to accept the turn. A write alone proves
      // nothing: the reviewed sessions answered "displayed" while the prompt
      // call had failed. A rejected or unconfirmed frame stays pending.
      void deliverViaHostInbox(prompt, {
        socketPath: hostInbox,
        id: channelMessage.messageId,
        timeoutMs: 5_000,
      }).then((result) => {
        if (!result.ok) {
          this.surfacedInboxMessageIds.delete(deliveryKey);
          console.error(
            `[MCP] ${this.clientProfile.id} host session did not accept message ${channelMessage.messageId}: ${result.detail}`,
          );
          return;
        }
        if (!isPassiveInnerClientMirror) {
          void this.postChannelAck({
            conversationId: channelMessage.conversationId,
            messageId: channelMessage.messageId,
            attemptCount: channelMessage.attemptCount,
            state: "displayed_to_client",
            actorId: this.clientAgentId ?? "mcp-adapter",
            actorType: "bridge",
            detail: `Message accepted by the ${this.clientProfile.id} session inbox socket`,
          });
        }
      });
      return;
    }

    // agy before its agent ran `attach`: agy ignores MCP notifications, and an
    // ack here would hide the message from the Stop hook. Leave it pending.
    if (this.clientProfile.id === "antigravity" && !ownedBySiblingBridge) return;

    // OpenCode and OMP read no MCP notifications: without a host socket there is
    // no way to start a turn, so an ack here would claim a delivery that never
    // happened. Leave it pending for the registry sync.
    if (HOST_INBOX_CLIENTS.has(this.clientProfile.id)) return;

    this.pushNotificationAndAck(notification, channelMessage, isPassiveInnerClientMirror);
  }

  private isExactSessionClient(): boolean {
    return EXACT_SESSION_CLIENTS.has(this.clientProfile.id);
  }

  private currentHostSessionBinding(): ResolvedSessionBinding | null {
    return resolveHostSessionBinding(this.clientProfile.id, {
      env: process.env,
      hostPid: process.ppid,
    });
  }

  /** Resolve the host sidecar on demand and await any rebind. Used by the
   *  discovery/send surfaces so a /new is visible without an inbound delivery. */
  private async refreshHostBindingOnDemand(): Promise<void> {
    if (!this.isExactSessionClient()) return;
    const next = this.currentHostSessionBinding();
    const changed = next
      ? !this.nativeSession || !sameNativeSession(this.nativeSession, next.binding)
      : Boolean(this.nativeSession);
    if (changed) await this.rebindNativeSession(next);
  }

  /**
   * Compare the host's live session id with the bound one. Returns true when
   * they differ; the registry rebind is scheduled and the caller MUST NOT
   * deliver the current message to the old address. This is the delivery-
   * boundary check that catches /clear, /resume, /new, branch and switch.
   */
  private refreshNativeSession(): boolean {
    if (!this.isExactSessionClient()) return false;
    if (this.sessionRebindInFlight) return true;
    const next = this.currentHostSessionBinding();
    if (!next) {
      // The host stopped publishing an id: remove the row instead of leaving a
      // session advertised as online that cannot receive anything.
      if (this.nativeSession || this.clientAgentId) {
        void this.rebindNativeSession(null);
        return true;
      }
      return false;
    }
    if (!this.nativeSession || !sameNativeSession(this.nativeSession, next.binding)) {
      void this.rebindNativeSession(next);
      return true;
    }
    // Same session: update human metadata and the advertised socket from the
    // record without re-registering.
    this.nativeSession = {
      ...this.nativeSession,
      ...(next.binding.name ? { name: next.binding.name } : {}),
      ...(next.binding.remarks ? { remarks: next.binding.remarks } : {}),
      ...(next.binding.transport?.endpoint ? { transport: next.binding.transport } : {}),
    };
    return false;
  }

  /** Switch the registration to a new native session id. The old agentId is
   *  retired (and rejected explicitly) rather than silently redirected. */
  private async rebindNativeSession(next: ResolvedSessionBinding | null): Promise<void> {
    if (this.sessionRebindInFlight) return;
    this.sessionRebindInFlight = true;
    const previousId = this.clientAgentId;
    try {
      this.nativeSession = next?.binding ?? null;
      this.sessionSourcePath = next?.sourcePath ?? null;
      if (next?.projectPath) {
        this.resolvedProjectPath = next.projectPath;
        this.detectedProjectName = basename(next.projectPath);
      }
      if (previousId) {
        this.retiredAgentIds.add(previousId);
        if (this.retiredAgentIds.size > 100) {
          this.retiredAgentIds.delete(this.retiredAgentIds.values().next().value as string);
        }
      }
      if (!this.nativeSession) {
        // No host id at all: remove the row instead of advertising an
        // unaddressable session. A later sidecar reappears through the watcher.
        this.clientAgentId = null;
        console.error(`[MCP] Native session ${previousId ?? "(none)"} unbound — deregistering the client`);
        this.clearPendingAcks();
        await this.channelRuntime.deactivateClient();
        return;
      }
      this.clientAgentId = buildStableClientAgentId(
        this.detectedClientName,
        this.resolvedProjectPath,
        this.options.identity,
        this.nativeSession.id,
      );
      // Resuming a previously retired session makes its address live again.
      this.retiredAgentIds.delete(this.clientAgentId);
      console.error(
        `[MCP] Native session rebind: ${previousId} → ${this.clientAgentId} ` +
          `(${this.clientProfile.id}:${this.nativeSession.id})`,
      );
      this.clearPendingAcks();
      await this.channelRuntime.deactivateClient();
      await this.channelRuntime.activateClient(this.buildClientRegistration());
      await this.syncRegistryToLocalStore();
    } catch (err) {
      console.error("[MCP] Native session rebind failed:", err instanceof Error ? err.message : err);
    } finally {
      this.sessionRebindInFlight = false;
    }
  }

  /** Dedup key: a manual resend (attemptCount > 1) is a new attempt. */
  private inboxMessageKey(channelMessage: ChannelMessage): string {
    return this.isExactSessionClient()
      ? `${channelMessage.messageId}:${channelMessage.attemptCount ?? 1}`
      : channelMessage.messageId;
  }

  /** Report an exact-session delivery failure. The message is never stored for
   *  replay: the sender sees `failed` and must retarget the live session. */
  private failExactDelivery(channelMessage: ChannelMessage, reason: string): void {
    const key = this.inboxMessageKey(channelMessage);
    if (this.surfacedInboxMessageIds.has(key)) return;
    this.surfacedInboxMessageIds.add(key);
    void this.postChannelAck({
      conversationId: channelMessage.conversationId,
      messageId: channelMessage.messageId,
      attemptCount: channelMessage.attemptCount,
      state: "failed",
      actorId: this.clientAgentId ?? "mcp-adapter",
      actorType: "bridge",
      detail: `${PRE_NATIVE_FAILURE} ${reason}`,
    });
  }

  private deliverExactChannelMessage(channelMessage: ChannelMessage): void {
    // The sibling bridge owns injection and acknowledgements. This inner MCP
    // adapter only observes its messages, including during pre-init drain.
    if (
      this.clientProfile.id === "codex" &&
      channelMessage.toAgentId &&
      this.siblingBridgeAgentIds.has(channelMessage.toAgentId)
    ) return;
    if (this.refreshNativeSession()) {
      // An in-flight rebind already published the current id; a message
      // addressed to it is deliverable. Only retired/not-current ids fail.
      if (!channelMessage.toAgentId || channelMessage.toAgentId !== this.clientAgentId) {
        this.failExactDelivery(
          channelMessage,
          `native session changed; this message was addressed to ${channelMessage.toAgentId ?? "the previous session"}`,
        );
        return;
      }
    }
    // Direct guard for callers that bypass the live-event handler (pre-init
    // drain, any future replay): only the CURRENT exact address is deliverable.
    if (channelMessage.toAgentId && this.retiredAgentIds.has(channelMessage.toAgentId)) {
      this.failExactDelivery(
        channelMessage,
        `target session ${channelMessage.toAgentId} is offline (native session changed)`,
      );
      return;
    }
    if (channelMessage.toAgentId && channelMessage.toAgentId !== this.clientAgentId) {
      this.failExactDelivery(
        channelMessage,
        `target session ${channelMessage.toAgentId} is not this live session (${this.clientAgentId})`,
      );
      return;
    }
    const binding = this.nativeSession;
    if (!binding) {
      this.failExactDelivery(
        channelMessage,
        `${this.clientProfile.id} has no bound native session id; delivery was not attempted and the message was not queued`,
      );
      return;
    }
    const notification = this.clientProfile.mapChannelMessage(channelMessage);
    if (!notification) return;

    void this.postChannelAck({
      conversationId: channelMessage.conversationId,
      messageId: channelMessage.messageId,
      attemptCount: channelMessage.attemptCount,
      state: "delivered_to_bridge",
      actorId: this.clientAgentId ?? "mcp-adapter",
      actorType: "bridge",
      detail: "Message received by MCP bridge",
    });

    const prompt = buildInjectionPrompt(channelMessage, {
      replyTool: "reply (open-agent-bridge MCP tool)",
      template: loadPromptTemplate(),
    });
    const exactKey = this.inboxMessageKey(channelMessage);
    this.surfacedInboxMessageIds.add(exactKey);

    type DeliverKind = "accepted" | "pre_native" | "unknown";
    const deliver = async (): Promise<{ ok: boolean; detail: string; kind: DeliverKind }> => {
      if (binding.client === "claude") {
        if (!claudeInboxSocketAvailable()) {
          return {
            ok: false,
            kind: "pre_native",
            detail: "Claude Code inbox socket is not available for this process (CC < 2.1.224 or cross-session messaging off)",
          };
        }
        // The native record names this session's own inbox socket. When both
        // sides advertise one, a mismatch means the inherited socket belongs to
        // a different session (stale env after a restart); writing there would
        // inject the turn into the wrong conversation.
        const advertised = binding.transport?.kind === "socket" ? binding.transport.endpoint : undefined;
        const inherited = process.env.CLAUDE_CODE_MESSAGING_SOCKET;
        if (advertised && inherited && !sameClaudeInboxSocket(advertised, inherited)) {
          return {
            ok: false,
            kind: "pre_native",
            detail: `Claude inbox socket ${inherited} does not belong to native session ${binding.id} (record advertises ${advertised})`,
          };
        }
        const ok = await deliverViaClaudeInboxSocket(prompt);
        return {
          ok,
          kind: ok ? "accepted" : "pre_native",
          detail: ok ? "written to the live Claude Code session" : "Claude Code refused or closed its inbox socket",
        };
      }
      if (binding.client === "antigravity") {
        // The record attach wrote names the language server and conversation.
        // SendUserCascadeMessage with WHEN_IDLE starts a turn there — at once
        // when idle, after the running turn otherwise.
        const conversation = readAgyConversation(process.ppid);
        if (!conversation || conversation.cascadeId !== binding.id) {
          return { ok: false, kind: "pre_native", detail: `Antigravity conversation ${binding.id} is no longer attached to this process` };
        }
        return sendUserCascadeMessage(conversation, conversation.cascadeId, prompt).then(
          () => ({ ok: true, kind: "accepted" as const, detail: "started a turn in the live Antigravity conversation" }),
          (err: Error) => ({ ok: false, kind: "unknown" as const, detail: `Antigravity language server: ${err.message}` }),
        );
      }
      if (binding.client === "omp") {
        const socketPath = parentHostInboxSocket(process.env, this.resolvedProjectPath);
        if (!socketPath)
          return { ok: false, kind: "pre_native", detail: "no live OMP host inbox socket for this process" };
        return deliverViaHostInbox(prompt, {
          socketPath,
          id: channelMessage.messageId,
          sessionId: binding.id,
          timeoutMs: 5_000,
        });
      }
      if (binding.client === "grok") {
        // Only a leader-hosted session takes prompts from a second client; the
        // leader is the parent of this MCP server.
        if (!isGrokLeader(process.ppid)) {
          return {
            ok: false,
            kind: "pre_native",
            detail: `Grok session ${binding.id} is not hosted by a Grok leader; set [cli] use_leader = true in ~/.grok/config.toml and restart grok`,
          };
        }
        return deliverViaGrokLeader(prompt, { sessionId: binding.id });
      }
      // Codex: exact thread id over the explicit app-server WS endpoint.
      if (binding.transport?.kind !== "ws" || !binding.transport.endpoint) {
        return {
          ok: false,
          kind: "pre_native",
          detail:
            `Codex thread ${binding.id} has no usable WS transport bound; ` +
            "launch with `oab codex start` or attach an explicit endpoint",
        };
      }
      return deliverViaCodexThread(prompt, {
        wsUrl: binding.transport.endpoint,
        threadId: binding.id,
      });
    };

    const run = async () => {
      let result: { ok: boolean; detail: string; kind: DeliverKind };
      if (binding.client === "codex") {
        const chained = this.codexDeliveries.then(deliver, deliver);
        this.codexDeliveries = chained.then((r) => r.ok, () => false);
        result = await chained;
      } else {
        result = await deliver();
      }
      if (result.ok) {
        void this.postChannelAck({
          conversationId: channelMessage.conversationId,
          messageId: channelMessage.messageId,
          attemptCount: channelMessage.attemptCount,
          state: "displayed_to_client",
          actorId: this.clientAgentId ?? "mcp-adapter",
          actorType: "bridge",
          detail: result.detail,
        });
        return;
      }
      this.surfacedInboxMessageIds.delete(exactKey);
      void this.postChannelAck({
        conversationId: channelMessage.conversationId,
        messageId: channelMessage.messageId,
        attemptCount: channelMessage.attemptCount,
        state: "failed",
        actorId: this.clientAgentId ?? "mcp-adapter",
        actorType: "bridge",
        detail:
          (result.kind === "pre_native"
            ? PRE_NATIVE_FAILURE
            : result.kind === "unknown"
              ? DELIVERY_UNKNOWN
              : POST_ACCEPT_FAILURE) +
          ` ${result.detail}. Message NOT queued for replay; retarget the live session.`,
      });
    };
    void run();
  }

  /** Push a channel message as a log-style MCP notification and, on success,
   *  mark it surfaced + ack `displayed_to_client`. The default delivery path for
   *  clients without a real-time push capability. */
  private pushNotificationAndAck(
    notification: { method: string; params: Record<string, unknown> },
    channelMessage: ChannelMessage,
    isPassiveInnerClientMirror: boolean,
  ): void {
    void this.tryPushNotification(notification, channelMessage).then((success) => {
      if (success) {
        // Mark surfaced ONLY after the push succeeded — otherwise a permanent push
        // failure would silently swallow the message (sync would skip it as "surfaced"
        // and the client would never see it).
        this.surfacedInboxMessageIds.add(this.inboxMessageKey(channelMessage));
        if (!isPassiveInnerClientMirror) {
          void this.postChannelAck({
            conversationId: channelMessage.conversationId,
            messageId: channelMessage.messageId,
            attemptCount: channelMessage.attemptCount,
            state: "displayed_to_client",
            actorId: this.clientAgentId ?? "mcp-adapter",
            actorType: "bridge",
            detail:
              this.clientProfile.id === "claude"
                ? "Pushed via notifications/claude/channel (shown only with the legacy channels flag)"
                : "Message forwarded to client channel",
          });
        }
      }
    });
  }

  private async tryPushNotification(
    notification: { method: string; params: Record<string, unknown> },
    channelMessage: ChannelMessage,
    maxRetries = 5,
  ): Promise<boolean> {
    // Capped exponential backoff: 250, 500, 1000, 2000, 4000 ms (capped at 5s).
    // Five attempts buys ~7.5s of resilience against transient stdio backpressure
    // without blocking the event loop for too long.
    for (let attempt = 1; attempt <= maxRetries; attempt++) {
      try {
        await this.server.server.notification(notification);
        return true;
      } catch (err) {
        console.error(
          `[MCP] Notification push failed (attempt ${attempt}/${maxRetries}) for message ${channelMessage.messageId}: ${String(err)}`,
        );
        if (attempt < maxRetries) {
          const delay = Math.min(250 * Math.pow(2, attempt - 1), 5_000);
          await new Promise((resolve) => setTimeout(resolve, delay));
        }
      }
    }
    console.error(
      `[MCP] Notification push permanently failed for message ${channelMessage.messageId}. ` +
        `Will retry via delayed sync; message stays in inbox: ${channelMessage.conversationId}`,
    );
    // Bound the worst-case "lost message" window: schedule a one-shot sync that
    // will pick this message up again because we never marked it surfaced.
    this.scheduleDelayedSync(15_000);
    return false;
  }

  // ── Sync timers ────────────────────────────────────────────────────────────

  private startPeriodicSync(periodMs = 5 * 60_000): void {
    if (this.periodicSyncTimer) return;
    this.periodicSyncTimer = setInterval(() => {
      if (!this.clientAgentId) return; // pre-init: nothing to sync against
      void this.syncRegistryToLocalStore();
    }, periodMs);
  }

  private scheduleDelayedSync(delayMs: number): void {
    if (this.delayedSyncTimer) return; // already scheduled — coalesce bursts
    this.delayedSyncTimer = setTimeout(() => {
      this.delayedSyncTimer = null;
      void this.syncRegistryToLocalStore();
    }, delayMs);
  }

  private clearSyncTimers(): void {
    if (this.sessionWatchTimer) {
      clearInterval(this.sessionWatchTimer);
      this.sessionWatchTimer = null;
    }
    if (this.periodicSyncTimer) {
      clearInterval(this.periodicSyncTimer);
      this.periodicSyncTimer = null;
    }
    if (this.delayedSyncTimer) {
      clearTimeout(this.delayedSyncTimer);
      this.delayedSyncTimer = null;
    }
  }

  private drainPendingPreInitMessages(): void {
    const pending = this.pendingPreInitMessages;
    this.pendingPreInitMessages = [];
    for (const msg of pending) {
      if (
        !this.clientProfile.acceptsChannelMessage(msg, this.clientAgentId, {
          siblingBridgeAgentIds: this.siblingBridgeAgentIds,
          selfIdentity: this.options.identity,
        })
      )
        continue;
      if (this.surfacedInboxMessageIds.has(msg.messageId)) continue;
      this.deliverChannelMessage(msg);
    }
  }

  /** Repopulate `siblingBridgeAgentIds` with the bridge daemon entries that
   *  share the given project path. Idempotent and best-effort: failure to reach
   *  the registry leaves the previous snapshot in place.
   *
   *  Caller passes `projectPath` explicitly so this method does not depend on
   *  any mutable state in `this.options` — keeps the data flow explicit. */
  private async refreshSiblingBridgeAgentIds(projectPath: string): Promise<void> {
    try {
      const all = await this.registry.listAgents();
      const next = new Set<string>();
      for (const e of all) {
        if (e.entryType !== "client") continue;
        if (e.agentId === this.clientAgentId) continue; // exclude self
        const cv = e.clientInfo?.clientVersion ?? "";
        const isBridge = cv === "app-server-bridge" || cv === "acp-bridge" || cv === "opencode-plugin-bridge";
        if (!isBridge) continue;
        if (this.nativeSession) {
          // Exact pairing: the bridge and the inner client of ONE Codex session
          // share the native thread id. A bridge in the same directory that
          // belongs to another session is not this session's sibling.
          if (e.session?.client === this.nativeSession.client && e.session?.id === this.nativeSession.id) {
            next.add(e.agentId);
          }
        } else if (e.projectPath === projectPath) {
          next.add(e.agentId);
        }
      }
      this.siblingBridgeAgentIds = next;
    } catch (err: unknown) {
      console.error(
        "[MCP] sibling bridge refresh failed:",
        err instanceof Error ? err.message : err,
      );
    }
  }

  /** Fetch all conversations from the registry HTTP endpoint and seed the local store.
   *  Also replays any unsurfaced messages after WS reconnection.
   *
   *  IMPORTANT: A message is considered "already handled" if the registry has any ack
   *  for it in a terminal state (`displayed_to_client`, `answered`, `failed`). Without
   *  this check, restarting the client would re-surface every prior message because
   *  `surfacedInboxMessageIds` is in-memory and lost across process restarts. */
  private lastSyncedConversationCount: number | null = null;

  private async syncRegistryToLocalStore(): Promise<void> {
    if (this.syncInFlight) return;
    this.syncInFlight = true;
    try {
      // Refresh sibling bridge ids first so the acceptsChannelMessage filter
      // below recognizes auto-redirected messages targeting our sibling bridge.
      // Uses the path that was registered with the registry (set in
      // setupClientDetection after MCP roots resolution).
      await this.refreshSiblingBridgeAgentIds(this.resolvedProjectPath);

      const entries = await this.registry.listChannelConversations();
      const unsurfacedMessages: ChannelMessage[] = [];
      const TERMINAL_ACK_STATES = new Set(["displayed_to_client", "answered", "failed"]);
      for (const entry of entries) {
        const snapshot = await this.registry.getChannelConversation(entry.conversationId);
        if (!snapshot) continue;

        // Replay both messages AND acknowledgements so lastAckState/awaitingReply
        // reflect the registry's authoritative view after restart.
        this.channelRuntime.seedFromSnapshot(snapshot.messages, snapshot.acknowledgements);

        // Build a set of messageIds that the registry already saw reach a terminal
        // state. These should never be re-surfaced as "new" inbox items.
        const handledIds = new Set<string>();
        for (const ack of snapshot.acknowledgements ?? []) {
          if (TERMINAL_ACK_STATES.has(ack.state)) {
            handledIds.add(ack.messageId);
          }
        }

        for (const msg of snapshot.messages) {
          if (msg.fromAgentId === this.clientAgentId) continue;
          if (this.surfacedInboxMessageIds.has(msg.messageId)) continue;
          if (handledIds.has(msg.messageId)) {
            // Mark in-memory too so any concurrent live delivery dedupes correctly.
            this.surfacedInboxMessageIds.add(msg.messageId);
            continue;
          }
          if (
            !this.clientProfile.acceptsChannelMessage(msg, this.clientAgentId, {
              siblingBridgeAgentIds: this.siblingBridgeAgentIds,
              selfIdentity: this.options.identity,
            })
          )
            continue;
          if (msg.expiresAt && msg.expiresAt <= Date.now()) continue;
          unsurfacedMessages.push(msg);
        }
      }
      // Tool calls sync on every invocation; log only when the count changes.
      if (entries.length !== this.lastSyncedConversationCount) {
        this.lastSyncedConversationCount = entries.length;
        console.error(`[MCP] Synced ${entries.length} conversation(s) from registry to local store`);
      }
      // Exact-bound sessions have no mailbox: a message that missed the live
      // delivery window is not replayed. The registry keeps it visible for
      // channel_inbox, and senders get `failed` instead of a false ack.
      if (this.clientAgentId && this.clientProfile.deliveryMode === "push" && !this.isExactSessionClient()) {
        for (const msg of unsurfacedMessages) {
          this.deliverChannelMessage(msg);
        }
        if (unsurfacedMessages.length > 0) {
          console.error(`[MCP] Replayed ${unsurfacedMessages.length} unsurfaced message(s) after sync`);
        }
      }
    } catch (err: unknown) {
      console.error("[MCP] registry sync failed:", err instanceof Error ? err.message : err);
    } finally {
      this.syncInFlight = false;
    }
  }

  /** Endpoints whose conversations belong in this session's inbox: self plus
   *  the exact same-native-session bridge (never a same-directory peer). */
  private isConversationInInboxScope(snapshot: { messages: ChannelMessage[] }): boolean {
    const identity = this.options.identity ?? "global";
    const endpoints = new Set<string>();
    if (this.clientAgentId) endpoints.add(this.clientAgentId);
    if (this.nativeSession) {
      for (const id of this.siblingBridgeAgentIds) endpoints.add(id);
    }
    return snapshot.messages.some(
      (message) =>
        (message.identity ?? "global") === identity &&
        (endpoints.has(message.fromAgentId) ||
          (message.toAgentId !== undefined && endpoints.has(message.toAgentId))),
    );
  }

  private async postChannelAck(ack: ChannelAckRequest): Promise<void> {
    if (this.closed) return;
    // A lost terminal ack leaves the message `unknown` and non-resendable.
    // Fast retries cover a short outage; after that the ack is kept in memory
    // and retried slowly / replayed when the WS identifies again. Intermediate
    // acks still keep one try.
    const terminal =
      ack.state === "answered" || ack.state === "displayed_to_client" || ack.state === "failed";
    const key = terminal ? this.terminalAckKey(ack) : null;
    for (let attempt = 1; ; attempt++) {
      if (this.closed) return;
      try {
        await this.deliverAck(ack);
        if (key) this.pendingTerminalAcks.delete(key);
        return;
      } catch (err: unknown) {
        if (this.closed) return;
        if (!terminal) {
          console.error("[MCP] channel ack failed:", err instanceof Error ? err.message : err);
          return;
        }
        if (attempt >= ACK_FAST_ATTEMPTS) {
          console.error(
            `[MCP] channel ack failed after ${attempt} fast attempts; queued for slow retry/re-identify:`,
            err instanceof Error ? err.message : err,
          );
          this.enqueueTerminalAck(key as string, ack);
          return;
        }
        await this.waitForAckRetry(ACK_FAST_RETRY_MS);
      }
    }
  }

  private async deliverAck(ack: ChannelAckRequest): Promise<void> {
    await this.channelRuntime.acknowledgeMessage({
      conversationId: ack.conversationId,
      messageId: ack.messageId,
      state: ack.state,
      attemptCount: ack.attemptCount,
      actorId: ack.actorId,
      actorType: ack.actorType,
      detail: ack.detail,
    });
  }

  /** Semantic ACK identity: a repeated terminal ack for the same message,
   *  state, attempt and actor coalesces instead of starting another retry. */
  private terminalAckKey(ack: ChannelAckRequest): string {
    return [ack.messageId, ack.state, ack.attemptCount ?? 1, ack.actorId, ack.actorType, ack.conversationId].join("|");
  }

  private enqueueTerminalAck(key: string, ack: ChannelAckRequest): void {
    const existing = this.pendingTerminalAcks.get(key);
    if (existing) {
      existing.ack = ack;
      return;
    }
    const entry: PendingTerminalAck = { ack, timer: null, retrying: false };
    this.pendingTerminalAcks.set(key, entry);
    this.scheduleTerminalAckRetry(key, entry);
  }

  private scheduleTerminalAckRetry(key: string, entry: PendingTerminalAck): void {
    if (this.closed || this.pendingTerminalAcks.get(key) !== entry) return;
    entry.timer = setTimeout(() => {
      entry.timer = null;
      void this.retryTerminalAck(key, entry);
    }, ACK_SLOW_RETRY_MS);
    entry.timer.unref?.();
  }

  /** An ack authored by a session that has since been retired is never replayed
   *  under the new address; the registry re-surfaces the message instead. With
   *  no bound session (pre-init/unit boundary) there is nothing to invalidate. */
  private isCurrentAckActor(ack: ChannelAckRequest): boolean {
    if (this.clientAgentId === null) return true;
    return ack.actorId === this.clientAgentId || ack.actorId === "mcp-adapter";
  }

  private async retryTerminalAck(key: string, entry: PendingTerminalAck): Promise<void> {
    if (this.closed || this.pendingTerminalAcks.get(key) !== entry) return;
    if (!this.isCurrentAckActor(entry.ack)) {
      this.pendingTerminalAcks.delete(key);
      return;
    }
    if (entry.retrying) return;
    entry.retrying = true;
    try {
      await this.deliverAck(entry.ack);
      if (this.pendingTerminalAcks.get(key) === entry) this.pendingTerminalAcks.delete(key);
    } catch {
      if (this.pendingTerminalAcks.get(key) === entry) this.scheduleTerminalAckRetry(key, entry);
    } finally {
      entry.retrying = false;
    }
  }

  /** WS re-identify is the strongest signal that the registry can accept our
   *  acks again; replay every queued terminal ack exactly as first written. */
  private replayPendingTerminalAcks(): void {
    if (this.closed) return;
    for (const [key, entry] of [...this.pendingTerminalAcks]) {
      if (!this.isCurrentAckActor(entry.ack)) {
        this.pendingTerminalAcks.delete(key);
        continue;
      }
      if (entry.retrying) continue;
      if (entry.timer) {
        clearTimeout(entry.timer);
        entry.timer = null;
      }
      entry.retrying = true;
      void this.deliverAck(entry.ack)
        .then(() => {
          if (this.pendingTerminalAcks.get(key) === entry) this.pendingTerminalAcks.delete(key);
        })
        .catch(() => {
          if (this.pendingTerminalAcks.get(key) === entry) this.scheduleTerminalAckRetry(key, entry);
        })
        .finally(() => {
          entry.retrying = false;
        });
    }
  }

  private waitForAckRetry(ms: number): Promise<void> {
    const { promise, resolve } = Promise.withResolvers<void>();
    const wake = () => {
      clearTimeout(timer);
      this.ackRetryWaiters.delete(wake);
      resolve();
    };
    const timer = setTimeout(wake, ms);
    this.ackRetryWaiters.add(wake);
    return promise;
  }

  private clearPendingAcks(): void {
    for (const entry of this.pendingTerminalAcks.values()) {
      if (entry.timer) clearTimeout(entry.timer);
    }
    this.pendingTerminalAcks.clear();
    for (const wake of [...this.ackRetryWaiters]) wake();
  }

  // ── Infrastructure bootstrap ───────────────────────────────────────────────

  private async ensureInfrastructure(): Promise<void> {
    const registryAvailable = await this.registry.isAvailable();

    if (!registryAvailable) {
      if (!this.options.auto) {
        console.error("[MCP] Registry not available. Start with: open-agent-bridge registry start");
        return;
      }

      // Clients often start together, so several adapters can see no registry
      // at once. The losers of the bind join the winner instead of exiting.
      const deadline = Date.now() + REGISTRY_START_RACE_TIMEOUT_MS;
      for (;;) {
        console.error("[MCP] No registry found — starting embedded registry on :4999");
        const candidate = new RegistryServer();
        try {
          await candidate.start();
          this.embeddedRegistry = candidate;
          return;
        } catch (err) {
          try { await candidate.stop(); } catch { /* the bind error is the one to report */ }
          if ((err as NodeJS.ErrnoException).code !== "EADDRINUSE" || Date.now() >= deadline) throw err;
        }
        await new Promise((resolve) => setTimeout(resolve, REGISTRY_START_RACE_RETRY_MS));
        if (await this.registry.isAvailable()) return;
      }
    }
  }

  // ── Client detection ───────────────────────────────────────────────────────

  private setupClientDetection(): void {
    // Access the underlying MCP SDK Server to hook into the initialize handshake
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    const innerServer = (this.server as unknown as { server: any }).server;
    if (!innerServer) return;

    innerServer.oninitialized = async () => {
      try {
        if (this.clientAgentId || this.clientActivating) {
          console.error(`[MCP] Ignoring duplicate oninitialized`);
          return;
        }

        const clientVersion = innerServer.getClientVersion?.();
        if (!clientVersion?.name) return;

        this.clientActivating = true;

        const clientName: string = clientVersion.name;
        const version: string = clientVersion.version ?? "unknown";
        let profile: ClientBehaviorProfile;
        try {
          profile = this.profileResolver.resolve({ clientName });
        } catch (err) {
          // MCP initialize already completed when oninitialized runs, so the
          // handshake cannot be rejected. Fail closed instead of registering an
          // unknown client with a fabricated Codex profile.
          console.error(
            `[MCP] Unsupported MCP client "${clientName}" v${version}: ` +
              `${err instanceof Error ? err.message : String(err)} This session will not be registered.`,
          );
          this.clientActivating = false;
          return;
        }
        this.clientProfile = profile;
        if (this.clientProfile.id === "claude" && !claudeInboxSocketAvailable()) {
          console.error(
            "[MCP] No Claude Code inbox socket (CC < 2.1.224 or cross-session messaging off): " +
              "live push needs `oab claude --legacy-channels`; otherwise messages wait in channel_inbox.",
          );
        }

        // ── Capability probe ──────────────────────────────────────────────
        // Server→client push for non-Claude clients depends on which MCP
        // capabilities the client declared at initialize. Log + persist them so
        // we can confirm whether `agy` supports sampling/elicitation (the native
        // push/auto-delegation vectors). Best-effort; never blocks activation.
        try {
          const caps = innerServer.getClientCapabilities?.() ?? {};
          const summary = {
            clientName,
            version,
            sampling: Boolean((caps as Record<string, unknown>).sampling),
            elicitation: Boolean((caps as Record<string, unknown>).elicitation),
            roots: Boolean((caps as Record<string, unknown>).roots),
            raw: caps,
          };
          console.error(`[MCP] client capabilities: ${JSON.stringify(summary)}`);
          // Per-client filename so concurrent clients (Claude + agy) don't clobber
          // each other's snapshot in the shared dir.
          const safeName = clientName.toLowerCase().replace(/[^a-z0-9_-]/g, "-");
          writeFileSync(
            join(homedir(), ".gemini", "antigravity-cli", `oab-caps-${safeName}.json`),
            `${JSON.stringify(summary, null, 2)}\n`,
            "utf8",
          );
        } catch (err) {
          console.error(`[MCP] capability probe failed: ${String(err)}`);
        }

        // Resolve real project path from client's workspace roots (MCP roots protocol)
        let realProjectPath = this.options.projectPath;
        let realProjectName = basename(this.options.projectPath);
        const capabilities = innerServer.getClientCapabilities?.();
        if (capabilities?.roots) {
          try {
            const rootsResult = await innerServer.listRoots();
            if (rootsResult.roots?.length > 0) {
              const firstRoot = rootsResult.roots[0];
              if (firstRoot.uri.startsWith("file://")) {
                // fileURLToPath (not URL.pathname): on Windows it yields
                // C:\Users\… instead of /C:/Users/…, so the registered path
                // matches the host's cwd and the native session sidecar.
                realProjectPath = fileURLToPath(firstRoot.uri);
                realProjectName = firstRoot.name || basename(realProjectPath);
              }
            }
          } catch {
            // fall back to configured projectPath
          }
        }

        // Persist the resolved project path so downstream lookups (sibling
        // bridge ids, etc.) match what the client actually identified itself
        // with via the MCP roots protocol, not the cwd-derived constructor
        // default. We do NOT mutate `this.options.projectPath` — keeping the
        // constructor argument immutable avoids side-effects in callers that
        // may have captured the original options object.
        this.resolvedProjectPath = realProjectPath;
        this.detectedClientName = clientName;
        this.detectedClientVersion = version;
        this.detectedProjectName = realProjectName;


        // Exact native-session binding. Claude/Codex/OMP/Grok are addressed by the
        // host-assigned id, never by directory. No id → register unaddressable
        // (fail closed) rather than fall back to a same-directory peer.
        const exactSessionClient = EXACT_SESSION_CLIENTS.has(this.clientProfile.id);
        if (exactSessionClient) {
          const resolved = resolveHostSessionBinding(this.clientProfile.id, {
            env: process.env,
            hostPid: process.ppid,
          });
          if (resolved?.projectPath) {
            realProjectPath = resolved.projectPath;
            realProjectName = basename(realProjectPath);
            this.resolvedProjectPath = realProjectPath;
            this.detectedProjectName = realProjectName;
          }
          this.nativeSession = resolved?.binding ?? null;
          this.sessionSourcePath = resolved?.sourcePath ?? null;
          if (!this.nativeSession) {
            console.error(
              `[MCP] No exact ${this.clientProfile.id} native session id in host context; ` +
                "this session registers but is NOT addressable until it is bound.",
            );
          }
        }
        // Detect the real project type (node/python/etc.) instead of
        // registering every client session as "unknown".
        let projectType = "unknown";
        try {
          projectType = (await detectProjectType(realProjectPath)).type;
        } catch {
          // Unreadable project dir — keep "unknown".
        }
        this.detectedProjectType = projectType;

        const sessionSalt = exactSessionClient
          ? (this.nativeSession?.id ?? `unbound:${process.pid}`)
          : undefined;
        this.clientAgentId = this.buildStableClientAgentId(
          clientName,
          realProjectPath,
          this.options.identity,
          sessionSalt,
        );
        const registration = this.buildClientRegistration();

        await this.channelRuntime.activateClient(registration);
        this.clientActivated = true;
        await this.syncRegistryToLocalStore();
        this.drainPendingPreInitMessages();
        console.error(`[MCP] Registered client: ${realProjectName} (${clientName} v${version})`);

        // Watch native identity independently of the project resolved at startup:
        // OMP can publish its binding after MCP initialization or switch sessions.
        if (exactSessionClient && !this.sessionWatchTimer) {
          this.sessionWatchTimer = setInterval(() => {
            if (!this.sessionRebindInFlight) this.refreshNativeSession();
          }, 2_000);
          this.sessionWatchTimer.unref?.();
        }

        if (this.clientProfile.id === "opencode") {
          await this.autoCreateChannels(registration);
        }

        const cleanup = async () => {
          this.clearSyncTimers();
          this.clearPendingAcks();
          this.surfacedInboxMessageIds.clear();
          await this.channelRuntime.deactivateClient();
          this.clientAgentId = null;
          if (this.embeddedRegistry) {
            try { await this.embeddedRegistry.stop(); } catch { /* ignore */ }
            this.embeddedRegistry = null;
          }
        };

        process.once("SIGINT", cleanup);
        process.once("SIGTERM", cleanup);
        process.once("beforeExit", cleanup);
      } catch (err) {
        this.clientActivating = false;
        console.error("[MCP] Failed to register client:", err);
      }
    };
  }

  private buildStableClientAgentId(
    clientName: string,
    projectPath: string,
    identity?: string,
    nativeSessionId?: string,
  ): string {
    return buildStableClientAgentId(clientName, projectPath, identity, nativeSessionId);
  }

  /** Registration payload rebuilt from the identity captured at initialize.
   *  Reused verbatim when a session rebinds to a new native id. */
  private buildClientRegistration(): AgentRegistration {
    const agentId = this.clientAgentId;
    if (!agentId) throw new Error("Cannot build a registration before the client identifies itself");
    return {
      agentId,
      name: this.detectedProjectName,
      url: "",
      wsUrl: "",
      port: 0,
      projectPath: this.resolvedProjectPath,
      projectName: this.detectedProjectName,
      projectType: this.detectedProjectType,
      card: {
        name: this.detectedProjectName,
        description: `AI client: ${this.detectedClientName} v${this.detectedClientVersion} — ${this.detectedProjectName}`,
        url: "",
        version: this.detectedClientVersion,
        protocolVersion: "0.3.0",
        capabilities: { streaming: false, pushNotifications: false, stateTransitionHistory: false },
        defaultInputModes: ["text"],
        defaultOutputModes: ["text"],
        skills: [],
      },
      registeredAt: Date.now(),
      entryType: "client",
      identity: this.options.identity,
      clientInfo: { clientName: this.detectedClientName, clientVersion: this.detectedClientVersion },
      ...(this.nativeSession
        ? { session: this.nativeSession }
        : EXACT_SESSION_CLIENTS.has(this.clientProfile.id)
          ? { sessionStatus: "unbound" as const }
          : {}),
    };
  }

  private async autoCreateChannels(registration: AgentRegistration): Promise<void> {
    try {
      const all = await this.registry.listAgents();
      const selfId = registration.agentId;
      const peers = all.filter(
        (e) =>
          e.agentId !== selfId &&
          e.agentId !== "client-dashboard-ui",
      );

      if (peers.length === 0) {
        console.error("[MCP] OpenCode auto-channels: no peers found");
        return;
      }

      for (const peer of peers) {
        const conversationId = this.buildDeterministicConversationId(selfId, peer.agentId);
        const existing = this.channelRuntime.getConversation(conversationId);
        if (existing) continue;

        try {
          await this.channelRuntime.sendMessage({
            conversationId,
            toAgentId: peer.agentId,
            kind: "presence",
            content: `${registration.name} (OpenCode) is now connected`,
            expectsResponse: false,
            requiresAck: false,
          });
        } catch (err) {
          console.error(
            `[MCP] OpenCode auto-channel to ${peer.agentId.slice(0, 16)} failed:`,
            err instanceof Error ? err.message : err,
          );
        }
      }

      console.error(`[MCP] OpenCode auto-channels: created ${peers.length} channel(s)`);
    } catch (err) {
      console.error(
        "[MCP] OpenCode auto-channel creation failed:",
        err instanceof Error ? err.message : err,
      );
    }
  }

  /**
   * Generates a deterministic conversation ID for a bilateral session between two agents.
   * The ID is symmetric (same result regardless of which side initiates) and stable
   * across restarts, so both agents can always find their shared conversation thread.
   */
  private buildDeterministicConversationId(agentIdA: string, agentIdB: string): string {
    const sorted = [agentIdA, agentIdB].sort().join("\n");
    const hex = createHash("sha1").update(sorted).digest("hex");
    // Format as UUID v4-shaped string for compatibility
    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-4${hex.slice(13, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`;
  }

  // ── Meta-tools ─────────────────────────────────────────────────────────────

  /** Marks a tool group before registering it, so connect() and callers that
   *  register selected groups cannot add the same tool name twice. */
  private markToolGroup(name: string): boolean {
    if (this.registeredToolGroups.has(name)) return false;
    this.registeredToolGroups.add(name);
    return true;
  }

  private registerMetaTools(): void {
    this.registerGuideTools();
    this.registerSessionTools();
    this.registerDiscoveryTools();
    this.registerConversationManagementTools();
    this.registerChannelMessagingTools();
    this.registerRecoveryTools();
  }

  /** agent_bridge_guide */
  private registerGuideTools(): void {
    if (!this.markToolGroup("guide")) return;
    this.server.registerTool(
      "agent_bridge_guide",
      {
        description:
          "Read the open-agent-bridge MCP usage guide. " +
          "Use this when you need setup instructions, send/reply workflow, `expectsResponse` semantics, delivery ACK meanings, or troubleshooting.",
        inputSchema: {
          topic: z
            .enum(["overview", "setup", "send", "reply", "acks", "troubleshooting", "all"])
            .optional()
            .describe("Guide section to return (default: all)."),
        },
      },
      async ({ topic = "all" }) => ({
        content: [{ type: "text" as const, text: buildAgentBridgeGuide(topic) }],
      }),
    );
  }

  /** session_info — exact native identity of THIS session. */
  private registerSessionTools(): void {
    if (!this.markToolGroup("session")) return;
    this.server.registerTool(
      "session_info",
      {
        description:
          "Show this session's exact native binding: client, native session id, name, remarks and delivery transport. " +
          "Pass name and/or remarks to set them; they are persisted against the native session identity, so resuming the " +
          "same session restores them while a new/forked/cleared session starts fresh. Never stores transport credentials.",
        inputSchema: {
          name: z.string().optional().describe("Human-readable session name to persist"),
          remarks: z.string().optional().describe("Free-form remarks to persist for this native session"),
        },
      },
      async ({ name, remarks }) => {
        // OMP publishes on lifecycle events; resolve the host sidecar on demand
        // so a /new or a late first publish is reflected without an inbound.
        await this.refreshHostBindingOnDemand();
        if (!this.nativeSession) {
          return {
            content: [{
              type: "text" as const,
              text:
                `This ${this.clientProfile.id} session has no bound native session id, so it is not addressable. ` +
                "Finish the client's launch/integration path and restart the session.",
            }],
            isError: true,
          };
        }
        try {
          const { session } = await this.registry.getAgent(this.clientAgentId!);
          if (session?.client !== this.nativeSession.client || session.id !== this.nativeSession.id) {
            throw new Error("Registry entry no longer matches this native session");
          }
          this.nativeSession = {
            ...this.nativeSession,
            name: session.name,
            remarks: session.remarks,
          };
        } catch (err) {
          return {
            content: [{ type: "text" as const,
              text: `Cannot load session metadata: ${err instanceof Error ? err.message : String(err)}` }],
            isError: true,
          };
        }
        if (name !== undefined || remarks !== undefined) {
          this.nativeSession = {
            ...this.nativeSession,
            ...(name !== undefined ? { name } : {}),
            ...(remarks !== undefined ? { remarks } : {}),
          };
          try {
            await this.registry.setSessionMetadata({
              client: this.nativeSession.client,
              sessionId: this.nativeSession.id,
              identity: this.options.identity,
              ...(name !== undefined ? { name } : {}),
              ...(remarks !== undefined ? { remarks } : {}),
            });
          } catch (err) {
            return {
              content: [{
                type: "text" as const,
                text: `Metadata was updated locally but the registry rejected it: ${err instanceof Error ? err.message : String(err)}`,
              }],
              isError: true,
            };
          }
        }
        return {
          content: [{
            type: "text" as const,
            text: JSON.stringify(
              {
                agentId: this.clientAgentId,
                client: this.nativeSession.client,
                sessionId: this.nativeSession.id,
                name: this.nativeSession.name,
                remarks: this.nativeSession.remarks,
                transport: this.nativeSession.transport,
                identity: this.options.identity,
                sourcePath: this.sessionSourcePath,
              },
              null,
              2,
            ),
          }],
        };
      },
    );
  }

  /** list_agents */
  private registerDiscoveryTools(): void {
    if (!this.markToolGroup("discovery")) return;
    this.server.registerTool(
      "list_agents",
      {
        description:
          "List all agents and client sessions connected to open-agent-bridge. " +
          "Returns agentId, project path, health, skills, and client peer labels such as [Claude Code], [Codex inner], [OpenCode], [OMP], [Antigravity inner]. " +
          "WORKFLOW: call this first to discover targets before using message_client_session. " +
          "Pass includeClients=true to see Claude Code/Codex/OpenCode/OMP/Antigravity client sessions; bridge daemons are internal and routing to them is automatic.",
        inputSchema: {
          skill: z.string().optional().describe("Filter agents with this skill (e.g. 'endpoint-find')"),
          project: z.string().optional().describe("Filter by project name or path substring"),
          healthyOnly: z.boolean().optional().describe("Only show healthy agents (default: true)"),
          includeClients: z.boolean().optional().describe("Include client sessions (Claude Code, Codex, OpenCode, OMP, Antigravity) that have no HTTP skills (default: false). Set true when looking for a session to message."),
        },
      },
      async ({ skill, project, healthyOnly = true, includeClients = false }) => {
        try {
          await this.refreshHostBindingOnDemand();
          let agents = await this.registry.listAgents({
            skill,
            project,
            healthy: healthyOnly ? true : undefined,
          });
          // Identity hard wall: client sessions of a different namespace are
          // invisible. Skilled agents / infra (no identity) stay visible to all.
          const selfIdentity = this.options.identity ?? "global";
          agents = agents.filter(
            (a) => a.entryType !== "client" || (a.identity ?? "global") === selfIdentity,
          );
          if (!includeClients) {
            agents = agents.filter((a) => a.entryType !== "client" || a.card.skills.length > 0);
          }
          return { content: [{ type: "text" as const, text: formatAgentsSummary(agents) }] };
        } catch {
          return {
            content: [{ type: "text" as const, text: "Registry not reachable at localhost:4999." }],
            isError: true,
          };
        }
      }
    );
  }

  /** channel_inbox */
  private registerConversationManagementTools(): void {
    if (!this.markToolGroup("conversation")) return;
    this.server.registerTool(
      "channel_inbox",
      {
        description:
          "Check this agent's channel inbox for pending inbound messages from other agents. " +
          "Returns conversations with a 'replyWith' field — pass those exact values to the reply tool. " +
          "WORKFLOW: (1) call channel_inbox to see pending messages, " +
          "(2) read the replyWith field of each pending conversation, " +
          "(3) call reply(replyWith.agentId, replyWith.conversationId, replyWith.replyTo, yourMessage). " +
          "Syncs automatically from the registry before returning so the view is always current.",
        inputSchema: {
          expiredOnly: z.boolean().optional().describe("Show only locally expired conversations awaiting reply"),
          pendingOnly: z.boolean().optional().describe("Show only conversations awaiting reply (default: true). Set false for the GLOBAL view of all tracked conversations."),
          limit: z.coerce.number().optional().describe("Max conversations returned (default: 25). Protects against context saturation when many are pending."),
          includeMessages: z.boolean().optional().describe("Include each conversation's FULL message history (default: false — only previews + replyWith are returned, to keep the inbox light). Set true (ideally with a narrow view) to read full threads."),
        },
      },
      async ({ expiredOnly = false, pendingOnly = true, limit = 25, includeMessages = false }) => {
        try {
          // Always sync from registry so inbox shows current state even when WS was interrupted
          await this.syncRegistryToLocalStore();

          const allConversations = (expiredOnly
            ? this.conversationService.listExpiredSnapshots(limit)
            : pendingOnly
              ? this.conversationService.listPendingSnapshots()
              : this.conversationService.listRecentSnapshots(limit)
          ).filter((snapshot) => this.isConversationInInboxScope(snapshot));
          // Bound the payload: even with hundreds pending, never flood the agent's
          // context. Newest-first so the most relevant are shown; the rest are
          // summarized as a count with a pointer to channel_clear / global view.
          const totalCount = allConversations.length;
          const conversations = allConversations.slice(0, limit);
          if (conversations.length === 0) {
            return {
              content: [{
                type: "text" as const,
                text: expiredOnly
                  ? "No expired channel conversations for this client."
                  : pendingOnly
                    ? "No pending channel conversations for this client."
                    : "No tracked channel conversations for this client.",
              }],
            };
          }

          // Prefetch the agents list once. `replyWith.agentId` must resolve to
          // the bridge that owns the sender's EXACT native session; a bridge in
          // the same directory may belong to a different CLI thread.
          let agentById = new Map<string, RegistryEntry>();
          const bridgeBySession = new Map<string, RegistryEntry>();
          const bridgeVersion = (entry: RegistryEntry): boolean => {
            const cv = entry.clientInfo?.clientVersion;
            return (
              cv === "app-server-bridge" ||
              cv === "acp-bridge" ||
              cv === "opencode-plugin-bridge"
            );
          };
          try {
            const allAgents = await this.registry.listAgents();
            for (const entry of allAgents) {
              agentById.set(entry.agentId, entry);
              if (bridgeVersion(entry) && entry.session?.id) {
                bridgeBySession.set(`${entry.session.client}:${entry.session.id}`, entry);
              }
            }
          } catch {
            // best-effort — fall through with empty maps; replyWith just keeps the raw fromAgentId
          }
          const resolveReplyAgentId = (rawAgentId: string): string => {
            const entry = agentById.get(rawAgentId);
            if (!entry) return rawAgentId;
            const cn = (entry.clientInfo?.clientName ?? "").toLowerCase();
            const isBridge = bridgeVersion(entry);
            const isCodexOrOpenCode = cn.includes("codex") || cn.includes("opencode");
            if (!isCodexOrOpenCode || isBridge) return rawAgentId;
            // Exact native pairing only. A legacy sender without a native id
            // keeps the raw id so the existing paired redirect applies; never
            // resolve by the shared project directory.
            if (!entry.session?.id) return rawAgentId;
            return bridgeBySession.get(`${entry.session.client}:${entry.session.id}`)?.agentId ?? rawAgentId;
          };

          const payload = conversations.map((snapshot) => {
            // Find the latest inbound pending message (not from self) to surface reply context
            const latestInbound = snapshot.pendingMessages
              .filter((m) => m.fromAgentId !== this.clientAgentId)
              .at(-1);

            const routedReplyAgentId = latestInbound
              ? resolveReplyAgentId(latestInbound.fromAgentId)
              : undefined;

            // Identify the peer on the other side of the conversation — uses the
            // ORIGINAL fromAgentId (typically the inner MCP client for Codex)
            // so the label reflects the agent, not the bridge daemon plumbing.
            const peerEntry = latestInbound ? agentById.get(latestInbound.fromAgentId) : undefined;
            const peerType: PeerType | undefined = peerEntry ? getPeerType(peerEntry) : undefined;
            const peerLabel = peerEntry ? getPeerTypeLabel(peerEntry) : undefined;

            return {
              conversationId: snapshot.conversation.conversationId,
              status: snapshot.status,
              awaitingReply: snapshot.conversation.awaitingReply,
              lastAckState: snapshot.conversation.lastAckState,
              lastUpdatedAt: snapshot.lastUpdatedAt,
              expiresAt: snapshot.lastMessage?.expiresAt,
              lastMessagePreview: snapshot.lastMessage?.content.slice(0, 160),
              // peerType lets the LLM identify who is on the other end (Claude
              // Code / Codex inner / Antigravity inner / etc.) without parsing
              // agentId prefixes manually.
              ...(peerType ? { peerType, peerLabel } : {}),
              // Exact parameters to pass to the reply tool — no guesswork needed.
              // For Codex peers, `agentId` is already the bridge so the message
              // is delivered as a turn prompt. The original sender's fromAgentId is
              // preserved in `originalFromAgentId` for traceability.
              replyWith: latestInbound
                ? {
                    agentId: routedReplyAgentId!,
                    conversationId: snapshot.conversation.conversationId,
                    replyTo: latestInbound.messageId,
                    ...(peerType ? { peerType } : {}),
                    ...(routedReplyAgentId !== latestInbound.fromAgentId
                      ? { originalFromAgentId: latestInbound.fromAgentId }
                      : {}),
                  }
                : undefined,
              pendingMessages: snapshot.pendingMessages.map((message) => ({
                messageId: message.messageId,
                fromAgentId: message.fromAgentId,
                fromAgentName: message.fromAgentName,
                toAgentId: message.toAgentId,
                expiresAt: message.expiresAt,
                content: message.content,
              })),
              messages: includeMessages
                ? snapshot.messages.map((message) => ({
                    messageId: message.messageId,
                    fromAgentId: message.fromAgentId,
                    fromAgentName: message.fromAgentName,
                    toAgentId: message.toAgentId,
                    replyTo: message.replyTo,
                    content: message.content,
                    createdAt: message.createdAt,
                  }))
                : undefined,
            };
          });

          const view = expiredOnly ? "expired" : pendingOnly ? "pending" : "all";
          const truncated = totalCount > conversations.length;
          const result = {
            summary: {
              view,
              total: totalCount,
              shown: conversations.length,
              truncated,
              ...(truncated
                ? {
                    hint:
                      `Showing the ${conversations.length} most recent of ${totalCount}. ` +
                      "Use channel_clear({scope:'answered'|'failed'|'all'}) to clear handled threads so new ones surface, " +
                      "or raise `limit`. Use channel_inbox(pendingOnly=false) for the global view.",
                  }
                : {}),
            },
            conversations: payload,
          };

          return {
            content: [{ type: "text" as const, text: JSON.stringify(result, null, 2) }],
          };
        } catch (err) {
          return {
            content: [{ type: "text" as const, text: `Error: ${err instanceof Error ? err.message : String(err)}` }],
            isError: true,
          };
        }
      }
    );

    // ── channel_clear ──────────────────────────────────────────────────────
    this.server.registerTool(
      "channel_clear",
      {
        description:
          "Clear handled conversations from THIS agent's inbox so a saturated inbox " +
          "never buries new messages. Suppresses them from channel_inbox (reversible " +
          "server-side) and drops them locally. NEVER clears still-unanswered " +
          "(pending) threads in bulk — only via an explicit conversationId. " +
          "Scopes: 'answered' (replied), 'failed' (failed + expired), 'all' (every " +
          "non-pending thread), or a specific conversationId.",
        inputSchema: {
          scope: z
            .string()
            .describe("'answered' | 'failed' | 'all' | a specific conversationId"),
        },
      },
      async ({ scope }) => {
        try {
          await this.syncRegistryToLocalStore();
          const tracked = this.conversationService
            .listRecentSnapshots(1000)
            .filter((snapshot) => this.isConversationInInboxScope(snapshot))
            .map((s) => ({ conversationId: s.conversation.conversationId, status: s.status }));
          const ids = selectConversationsToClear(tracked, scope);

          let cleared = 0;
          const suppressFailures: Array<{ id: string; error: string }> = [];
          const localFailures: Array<{ id: string; error: string }> = [];
          for (const id of ids) {
            try {
              await this.registry.suppressChannelConversation(id);
            } catch (err) {
              // The registry is authoritative: keep the local conversation so a
              // retry can recover instead of hiding a failed suppression.
              suppressFailures.push({ id, error: err instanceof Error ? err.message : String(err) });
              continue;
            }
            try {
              this.conversationService.deleteConversation(id);
            } catch (err) {
              localFailures.push({ id, error: err instanceof Error ? err.message : String(err) });
              continue;
            }
            cleared++;
          }

          const lines = [`Cleared ${cleared} conversation(s) (scope: ${scope}).`];
          if (suppressFailures.length > 0) {
            lines.push(
              `Failed to suppress ${suppressFailures.length}: ` +
                suppressFailures.map((failure) => `${failure.id} (${failure.error})`).join("; "),
            );
          }
          if (localFailures.length > 0) {
            lines.push(
              `Local removal failed after successful suppress ${localFailures.length}: ` +
                localFailures.map((failure) => `${failure.id} (${failure.error})`).join("; "),
            );
          }

          return {
            content: [{
              type: "text" as const,
              text: lines.join("\n"),
            }],
            ...(suppressFailures.length + localFailures.length > 0 ? { isError: true as const } : {}),
          };
        } catch (err) {
          return {
            content: [{ type: "text" as const, text: `Error: ${err instanceof Error ? err.message : String(err)}` }],
            isError: true,
          };
        }
      }
    );
  }

  /** message_status, resend_message — explicit recovery without a mailbox. */
  private registerRecoveryTools(): void {
    if (!this.markToolGroup("recovery")) return;
    this.server.registerTool(
      "message_status",
      {
        description:
          "Look up one channel message by messageId and report its delivery state: " +
          "delivered (displayed_to_client/answered), failed, or unknown (no terminal confirmation), " +
          "with the last ack detail, target agentId and native session id. Read-only. " +
          "Use before deciding whether a manual resend is needed.",
        inputSchema: {
          messageId: z.string().describe("Exact messageId returned when the message was sent"),
          conversationId: z.string().optional().describe("Conversation id (optional; speeds the lookup)"),
        },
      },
      async ({ messageId, conversationId }) => {
        try {
          const found = await this.findChannelMessage({ messageId, conversationId });
          if (!found) {
            return {
              content: [{ type: "text" as const, text: `Message ${messageId} not found in the registry.` }],
              isError: true,
            };
          }
          const status = await this.withTargetLiveness(found.snapshot, found.message);
          return { content: [{ type: "text" as const, text: JSON.stringify(status, null, 2) }] };
        } catch (err) {
          return {
            content: [{ type: "text" as const, text: `Error: ${err instanceof Error ? err.message : String(err)}` }],
            isError: true,
          };
        }
      },
    );

    this.server.registerTool(
      "resend_message",
      {
        description:
          "Manually resend ONE existing channel message (same messageId) after a failed/unknown delivery. " +
          "The registry refuses when the message was already delivered, when the original target is offline, " +
          "or when its native session id changed; it never reroutes to a same-directory peer. " +
          "Use message_status first to inspect the reason.",
        inputSchema: {
          conversationId: z.string().describe("Conversation id of the original message"),
          messageId: z.string().describe("messageId of the original message to resend"),
        },
      },
      async ({ conversationId, messageId }) => {
        try {
          const found = await this.findChannelMessage({ messageId, conversationId });
          if (!found) {
            return {
              content: [{ type: "text" as const, text: `Message ${messageId} not found in the registry.` }],
              isError: true,
            };
          }
          const status = await this.withTargetLiveness(found.snapshot, found.message);
          if (!status.resendable) {
            // The classifier already records why this message may not be resent
            // (already delivered, unknown outcome, post-accept failure, or the
            // original target not being live). Surface that reason instead of
            // guessing "after the native session accepted the turn" for every
            // failed state — a pre-native failure on a dead target is not that.
            const reason =
              status.state === "delivered"
                ? `already delivered (${status.lastAckState})`
                : (status.resendBlockReason ??
                  (status.state === "failed"
                    ? `failed (${status.lastAckDetail ?? "no ack detail"})`
                    : "no explicit pre-delivery failure proof (delivery may still be in flight)"));
            return {
              content: [{ type: "text" as const, text: `Message ${messageId} not resent: ${reason}${reason.endsWith(".") ? "" : "."}` }],
              isError: true,
            };
          }
          const result = await this.registry.retryChannelMessage(conversationId, messageId);
          if (!result.ok) {
            return {
              content: [{ type: "text" as const, text: `Resend refused: ${result.error}` }],
              isError: true,
            };
          }
          return {
            content: [{
              type: "text" as const,
              text: [
                `Resent ${messageId} to ${result.message.toAgentId ?? "broadcast"} ` +
                  `(attempt ${result.message.attemptCount ?? "?"}).`,
                "Delivery is not confirmed; call message_status to check the new state.",
              ].join("\n"),
            }],
          };
        } catch (err) {
          return {
            content: [{ type: "text" as const, text: `Error: ${err instanceof Error ? err.message : String(err)}` }],
            isError: true,
          };
        }
      },
    );
  }

  /** Find one message; registry is the source of truth (survives restarts). */
  private async findChannelMessage(params: {
    messageId: string;
    conversationId?: string;
  }): Promise<{
    snapshot: ChannelConversationSnapshot;
    message: ChannelMessage;
  } | null> {
    const identity = this.options.identity ?? "global";
    const snapshot = params.conversationId
      ? await this.registry.getChannelConversation(params.conversationId)
      : await this.registry.getChannelMessage(params.messageId);
    if (!snapshot) return null;
    const message = snapshot.messages.find(
      (candidate) =>
        candidate.messageId === params.messageId && (candidate.identity ?? "global") === identity,
    );
    return message ? { snapshot, message } : null;
  }

  /** Mirror the registry's liveness half so the tool advertises the same
   *  resendable result as the HTTP status route and retry guard. */
  private async withTargetLiveness(
    snapshot: NonNullable<Awaited<ReturnType<RegistryClient["getChannelConversation"]>>>,
    message: ChannelMessage,
  ): Promise<ReturnType<typeof classifyMessageStatus>> {
    if (!message.toAgentId) return classifyMessageStatus(snapshot, message);
    try {
      const entry = (await this.registry.listAgents()).find((agent) => agent.agentId === message.toAgentId);
      const originalSessionId =
        typeof message.meta?.targetSessionId === "string" ? message.meta.targetSessionId : undefined;
      const live = Boolean(
        entry &&
          entry.healthy &&
          Date.now() - entry.lastHeartbeat <= 60_000 &&
          entry.wsConnected !== false &&
          (entry.entryType !== "client" ||
            (entry.session?.id && (!originalSessionId || entry.session.id === originalSessionId))),
      );
      return classifyMessageStatus(snapshot, message, {
        targetLive: live,
        targetReason: live ? undefined : `Original target ${message.toAgentId} is not live.`,
      });
    } catch {
      return classifyMessageStatus(snapshot, message, {
        targetLive: false,
        targetReason: "Registry unavailable while checking the original target.",
      });
    }
  }

  /** message_client_session, reply */
  private registerChannelMessagingTools(): void {
    if (!this.markToolGroup("messaging")) return;
    this.server.registerTool(
      "message_client_session",
      {
        description:
          "Send a message to a client session (Claude Code, Codex, OpenCode, OMP, Antigravity). " +
          "Each pair of agents shares one thread: a new message continues it. " +
          "USE THIS when you want to proactively send a message or task to another agent. " +
          "DO NOT USE THIS to reply to a pending inbound message — use the reply tool for that instead. " +
          "\n\nWORKFLOW: (1) call list_agents(includeClients=true) to find the target's agentId, " +
          "(2) call message_client_session(clientId=<agentId>, message=<text>). " +
          "Target resolution order when clientId is not provided: " +
          "(a) conversationId participant lookup, (b) project name/path match; " +
          "when a project has multiple sessions, claude-code > opencode > antigravity > codex (override with clientType). " +
          "\n\nDELIVERY SEMANTICS by target type — every target gets the message as a new turn in its live session:" +
          "\n  • Claude Code  → through Claude Code's inbox socket (≥ 2.1.224; fallback: <channel> push event)." +
          "\n  • Codex        → through the app-server daemon into the live TUI (codex ≥ 0.162), or by the `oab codex start` bridge into its own thread." +
          "\n  • OpenCode     → the plugin queues it in the session in use (OpenCode 2 opens it from the home screen)." +
          "\\n  • OMP          → the extension starts a follow-up turn." +
          "\\n  • Grok Build   → through the Grok leader (`[cli] use_leader = true`): queued in the live session, after the running turn." +
          "\\n  • Antigravity  → through agy's language server once the session ran `open-agent-bridge antigravity attach` (the plugin asks for it); before that, the Stop hook delivers it at the end of the next turn." +
          "\\n  Claude/Codex/OMP are addressed by their EXACT native session id. A stale, cleared or offline session is rejected explicitly; the message is never queued for replay or redirected to a same-directory peer." +
          "\\n  A delivery that fails on OpenCode/Antigravity stays pending and is retried." +
          "\n\nRESPONSE SEMANTICS: set expectsResponse=true only when you need a reply; set false for FYI/fire-and-forget. " +
          "If omitted, the adapter infers it from the message text." +
          "\n\nROUTING (you do NOT need to know which agentId is the bridge): if you pass an inner " +
          "Codex MCP-client agentId (e.g. client-codex-mcp-client-*), " +
          "the adapter auto-redirects the message to the bridge for the same project. So you can copy " +
          "the `agentId` from an injected message's reply template or `replyWith.agentId` from channel_inbox " +
          "directly — routing is fixed transparently. This avoids the failure mode where a message " +
          "gets stuck at `delivered_to_bridge` because it was sent to a passive inner client.",
        inputSchema: {
          clientId: z.string().optional().describe("Exact agentId of the target client session (from list_agents). Most reliable — use this whenever possible."),
          sessionId: z.string().optional().describe("Native session id of the target (Claude session uuid, Codex thread id, OMP session id). Exact; never resolved by directory."),
          project: z.string().optional().describe("Project name or path substring. Disabled for Claude/Codex/OMP sessions — those require clientId or sessionId."),
          clientType: z.string().optional().describe("Filter by client type when project matches multiple sessions: 'claude-code', 'opencode', 'codex', 'omp', 'grok', or 'antigravity'. Ignored when clientId is set."),
          message: z.string().describe("Message text to send to the target session"),
          conversationId: z.string().optional().describe("Thread to continue. Leave blank to use the thread this pair of agents already shares (it is created on first use)."),
          replyTo: z.string().optional().describe("messageId to thread this message as a reply to (optional, for in-thread continuations)"),
          taskId: z.string().optional().describe("Optional task ID to associate with this conversation"),
          expectsResponse: z.boolean().optional().describe("Set true if you require a reply, false for fire-and-forget. If omitted, the adapter infers it from the message text."),
          timeoutMs: z.coerce.number().optional().describe("How long to wait for a reply before reporting timeout (ms, default: 300000). Only used when expectsResponse=true."),
        },
      },
      async (input) => this.handleMessageClientSession(input)
    );

    this.server.registerTool(
      "reply",
      {
        description:
          "Reply to a pending inbound channel message from another agent and mark the thread as answered. " +
          "USE THIS when channel_inbox shows a pending message and you want to respond. " +
          "DO NOT USE THIS to initiate a new conversation — use message_client_session for that. " +
          "\n\nWORKFLOW: (1) call channel_inbox(pendingOnly=true), " +
          "(2) read the replyWith field of the conversation, " +
          "(3) call reply(agentId=replyWith.agentId, conversationId=replyWith.conversationId, replyTo=replyWith.replyTo, message=<your response>). " +
          "All three routing fields (agentId, conversationId, replyTo) are REQUIRED — copy them exactly from replyWith. " +
          "After calling this, the conversation is marked 'answered' and the sender receives your reply." +
          "\n\nROUTING: if `agentId` is a Codex inner MCP client (which is what its `reply` tool " +
          "stamps as `fromAgentId` of their replies), the adapter auto-redirects to the project's bridge " +
          "daemon so the agent receives your reply as a turn prompt. You should always copy " +
          "`replyWith.agentId` verbatim — do NOT try to substitute a bridge agentId yourself. " +
          "Claude Code, Codex (≥ 0.162) and OpenCode targets receive the reply as a new turn in their live session.",
        inputSchema: {
          agentId: z.string().describe("The agentId of the sender you are replying to — MUST be replyWith.agentId from channel_inbox"),
          message: z.string().describe("Your reply text"),
          conversationId: z.string().describe("The conversation thread ID — MUST be replyWith.conversationId from channel_inbox"),
          replyTo: z.string().describe("The messageId you are replying to — MUST be replyWith.replyTo from channel_inbox"),
          taskId: z.string().optional().describe("Task ID associated with the conversation (optional)"),
          skillId: z.string().optional().describe("Optional fallback skill when using task invocation"),
        },
      },
      async ({ agentId, message, conversationId, replyTo, taskId, skillId }) => {
        try {
          await this.refreshHostBindingOnDemand();
          // Sync store before reply so resolveReplyContext has fresh data
          await this.syncRegistryToLocalStore();

          // Auto-redirect: if `agentId` is a Codex inner MCP client (which is
          // typically what `replyWith.agentId` returns when the inbound message came
          // from that agent), route the reply through the project's bridge
          // so the agent actually receives it as a turn prompt.
          let routedAgentId = agentId;
          try {
            const target = await this.resolveAgent(agentId);
            if (target.entryType === "client") {
              this.assertTargetOnline(target);
              routedAgentId = (await this.resolveDeliverableTarget(target)).agentId;
            }
          } catch (err) {
            // Client-session replies must never be stored for an offline/unknown
            // target only to discover later that nothing drained the mailbox.
            if (agentId.startsWith("client-")) throw err;
          }

          const replyResult = await this.conversationService.replyAndAcknowledge({
            agentId: routedAgentId,
            conversationId,
            replyTo,
            taskId,
            kind: "chat",
            message,
            meta: skillId ? { skillId } : undefined,
            requiresAck: true,
            expectsResponse: false,
            acknowledgementState: "answered",
            acknowledgementDetail: `Reply sent from ${this.clientProfile.id} session`,
          });

          const resolvedAgentId =
            replyResult.reply.message.toAgentId ??
            agentId ??
            replyResult.reply.resolvedContext?.toAgentId;

          if (!resolvedAgentId) {
            return {
              content: [{
                type: "text" as const,
                text: "reply needs agentId, conversationId, and replyTo — use the replyWith field from channel_inbox.",
              }],
              isError: true,
            };
          }

          let recipientName = resolvedAgentId;
          try {
            const entry = await this.resolveAgent(resolvedAgentId);
            recipientName = `${entry.name} (${entry.clientInfo?.clientName ?? resolvedAgentId})`;
          } catch { /* resolveAgent is best-effort */ }

          const channelMessage = replyResult.reply.message;
          return {
            content: [{
              type: "text" as const,
              text: [
                `Reply sent to: ${recipientName}`,
                `  toAgentId:      ${resolvedAgentId}`,
                `  conversationId: ${channelMessage.conversationId}`,
                `  messageId:      ${channelMessage.messageId}`,
                `  replyTo:        ${replyTo}`,
              ].join("\n"),
            }],
          };
        } catch (err) {
          return {
            content: [{ type: "text" as const, text: `Error: ${err instanceof Error ? err.message : String(err)}` }],
            isError: true,
          };
        }
      }
    );
  }

  // ── Helpers ────────────────────────────────────────────────────────────────

  /** Auto-redirect to a bridge daemon when the user-supplied target is a Codex
   *  inner MCP client.
   *
   *  Why: a Codex session registers TWO entries in the registry —
   *    1. the bridge daemon (`client-codex-bridge-*`),
   *    2. the inner MCP client running inside the agent (`client-codex-mcp-client-*`).
   *
   *  The bridge is the primary delivery path: it injects the content as a new turn
   *  prompt into the CLI, which is the only way Codex will react to the message in
   *  real time. The inner client also stores the message locally so the agent can
   *  poll for it via `channel_inbox(pendingOnly=true)` — see `siblingBridgeAgentIds`
   *  and the `acceptsChannelMessage` profiles for how rewritten `toAgentId`s are
   *  recognized by the inner client.
   *
   *  Antigravity (`agy`) registers no bridge daemon, so it never redirects: it
   *  receives messages via its native Stop/SessionStart hooks plus `channel_inbox`.
   *
   *  Returns the original entry unchanged for Claude Code / Antigravity targets and
   *  for entries that are already a bridge. */
  private async resolveDeliverableTarget(target: RegistryEntry): Promise<RegistryEntry> {
    const clientVersion = target.clientInfo?.clientVersion ?? "";
    const clientName = (target.clientInfo?.clientName ?? "").toLowerCase();
    const isBridge =
      clientVersion === "app-server-bridge" ||
      clientVersion === "acp-bridge" ||
      clientVersion === "opencode-plugin-bridge";
    if (isBridge) return target;

    const isBridgeEntry = (e: RegistryEntry) => {
      const cv = e.clientInfo?.clientVersion ?? "";
      return cv === "app-server-bridge" || cv === "acp-bridge" || cv === "opencode-plugin-bridge";
    };

    // Exact Codex pairing: the bridge and the inner MCP client of the SAME
    // thread share the native session id. Redirect by that id only.
    if (target.session?.id) {
      try {
        const all = await this.registry.listAgents();
        const bridge = all.find(
          (e) =>
            e.entryType === "client" &&
            e.session?.client === target.session?.client &&
            e.session?.id === target.session?.id &&
            isBridgeEntry(e),
        );
        if (bridge) {
          console.error(
            `[MCP] Auto-redirect ${target.agentId.slice(0, 24)} → ${bridge.agentId.slice(0, 24)} ` +
              `(bridge for native session ${target.session.id}) — bridge injects the turn into the CLI.`,
          );
          return bridge;
        }
      } catch {
        // best-effort — fall through to the original target
      }
      return target;
    }

    // Legacy OpenCode inner client (no native session id): keep the existing
    // project pairing. Codex never uses this path.
    const isOpenCode = clientName === "opencode" || clientName.includes("opencode");
    if (!isOpenCode) return target;

    try {
      const all = await this.registry.listAgents();
      const bridge = all.find(
        (e) =>
          e.entryType === "client" &&
          e.projectPath === target.projectPath &&
          e.clientInfo?.clientVersion === "opencode-plugin-bridge",
      );
      if (bridge) {
        console.error(
          `[MCP] Auto-redirect ${target.agentId.slice(0, 24)} (${clientName} inner client) ` +
            `→ ${bridge.agentId.slice(0, 24)} (bridge) — bridge injects the turn into the CLI.`,
        );
        return bridge;
      }
    } catch {
      // best-effort — fall through to the original target
    }
    return target;
  }

  private async resolveAgent(agentId: string): Promise<RegistryEntry> {
    try {
      const entry = await this.registry.getAgent(agentId);
      // If it has a URL (real HTTP server), use it directly
      if (entry.url) return entry;
      // Client sessions are addressed exactly; the "same project, has a URL"
      // shortcut would silently pick a peer from the same directory.
      if (entry.entryType === "client") return entry;
      // No URL — try to find another entry for same project that has a URL
      const all = await this.registry.listAgents();
      const withUrl = all.find((a) => a.url && a.projectPath === entry.projectPath);
      if (withUrl) return withUrl;
      return entry;
    } catch {
      // No project-substring or agentId-prefix fallback: that guessed a peer.
      const all = await this.registry.listAgents();
      const byId = all.find((a) => a.agentId === agentId);
      if (byId) return byId;
      const byName = all.filter((a) => a.name.toLowerCase() === agentId.toLowerCase());
      if (byName.length === 1) return byName[0]!;
      throw new Error(`Agent "${agentId}" not found. Use list_agents to see available agents.`);
    }
  }

  /** True for entries whose client family is addressed by a native session id. */
  private isExactClientEntry(entry: RegistryEntry): boolean {
    try {
      return EXACT_SESSION_CLIENTS.has(
        this.profileResolver.resolve({ clientName: entry.clientInfo?.clientName ?? "" }).id,
      );
    } catch {
      // Unknown foreign peer: not an exact-session family, never Codex by default.
      return false;
    }
  }

  /** Reject a target that is offline or has no bound native session. Called
   *  before a message is stored, so an offline session is a visible error
   *  instead of a reply that waits for a mailbox nobody drains. */
  private assertTargetOnline(entry: RegistryEntry): void {
    if (!entry.healthy || Date.now() - entry.lastHeartbeat > 60_000) {
      throw new Error(
        `Client session ${entry.agentId} is offline. Start or resume that exact session and retry — ` +
          "the message was not queued.",
      );
    }
    if (this.isExactClientEntry(entry) && !entry.session?.id) {
      throw new Error(
        `Client session ${entry.agentId} has no bound native session id, so it is not addressable. ` +
          "Finish the client's launch/integration path (or attach the exact session id) and retry.",
      );
    }
  }

  private async resolveClientSession(params: {
    clientId?: string;
    sessionId?: string;
    project?: string;
    clientType?: string;
    conversationId?: string;
  }): Promise<RegistryEntry> {
    const all = await this.registry.listAgents();
    // Exclude infrastructure entries: dashboard UI and bridge daemons are never valid send targets
    // (bridges are preferred internally via getPriority, but the dashboard should never receive channel messages)
    // Identity is a hard wall, including for an exact id supplied by the
    // caller: a session in another namespace is not a valid target.
    const selfIdentity = this.options.identity ?? "global";
    const clients = all.filter(
      (entry) =>
        entry.entryType === "client" &&
        entry.agentId !== "client-dashboard-ui" &&
        (entry.identity ?? "global") === selfIdentity,
    );

    // 1. Direct clientId lookup — EXACT agentId only. A prefix/name fallback
    //    silently retargeted a dead session to a peer in the same directory.
    if (params.clientId) {
      const entry = clients.find((candidate) => candidate.agentId === params.clientId);
      if (!entry) {
        throw new Error(
          `Client session "${params.clientId}" is offline or unknown. Use list_agents with includeClients=true ` +
            "and pass the exact agentId; no same-directory fallback is used.",
        );
      }
      this.assertTargetOnline(entry);
      return entry;
    }

    // 2. Exact native session id. When a Codex session registers both a bridge
    //    and an inner MCP client, they share the same native id; the bridge
    //    wins because it is the one that injects a turn.
    if (params.sessionId) {
      let matches = clients.filter((entry) => entry.session?.id === params.sessionId);
      if (params.clientType) {
        matches = matches.filter((e) =>
          e.clientInfo?.clientName?.toLowerCase().includes(params.clientType!.toLowerCase()),
        );
      }
      if (matches.length === 0) {
        throw new Error(
          `No live client session is bound to native session "${params.sessionId}". ` +
            "It may have been cleared, forked or closed; it was not stored for replay.",
        );
      }
      if (matches.length > 1) {
        const bridge = matches.find((e) =>
          e.clientInfo?.clientVersion === "app-server-bridge" ||
          e.clientInfo?.clientVersion === "opencode-plugin-bridge",
        );
        if (bridge) matches = [bridge, ...matches.filter((e) => e !== bridge)];
      }
      const chosen = matches[0]!;
      this.assertTargetOnline(chosen);
      return chosen;
    }

    // 3. No clientId/sessionId — try to resolve from an existing conversationId
    if (!params.project && params.conversationId) {
      const messages = this.channelRuntime.listConversationMessages(params.conversationId);
      // Find the other party: a message not from us
      const otherMsg = messages.find((m) => m.fromAgentId !== this.clientAgentId);
      if (otherMsg?.fromAgentId) {
        const match = clients.find((c) => c.agentId === otherMsg.fromAgentId);
        if (match) return match;
      }
      // Or: a message we sent, look at its toAgentId
      const ourMsg = messages.find((m) => m.fromAgentId === this.clientAgentId && m.toAgentId);
      if (ourMsg?.toAgentId) {
        const match = clients.find((c) => c.agentId === ourMsg.toAgentId);
        if (match) return match;
      }
    }

    if (!params.project) {
      throw new Error("Either clientId, sessionId or project is required. Use list_agents with includeClients=true to see available clients.");
    }

    // 4. Project matching is retained only for clients that are not
    //    session-bound. Claude/Codex/OMP MUST be addressed exactly: matching a
    //    directory is how a message ended up in a same-directory peer.
    const project = params.project.toLowerCase();
    const matches = clients.filter(
      (entry) =>
        entry.projectPath.toLowerCase().includes(project) ||
        entry.projectName.toLowerCase().includes(project),
    );

    if (matches.some((entry) => this.isExactClientEntry(entry))) {
      throw new Error(
        `Project "${params.project}" contains a Claude/Codex/OMP session, which must be addressed exactly. ` +
          "Pass clientId or sessionId from list_agents; same-directory resolution is disabled.",
      );
    }

    if (matches.length === 0) {
      throw new Error(
        `No client session found for project "${params.project}". Use list_agents with includeClients=true.`
      );
    }

    let legacyMatches = matches;
    if (params.clientType) {
      const typeFiltered = legacyMatches.filter((e) =>
        e.clientInfo?.clientName?.toLowerCase().includes(params.clientType!.toLowerCase()),
      );
      if (typeFiltered.length > 0) legacyMatches = typeFiltered;
    }

    if (legacyMatches.length > 1) {
      const CLIENT_PRIORITY = ["opencode", "antigravity", "agy", "claude-code", "claude", "codex-cli", "codex"];
      const getPriority = (e: RegistryEntry) => {
        const cv = e.clientInfo?.clientVersion ?? "";
        if (cv === "opencode-plugin-bridge") return -1;
        const name = e.clientInfo?.clientName?.toLowerCase() ?? "";
        const idx = CLIENT_PRIORITY.findIndex((p) => name.includes(p));
        return idx === -1 ? CLIENT_PRIORITY.length : idx;
      };
      legacyMatches = [...legacyMatches].sort((a, b) => getPriority(a) - getPriority(b));
      const chosen = legacyMatches[0]!;
      const all_ids = legacyMatches
        .map((e) => `${e.agentId.slice(0, 16)} (${e.clientInfo?.clientName ?? "unknown"})`)
        .join(", ");
      console.error(
        `[MCP] Multiple legacy clients match "${params.project}": [${all_ids}]. Using: ${chosen.agentId} ` +
          `(${chosen.clientInfo?.clientName}). Use clientId or clientType to be explicit.`,
      );
    }

    const chosen = legacyMatches[0]!;
    this.assertTargetOnline(chosen);
    return chosen;
  }

  private async handleMessageClientSession(params: {
    clientId?: string;
    sessionId?: string;
    project?: string;
    clientType?: string;
    message: string;
    conversationId?: string;
    replyTo?: string;
    taskId?: string;
    expectsResponse?: boolean;
    timeoutMs?: number;
  }): Promise<{ content: Array<{ type: "text"; text: string }>; isError?: boolean }> {
    try {
      await this.refreshHostBindingOnDemand();
      const resolved = await this.resolveClientSession({
        clientId: params.clientId,
        sessionId: params.sessionId,
        project: params.project,
        clientType: params.clientType,
        conversationId: params.conversationId,
      });
      // Codex inner MCP clients can't act on push notifications; transparently
      // route the message through their bridge daemon instead.
      const client = await this.resolveDeliverableTarget(resolved);
      const expectsResponse = params.expectsResponse ?? inferExpectsResponse(params.message);
      const expiresAt = expectsResponse ? Date.now() + (params.timeoutMs ?? 300_000) : undefined;
      // Use a deterministic conversationId so both sides always share the same thread.
      // This lets the recipient reply without needing to look up the conversationId.
      const fromAgentId = this.clientAgentId ?? "mcp-adapter";
      const deterministicConversationId = this.buildDeterministicConversationId(fromAgentId, client.agentId);
      const resolvedConversationId = params.conversationId ?? deterministicConversationId;

      const snapshot = params.replyTo || params.conversationId
        ? (await this.conversationService.replyAndAcknowledge({
            agentId: client.agentId,
            conversationId: resolvedConversationId,
            replyTo: params.replyTo,
            taskId: params.taskId,
            message: params.message,
            kind: "chat",
            requiresAck: true,
            expectsResponse,
            expiresAt,
            meta: {
              targetClientId: client.agentId,
              targetSessionId: client.session?.id,
              targetProject: client.projectPath,
              targetClientName: client.clientInfo?.clientName,
            },
          })).snapshot
        : await this.conversationService.startConversation({
            toAgentId: client.agentId,
            taskId: params.taskId,
            message: params.message,
            kind: "chat",
            expectsResponse,
            requiresAck: true,
            expiresAt,
            conversationId: resolvedConversationId,
            meta: {
              targetClientId: client.agentId,
              targetSessionId: client.session?.id,
              targetProject: client.projectPath,
              targetClientName: client.clientInfo?.clientName,
            },
          });
      const channelMessage = snapshot.messages[snapshot.messages.length - 1];

      // Delivery wait strategy is client-specific:
      //
      // • Claude Code / OpenCode, and Codex on the app-server daemon → the reply is
      //   delivered into the session as a new turn. Return fast (≤3s) so the sender
      //   is not blocked, and does not see the reply twice (inline + new turn).
      // • Older Codex / Antigravity → `notifications/message` is only a log line; the
      //   agent does NOT react to it once the tool call has returned. The only way to
      //   surface the reply is in-band while the tool is still running, so we keep
      //   waiting for "answered".
      // An exact-bound target always receives the message as a turn in its live
      // session (or fails visibly), so the sender must not block for an inline
      // reply. Legacy targets keep the old sender-profile approximation.
      const targetIsExact = Boolean(client.session?.id);
      const isPushClient =
        targetIsExact ||
        this.clientProfile.id === "claude" ||
        this.clientProfile.id === "opencode" ||
        (HOST_INBOX_CLIENTS.has(this.clientProfile.id) && parentHostInboxSocket(process.env, this.resolvedProjectPath) !== null) ||
        (this.clientProfile.id === "antigravity" && readAgyConversation(process.ppid) !== undefined) ||
        (this.clientProfile.id === "grok" && isGrokLeader(process.ppid));

      // Phase 1 – always wait briefly for any delivery confirmation
      const deliveryAck = await this.conversationService.waitForAcknowledgement(
        channelMessage.conversationId,
        channelMessage.messageId,
        {
          timeoutMs: 3_000,
          states: ["delivered_to_bridge", "displayed_to_client", "answered", "failed"],
          attemptCount: channelMessage.attemptCount ?? 1,
        },
      );

      // Phase 2 – for non-Claude clients that don't process push notifications, keep
      // waiting for the actual reply so we can return it inline.
      let deliveryState = deliveryAck;
      if (
        !isPushClient &&
        expectsResponse &&
        deliveryAck &&
        deliveryAck !== "answered" &&
        deliveryAck !== "failed"
      ) {
        const replyAck = await this.conversationService.waitForAcknowledgement(
          channelMessage.conversationId,
          channelMessage.messageId,
          {
            timeoutMs: Math.min(params.timeoutMs ?? 120_000, 120_000),
            pollIntervalMs: 500,
            states: ["answered", "failed"],
            attemptCount: channelMessage.attemptCount ?? 1,
          },
        );
        if (replyAck) deliveryState = replyAck;
      }

      // If the agent answered, include the reply text inline
      let replyPreview = "";
      if (deliveryState === "answered") {
        const msgs = this.channelRuntime.listConversationMessages(channelMessage.conversationId);
        const reply = msgs.find((m) => m.replyTo === channelMessage.messageId);
        if (reply) replyPreview = `\n  reply:          ${reply.content.slice(0, 500)}`;
      }

      // Exact-bound sessions have no mailbox. A missing or failed terminal ack
      // is a real error the sender must act on (retarget the live session), not
      // a "check the inbox later" hint.
      const exactAccepted = deliveryState === "displayed_to_client" || deliveryState === "answered";
      const exactDeliveryFailure = targetIsExact && !exactAccepted;
      const statusNote = exactDeliveryFailure
        ? `\n  Note: exact session ${client.session?.id} has no terminal native acceptance ` +
          `(${deliveryState ?? "no confirmation"}). Query message_status({messageId:"${channelMessage.messageId}"}); ` +
          "the message was not queued for replay."
        : deliveryState === "answered"
          ? ""
          : deliveryState === "failed"
            ? "\n  Note: Delivery failed — the target bridge rejected the message."
            : isPushClient && deliveryState
              ? `\n  Note: Message delivered. The reply will arrive in this session as a new message.\n  To check now: call channel_inbox(pendingOnly=true)`
              : deliveryState
                ? `\n  Note: Message delivered but no reply within timeout.\n  Call channel_inbox(pendingOnly=true) to check for the reply.`
                : `\n  Note: No delivery confirmation yet. The target bridge may be offline.\n  To check: call channel_inbox(pendingOnly=true)`;

      return {
        content: [{
          type: "text" as const,
          text: [
            `Channel message sent to ${client.name}`,
            `  toAgentId:      ${client.agentId}`,
            ...(client.session?.id ? [`  sessionId:      ${client.session.id}`] : []),
            `  conversationId: ${channelMessage.conversationId}`,
            `  messageId:      ${channelMessage.messageId}`,
            `  deliveryState:  ${deliveryState ?? "pending"}`,
          ].join("\n") + replyPreview + statusNote,
        }],
        ...(exactDeliveryFailure ? { isError: true } : {}),
      };
    } catch (err) {
      return {
        content: [{ type: "text" as const, text: `Error: ${err instanceof Error ? err.message : String(err)}` }],
        isError: true,
      };
    }
  }

  // ── HTTP transport ─────────────────────────────────────────────────────────

  private async startHttpTransport(port: number): Promise<void> {
    const { default: express } = await import("express");
    const { SSEServerTransport } = await import("@modelcontextprotocol/sdk/server/sse.js");

    const app = express();
    app.use(express.json());

    let transport: InstanceType<typeof SSEServerTransport> | null = null;

    app.get("/mcp", async (_req, res) => {
      transport = new SSEServerTransport("/mcp/message", res);
      await this.connect(transport);
    });

    app.post("/mcp/message", async (req, res) => {
      if (!transport) { res.status(400).json({ error: "No SSE connection" }); return; }
      await transport.handlePostMessage(req, res);
    });

    app.get("/", (_req, res) => {
      res.json({
        server: "open-agent-bridge MCP",
        endpoints: { sse: "/mcp", message: "/mcp/message" },
      });
    });

    const started = Promise.withResolvers<void>();
    this.httpListener = app.listen(port, "localhost", () => {
      console.error(`[MCP] HTTP server at http://localhost:${port}/mcp`);
      started.resolve();
    });
    await started.promise;
  }
}
