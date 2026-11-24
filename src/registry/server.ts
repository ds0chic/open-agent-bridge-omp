// Registry HTTP server — central discovery service on :4999
import { createServer } from "node:http";
import { existsSync } from "node:fs";
import { fileURLToPath } from "node:url";
import express from "express";
import { WebSocketServer, WebSocket } from "ws";
import { AgentStore } from "./store.js";
import { RegistryEventBus } from "./events.js";
import { ChannelStore, defaultDbPath } from "./channel-store.js";
import { ClientSessionStore } from "./client-session-store.js";
import { classifyMessageStatus } from "../client/message-status.js";
import type { RegistryEvent } from "./events.js";
import type {
  AgentRegistration,
  AgentListFilter,
  AgentMessage,
  ChannelAck,
  ChannelMessage,
} from "../types/messages.js";

const REGISTRY_PORT = 4999;
const HEALTH_CHECK_INTERVAL_MS = 60_000;
const ACK_SWEEP_INTERVAL_MS = 60_000;
const CONVERSATION_CLEANUP_INTERVAL_MS = 60 * 60_000; // hourly
const CONVERSATION_RETENTION_MS = 30 * 24 * 60 * 60_000; // 30 days
// Resolved (answered/failed) threads are pruned aggressively so a burst of
// handled traffic never buries or stalls fresh messages in any inbox.
const TERMINAL_SWEEP_INTERVAL_MS = 5 * 60_000; // every 5 min
const TERMINAL_RETENTION_MS = 60 * 60_000; // keep resolved threads 60 min

// Resolve the built dashboard. In a production/global install it ships next to
// the compiled server at dist/dashboard (`build:all` copies it there). In dev
// (tsx from src/) it lives at <repo>/dashboard/dist. Prefer the shipped copy and
// fall back to the dev path so both `node dist/...` and `pnpm dev` serve assets.
// fileURLToPath (not URL.pathname): pathname leaves spaces percent-encoded
// ("10.%20PERSONAL"), so existsSync fails on any repo path containing a space.
const dashboardDir =
  [
    new URL("../dashboard", import.meta.url), // dist/registry -> dist/dashboard (shipped)
    new URL("../../dashboard/dist", import.meta.url), // src/registry -> <repo>/dashboard/dist (dev)
  ]
    .map((u) => fileURLToPath(u))
    .find((p) => existsSync(p)) ?? fileURLToPath(new URL("../dashboard", import.meta.url));

export class RegistryServer {
  private eventBus = new RegistryEventBus();
  private store = new AgentStore(this.eventBus);
  private channelStore: ChannelStore;
  private clientSessions: ClientSessionStore;
  private app = express();
  private httpServer: ReturnType<typeof createServer> | null = null;
  private healthCheckTimer: NodeJS.Timeout | null = null;
  private ackSweepTimer: NodeJS.Timeout | null = null;
  private conversationCleanupTimer: NodeJS.Timeout | null = null;
  private terminalSweepTimer: NodeJS.Timeout | null = null;
  private wsClients = new Set<WebSocket>();
  private agentWsMap = new Map<string, WebSocket>();
  private wss: WebSocketServer | null = null;
  private wsPingInterval: NodeJS.Timeout | null = null;

  constructor(private readonly port = REGISTRY_PORT, dbPath = defaultDbPath()) {
    this.channelStore = new ChannelStore(dbPath);
    this.clientSessions = new ClientSessionStore(dbPath);
    this.setupRoutes();
  }

  /**
   * Attach persisted name/remarks to a native session registration. A resumed
   * session (same host id) gets its metadata back; a new/forked/cleared session
   * (different id) does not inherit it. Explicit fields from the host win and
   * are persisted.
   */
  private enrichRegistration(registration: AgentRegistration): AgentRegistration {
    const session = registration.session;
    if (!session?.id) return registration;
    const identity = registration.identity ?? "global";
    const persisted = this.clientSessions.get(session.client, session.id, identity);
    const merged = {
      ...session,
      ...(session.name === undefined && persisted?.name !== undefined ? { name: persisted.name } : {}),
      ...(session.remarks === undefined && persisted?.remarks !== undefined ? { remarks: persisted.remarks } : {}),
    };
    if (session.name !== undefined || session.remarks !== undefined) {
      this.clientSessions.upsert({
        client: session.client,
        sessionId: session.id,
        identity,
        ...(session.name !== undefined ? { name: session.name } : {}),
        ...(session.remarks !== undefined ? { remarks: session.remarks } : {}),
      });
    }
    return { ...registration, session: merged };
  }

  /**
   * Exact-session targets must be verified BEFORE the message row is written.
   * Otherwise an offline/cleared session leaves a "pending" message behind and
   * the sender only discovers the failure by timeout — the mailbox this design
   * removes. Returns an error string when the target cannot receive.
   */
  private offlineTargetError(toAgentId: string | undefined): string | null {
    if (!toAgentId) return null;
    const target = this.store.get(toAgentId);
    if (!target) {
      return toAgentId.startsWith("client-")
        ? `Client session ${toAgentId} is offline (not registered); the message was not stored.`
        : null;
    }
    if (target.entryType !== "client") return null;
    if (!target.healthy || Date.now() - target.lastHeartbeat > 60_000) {
      return `Client session ${toAgentId} is offline; the message was not stored or replayed.`;
    }
    const clientName = target.clientInfo?.clientName ?? "";
    const exactFamily = /claude|codex/i.test(clientName) || /(^|-)omp/i.test(clientName);
    if (exactFamily && (!target.session?.id || target.sessionStatus === "unbound")) {
      return `Client session ${toAgentId} has no bound native session id; it is not addressable and the message was not stored.`;
    }
    const mappedWs = this.agentWsMap.get(toAgentId);
    if (exactFamily && (!mappedWs || mappedWs.readyState !== WebSocket.OPEN)) {
      // The row is re-registering after a registry restart but its WS has not
      // identified yet. Returning 409 makes the sender retry instead of
      // waiting for an ack that cannot arrive.
      return `Client session ${toAgentId} is not connected to this registry yet (reconnecting); the message was not stored.`;
    }
    return null;
  }

  /**
   * Reject a manual resend that would duplicate a confirmed delivery or land on
   * a different native session than the original. Returns a human reason.
   */
  /** Liveness half of the resend predicate, shared by the status route and retry. */
  private messageTargetLiveness(message: ChannelMessage): { live: boolean; reason?: string } {
    const toAgentId = message.toAgentId;
    if (!toAgentId) return { live: false, reason: "Broadcast message has no single target." };
    const target = this.store.get(toAgentId);
    if (!target) return { live: false, reason: `Original target ${toAgentId} is offline.` };
    if (target.entryType !== "client") return { live: true };
    if (!target.healthy || Date.now() - target.lastHeartbeat > 60_000) {
      return { live: false, reason: `Original target ${toAgentId} is offline.` };
    }
    if (target.sessionStatus === "unbound" || !target.session?.id) {
      return { live: false, reason: `Original target ${toAgentId} has no bound native session id.` };
    }
    const originalSessionId =
      typeof message.meta?.targetSessionId === "string" ? message.meta.targetSessionId : undefined;
    if (originalSessionId && originalSessionId !== target.session.id) {
      return {
        live: false,
        reason:
          `Original target session ${originalSessionId} is not live (now ${target.session.id}); ` +
          "a different session or same-directory peer is never substituted.",
      };
    }
    const mapped = this.agentWsMap.get(toAgentId);
    if (!mapped || mapped.readyState !== WebSocket.OPEN) {
      return { live: false, reason: `Original target ${toAgentId} is not connected to this registry.` };
    }
    return { live: true };
  }

  private retryRejection(conversationId: string, messageId: string): string | null {
    const snapshot = this.channelStore.getConversation(conversationId);
    const message = snapshot?.messages.find((candidate) => candidate.messageId === messageId);
    if (!snapshot || !message) return "Message not found";
    const liveness = this.messageTargetLiveness(message);
    const status = classifyMessageStatus(snapshot, message, {
      targetLive: liveness.live,
      targetReason: liveness.reason,
    });
    if (status.state === "delivered") {
      return "Message was already delivered; not resent to avoid duplicate injection.";
    }
    if (!status.resendable) {
      return `${status.resendBlockReason ?? "Message is not resendable."} Not resent.`;
    }
    return null;
  }

  private setupRoutes(): void {
    this.app.use(express.json());

    // CORS headers for browser access
    this.app.use((_req, res, next) => {
      res.setHeader("Access-Control-Allow-Origin", "*");
      res.setHeader("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS");
      res.setHeader("Access-Control-Allow-Headers", "Content-Type");
      next();
    });

    // Handle preflight (Express 5 requires named wildcard)
    this.app.options("/{*path}", (_req, res) => {
      res.sendStatus(204);
    });

    // Dashboard static files
    if (existsSync(dashboardDir)) {
      this.app.use("/dashboard", express.static(dashboardDir));
    } else {
      this.app.get("/dashboard", (_req, res) => {
        res.status(503).send(
          "Dashboard not built. Run: pnpm run build:dashboard"
        );
      });
    }

    // Register an agent
    this.app.post("/agents", (req, res) => {
      const registration = this.enrichRegistration(req.body as AgentRegistration);
      const entry = this.store.register(registration);
      res.status(201).json(entry);
    });

    // Persist human-facing metadata against a native session identity. This is
    // the only writer for names/remarks, and it never accepts transport data.
    this.app.post("/sessions/metadata", (req, res) => {
      const body = req.body as {
        client?: string;
        sessionId?: string;
        identity?: string;
        name?: string;
        remarks?: string;
      };
      if (!body.client || !body.sessionId) {
        res.status(400).json({ error: "client and sessionId are required" });
        return;
      }
      const persisted = this.clientSessions.upsert({
        client: body.client,
        sessionId: body.sessionId,
        identity: body.identity ?? "global",
        ...(body.name !== undefined ? { name: body.name } : {}),
        ...(body.remarks !== undefined ? { remarks: body.remarks } : {}),
      });
      const updated = this.store.updateSessionMetadata(
        persisted.client,
        persisted.sessionId,
        persisted.identity,
        { ...(body.name !== undefined ? { name: body.name } : {}), ...(body.remarks !== undefined ? { remarks: body.remarks } : {}) },
      );
      res.json({ ...persisted, entriesUpdated: updated });
    });

    // Deregister an agent
    this.app.delete("/agents/:id", (req, res) => {
      const removed = this.store.deregister(req.params.id);
      res.json({ removed });
    });

    // Heartbeat
    this.app.post("/agents/:id/heartbeat", (req, res) => {
      const updated = this.store.heartbeat(req.params.id);
      if (!updated) {
        res.status(404).json({ error: "Agent not found" });
        return;
      }
      res.json({ ok: true, timestamp: Date.now() });
    });

    // List agents (with optional filters)
    this.app.get("/agents", (req, res) => {
      const filter: AgentListFilter = {
        skill: req.query.skill as string | undefined,
        project: req.query.project as string | undefined,
        healthy: req.query.healthy === "true" ? true : req.query.healthy === "false" ? false : undefined,
        entryType: req.query.entryType as "agent" | "client" | undefined,
        identity: req.query.identity as string | undefined,
      };
      const { healthy, ...rest } = filter;
      let rows = this.store.list(rest).map((entry) => {
        // A client is the MCP adapter itself: without an identified socket it can
        // receive nothing, so an HTTP registration or heartbeat must not keep it
        // healthy after the socket is gone.
        const wsConnected = this.agentWsMap.get(entry.agentId)?.readyState === WebSocket.OPEN;
        const live = entry.entryType === "client" ? entry.healthy && wsConnected : entry.healthy;
        return { ...entry, healthy: live, wsConnected };
      });
      if (healthy !== undefined) rows = rows.filter((row) => row.healthy === healthy);
      res.json(rows);
    });

    // Get specific agent
    this.app.get("/agents/:id", (req, res) => {
      const entry = this.store.get(req.params.id);
      if (!entry) {
        res.status(404).json({ error: "Agent not found" });
        return;
      }
      const wsConnected = this.agentWsMap.get(entry.agentId)?.readyState === WebSocket.OPEN;
      const healthy = entry.entryType === "client" ? entry.healthy && wsConnected : entry.healthy;
      res.json({ ...entry, healthy, wsConnected });
    });

    // Registry health
    this.app.get("/health", (_req, res) => {
      res.json({
        status: "ok",
        agents: this.store.count(),
        wsConnections: this.agentWsMap.size,
        wsDashboardClients: this.wsClients.size,
        timestamp: new Date().toISOString(),
      });
    });

    // AG-UI SSE proxy — forward streaming from dashboard → agent
    // Avoids cross-origin fetch issues; dashboard uses /agents/:id/ag-ui (same-origin via proxy)
    this.app.post("/agents/:id/ag-ui", async (req, res) => {
      const entry = this.store.get(req.params.id);
      if (!entry || !entry.url) {
        res.status(404).json({ error: "Agent not found or has no URL" });
        return;
      }

      res.setHeader("Content-Type", "text/event-stream");
      res.setHeader("Cache-Control", "no-cache");
      res.setHeader("Connection", "keep-alive");
      res.setHeader("Access-Control-Allow-Origin", "*");
      res.flushHeaders();

      let reader: ReadableStreamDefaultReader<Uint8Array> | null = null;
      req.on("close", () => { reader?.cancel(); });

      try {
        const upstream = await fetch(`${entry.url}/ag-ui`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(req.body),
        });

        if (!upstream.ok || !upstream.body) {
          res.write(`data: ${JSON.stringify({ type: "RUN_ERROR", message: `Agent HTTP ${upstream.status}` })}\n\n`);
          res.end();
          return;
        }

        reader = upstream.body.getReader();
        while (true) {
          const { done, value } = await reader.read();
          if (done || !res.writable) break;
          res.write(value);
        }
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        res.write(`data: ${JSON.stringify({ type: "RUN_ERROR", message: msg })}\n\n`);
      }
      res.end();
    });

    // Task lifecycle events from agents
    this.app.post("/events", (req, res) => {
      const { agentId, agentName, taskId, state, skillId, timestamp, payload, clientId, clientName } = req.body as {
        agentId: string;
        agentName: string;
        taskId: string;
        state: string;
        skillId?: string;
        timestamp: string;
        payload?: unknown;
        clientId?: string;
        clientName?: string;
      };

      const event: RegistryEvent = {
        type: "task.update",
        timestamp: timestamp ?? new Date().toISOString(),
        data: { agentId, agentName, taskId, state, skillId, timestamp, payload, clientId, clientName },
      };

      this.eventBus.broadcast(event);
      res.json({ ok: true });
    });

    // Push a notification to the Claude terminal via claude/channel
    this.app.post("/notify-claude", (req, res) => {
      const { agentId, agentName, toAgentId, content, meta, conversationId, messageId, replyTo, taskId, requiresAck, expectsResponse, expiresAt } = req.body as {
        agentId?: string;
        agentName?: string;
        toAgentId?: string;
        content: string;
        meta?: Record<string, unknown>;
        conversationId?: string;
        messageId?: string;
        replyTo?: string;
        taskId?: string;
        requiresAck?: boolean;
        expectsResponse?: boolean;
        expiresAt?: number;
      };

      if (!content) {
        res.status(400).json({ error: "content is required" });
        return;
      }

      const offline = this.offlineTargetError(toAgentId);
      if (offline) {
        res.status(409).json({ error: offline });
        return;
      }

      const { message, created } = this.channelStore.createMessage({
        conversationId,
        messageId,
        replyTo,
        fromAgentId: agentId ?? "unknown",
        fromAgentName: agentName,
        taskId,
        toAgentId: toAgentId ?? "claude",
        kind: "chat",
        content,
        meta,
        expiresAt,
        requiresAck,
        expectsResponse,
      });

      // Idempotency: if a duplicate `messageId` was posted (e.g. client retried due
      // to a transient network error), the store returns the original row and we
      // suppress the rebroadcast so receivers don't see it twice.
      if (created) {
        this.eventBus.broadcast({
          type: "channel.message",
          timestamp: new Date().toISOString(),
          data: message,
        });

        // Backward-compatible event for older listeners
        this.eventBus.broadcast({
          type: "claude.notify",
          timestamp: new Date().toISOString(),
          data: { agentId, agentName, content, meta, conversationId: message.conversationId, messageId: message.messageId },
        });

        // Targeted delivery: if message has a specific recipient, send directly to their WS.
        // sendToAgent evicts the agentWsMap entry if the socket has died since the
        // last keepalive cycle.
        if (message.toAgentId) {
          this.sendToAgent(message.toAgentId, {
            type: "channel.message",
            timestamp: new Date().toISOString(),
            data: message,
          });
        }
      }

      res.json({ ok: true, conversationId: message.conversationId, messageId: message.messageId, deduplicated: !created });
    });

    this.app.post("/channel/messages", (req, res) => {
      const body = req.body as Partial<ChannelMessage>;

      if (!body.content || !body.fromAgentId || !body.kind) {
        res.status(400).json({ error: "fromAgentId, kind and content are required" });
        return;
      }

      const offline = this.offlineTargetError(body.toAgentId);
      if (offline) {
        res.status(409).json({ error: offline });
        return;
      }

      const revived = body.conversationId
        ? this.channelStore.reviveConversation(body.conversationId)
        : false;
      const { message, created } = this.channelStore.createMessage({
        conversationId: body.conversationId,
        messageId: body.messageId,
        replyTo: body.replyTo,
        fromAgentId: body.fromAgentId,
        fromAgentName: body.fromAgentName,
        toAgentId: body.toAgentId,
        taskId: body.taskId,
        kind: body.kind,
        content: body.content,
        meta: body.meta,
        createdAt: body.createdAt,
        expiresAt: body.expiresAt,
        attemptCount: body.attemptCount,
        requiresAck: body.requiresAck,
        expectsResponse: body.expectsResponse,
        identity: body.identity,
      });

      // Idempotency: if a duplicate `messageId` was posted, suppress all broadcasts.
      // The 200 response below still echoes the canonical persisted message so the
      // caller can treat the retry as success.
      if (created) {
        // Send revive BEFORE the message so receiving clients clear deletedConversationIds
        // before trackMessage() runs — otherwise the message would be silently dropped.
        if (revived) {
          this.eventBus.broadcast({
            type: "channel.conversation.revived",
            timestamp: new Date().toISOString(),
            data: { conversationId: message.conversationId },
          });
        }

        this.eventBus.broadcast({
          type: "channel.message",
          timestamp: new Date().toISOString(),
          data: message,
        });

        // Targeted delivery via sendToAgent (auto-evicts dead WS).
        if (message.toAgentId) {
          this.sendToAgent(message.toAgentId, {
            type: "channel.message",
            timestamp: new Date().toISOString(),
            data: message,
          });
        }
      }

      res.status(created ? 201 : 200).json({ ...message, deduplicated: !created });
    });

    this.app.post("/channel/acks", (req, res) => {
      const body = req.body as ChannelAck;
      if (!body.conversationId || !body.messageId || !body.state || !body.actorId || !body.actorType) {
        res.status(400).json({ error: "conversationId, messageId, state, actorId and actorType are required" });
        return;
      }

      const { ack, created } = this.channelStore.addAck({
        ...body,
        timestamp: body.timestamp ?? Date.now(),
      });

      if (created) {
        this.eventBus.broadcast({
          type: "channel.ack",
          timestamp: new Date().toISOString(),
          data: ack,
        });
      }

      res.status(created ? 201 : 200).json(ack);
    });

    this.app.get("/channel/conversations/:id", (req, res) => {
      const snapshot = this.channelStore.getConversation(req.params.id);
      if (!snapshot) {
        res.status(404).json({ error: "Conversation not found" });
        return;
      }
      res.json(snapshot);
    });

    // Id-only lookup by message primary key: reaches any retained message, not
    // just the newest conversations. Suppressed conversations 404 like :id.
    this.app.get("/channel/messages/:messageId", (req, res) => {
      const snapshot = this.channelStore.getConversationByMessageId(req.params.messageId);
      if (!snapshot) {
        res.status(404).json({ error: "Message not found" });
        return;
      }
      res.json(snapshot);
    });

    // Shared per-message status for panels/tools; same classifier as MCP.
    this.app.get("/channel/messages/:conversationId/:messageId/status", (req, res) => {
      const snapshot = this.channelStore.getConversation(req.params.conversationId);
      const message = snapshot?.messages.find((candidate) => candidate.messageId === req.params.messageId);
      if (!snapshot || !message) {
        res.status(404).json({ error: "Message not found" });
        return;
      }
      const liveness = this.messageTargetLiveness(message);
      res.json(
        classifyMessageStatus(snapshot, message, {
          targetLive: liveness.live,
          targetReason: liveness.reason,
        }),
      );
    });

    this.app.get("/channel/conversations", (req, res) => {
      const pendingOnly = req.query.pending === "true";
      res.json(this.channelStore.listConversations({ pendingOnly }));
    });

    this.app.post("/channel/conversations/:id/suppress", (req, res) => {
      const suppressed = this.channelStore.suppressConversation(req.params.id);
      if (!suppressed) {
        res.status(404).json({ error: "Conversation not found" });
        return;
      }

      this.eventBus.broadcast({
        type: "channel.conversation.suppressed",
        timestamp: new Date().toISOString(),
        data: { conversationId: req.params.id },
      });

      res.json({ suppressed: true });
    });

    this.app.delete("/channel/conversations/:id/suppress", (req, res) => {
      const revived = this.channelStore.reviveConversation(req.params.id);
      this.eventBus.broadcast({
        type: "channel.conversation.revived",
        timestamp: new Date().toISOString(),
        data: { conversationId: req.params.id },
      });
      res.json({ revived });
    });

    this.app.post("/channel/messages/:conversationId/:messageId/retry", (req, res) => {
      const rejection = this.retryRejection(req.params.conversationId, req.params.messageId);
      if (rejection === "Message not found") {
        res.status(404).json({ error: rejection });
        return;
      }
      if (rejection) {
        res.status(409).json({ error: rejection });
        return;
      }
      const retried = this.channelStore.retryMessage(req.params.conversationId, req.params.messageId);
      if (!retried) {
        res.status(404).json({ error: "Message not found" });
        return;
      }

      this.eventBus.broadcast({
        type: "channel.message",
        timestamp: new Date().toISOString(),
        data: retried,
      });

      const queuedAck = this.channelStore.addAck({
        conversationId: retried.conversationId,
        messageId: retried.messageId,
        state: "queued",
        actorId: "registry",
        actorType: "registry",
        timestamp: Date.now(),
        attemptCount: retried.attemptCount,
        detail: `Retry attempt ${retried.attemptCount ?? 1}`,
      });
      if (queuedAck.created) {
        this.eventBus.broadcast({
          type: "channel.ack",
          timestamp: new Date().toISOString(),
          data: queuedAck.ack,
        });
      }

      // Targeted delivery: if message has a specific recipient, send directly to their WS
      if (retried.toAgentId) {
        this.sendToAgent(retried.toAgentId, {
          type: "channel.message",
          timestamp: new Date().toISOString(),
          data: retried,
        });
      }

      res.json(retried);
    });

    // Send message to a specific agent via registry relay
    this.app.post("/agents/:id/message", (req, res) => {
      const targetId = req.params.id;
      const message = req.body as AgentMessage;

      // Try to find agent by ID or name
      const entry = this.store.get(targetId) ??
        this.store.list().find((a) => a.name.toLowerCase() === targetId.toLowerCase());

      if (!entry) {
        res.status(404).json({ error: "Agent not found" });
        return;
      }

      const resolvedId = entry.agentId;
      const sent = this.sendToAgent(resolvedId, {
        type: "agent.message",
        timestamp: new Date().toISOString(),
        data: message,
      });

      if (sent) {
        // Broadcast to dashboard subscribers too
        this.eventBus.broadcast({
          type: "agent.message",
          timestamp: new Date().toISOString(),
          data: message,
        });
        res.json({ ok: true, delivered: true, via: "websocket" });
      } else {
        // No WS — broadcast event, caller should fallback to HTTP direct
        this.eventBus.broadcast({
          type: "agent.message",
          timestamp: new Date().toISOString(),
          data: message,
        });
        res.json({ ok: true, delivered: false, via: "event-only" });
      }
    });
  }

  async start(): Promise<void> {
    this.httpServer = createServer(this.app);

    // WebSocket server on /ws path
    const wss = new WebSocketServer({ server: this.httpServer, path: "/ws" });
    this.wss = wss;
    // ws re-emits the HTTP server's errors here; unheard, a failed bind would
    // crash the process before the listen() rejection below could report it.
    wss.on("error", (err: NodeJS.ErrnoException) => {
      if (err.code !== "EADDRINUSE") console.error(`[Registry WS] Server error: ${err.message}`);
    });

    // WebSocket keepalive: ping every 15s, terminate if no pong within 15s.
    // Worst-case zombie window is ~30s (one missed cycle + the next), versus
    // ~50s with the previous 25s interval.
    //
    // When we terminate a zombie, we also evict its entry from agentWsMap so
    // targeted delivery doesn't silently write into a dead socket while waiting
    // for the natural `close` event to fire. Without this, every agentWsMap
    // lookup between terminate() and the close handler would race with a
    // half-open socket whose readyState may still report OPEN.
    const wsPingInterval = setInterval(() => {
      for (const client of wss.clients) {
        if ((client as any)._isAlive === false) {
          const agentId = (client as any)._identifiedAgentId as string | undefined;
          if (agentId && this.agentWsMap.get(agentId) === client) {
            this.agentWsMap.delete(agentId);
            console.error(`[Registry] WS keepalive: evicted ${agentId} from routing map (no pong)`);
          }
          client.terminate();
          continue;
        }
        (client as any)._isAlive = false;
        client.ping();
      }
    }, 15_000);
    this.wsPingInterval = wsPingInterval;

    wss.on("close", () => {
      clearInterval(wsPingInterval);
      if (this.wsPingInterval === wsPingInterval) this.wsPingInterval = null;
    });

    wss.on("connection", (ws) => {
      (ws as any)._isAlive = true;
      ws.on("pong", () => { (ws as any)._isAlive = true; });
      this.wsClients.add(ws);
      let identifiedAgentId: string | null = null;

      // Send snapshot of current agents
      ws.send(
        JSON.stringify({ type: "snapshot", agents: this.store.list() })
      );

      // Subscribe to EventBus and forward events
      const onEvent = (event: RegistryEvent) => {
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify(event));
        }
      };
      this.eventBus.on("event", onEvent);

      // Handle incoming messages from agents
      ws.on("message", (raw) => {
        try {
          const msg = JSON.parse(raw.toString());

          // Agent identification — agent sends { type: "identify", agentId: "..." }
          if (msg.type === "identify" && msg.agentId) {
            // Same agent re-identifying on the same socket — just ack, no re-mapping
            if (identifiedAgentId === msg.agentId && this.agentWsMap.get(msg.agentId) === ws) {
              ws.send(JSON.stringify({ type: "identified", agentId: msg.agentId }));
              return;
            }

            if (identifiedAgentId && identifiedAgentId !== msg.agentId) {
              const previousWs = this.agentWsMap.get(identifiedAgentId);
              if (previousWs === ws) {
                this.agentWsMap.delete(identifiedAgentId);
              }
            }

            const existingWs = this.agentWsMap.get(msg.agentId);
            if (existingWs && existingWs !== ws) {
              this.agentWsMap.delete(msg.agentId);
              try {
                existingWs.close(4001, "Superseded by a newer registry connection");
              } catch {
                existingWs.terminate();
              }
            }

            identifiedAgentId = msg.agentId;
            // Stamp the agentId on the WS itself so the keepalive interval
            // (which iterates wss.clients, not agentWsMap) can evict the
            // routing entry in O(1) when a zombie is terminated.
            (ws as any)._identifiedAgentId = msg.agentId;
            this.agentWsMap.set(msg.agentId, ws);
            console.error(`[Registry WS] Agent identified: ${msg.agentId}`);

            // A same-session re-register can evict the old ROW before the new
            // socket identifies; drop its now-orphaned WS mapping too.
            for (const [mappedId, mappedWs] of [...this.agentWsMap]) {
              if (mappedId === msg.agentId) continue;
              if (this.store.get(mappedId)) continue;
              this.agentWsMap.delete(mappedId);
              if (mappedWs === ws) continue;
              try {
                mappedWs.close(4001, "Superseded by a newer registry connection");
              } catch {
                mappedWs.terminate();
              }
            }

            ws.send(JSON.stringify({ type: "identified", agentId: msg.agentId }));
            return;
          }

          // Agent-to-agent message relay
          if (msg.type === "agent.message" && msg.data?.toAgentId) {
            this.sendToAgent(msg.data.toAgentId, msg);
            // Broadcast to dashboard too
            this.eventBus.broadcast({
              type: "agent.message",
              timestamp: new Date().toISOString(),
              data: msg.data,
            });
          }
        } catch {
          // Ignore parse errors from non-JSON messages
        }
      });

      ws.on("close", () => {
        this.wsClients.delete(ws);
        this.eventBus.off("event", onEvent);
        if (identifiedAgentId) {
          const mappedWs = this.agentWsMap.get(identifiedAgentId);
          if (mappedWs === ws) {
            this.agentWsMap.delete(identifiedAgentId);
            const entry = this.store.get(identifiedAgentId);
            if (entry?.entryType === "client") {
              // Client sessions are bound to their CLI process. Remove immediately on WS drop
              // so the dashboard and list_agents never show a zombie entry when the CLI dies.
              this.store.deregister(identifiedAgentId);
            } else {
              // Agents may still serve HTTP after losing their WS — just mark unhealthy so the
              // dashboard reflects the disconnect without waiting 2 minutes for the health check.
              this.store.markUnhealthy(identifiedAgentId);
            }
            console.error(`[Registry WS] Disconnected: ${identifiedAgentId}`);
          }
        }
      });

      ws.on("error", (err) => {
        console.error(`[Registry WS] Error: ${err.message}`);
        this.wsClients.delete(ws);
        this.eventBus.off("event", onEvent);
        if (identifiedAgentId) {
          const mappedWs = this.agentWsMap.get(identifiedAgentId);
          if (mappedWs === ws) {
            this.agentWsMap.delete(identifiedAgentId);
            const entry = this.store.get(identifiedAgentId);
            if (entry?.entryType === "client") {
              this.store.deregister(identifiedAgentId);
            } else {
              this.store.markUnhealthy(identifiedAgentId);
            }
          }
        }
      });
    });

    await new Promise<void>((resolve, reject) => {
      const onError = (err: NodeJS.ErrnoException) => {
        if (err.code === "EADDRINUSE") {
          reject(Object.assign(
            new Error(`Port ${this.port} is already in use — another registry (or process) is bound to it. Stop it, or start on a different port with --port.`),
            { code: "EADDRINUSE" },
          ));
        } else {
          reject(err);
        }
      };
      this.httpServer!.once("error", onError);
      this.httpServer!.listen(this.port, "localhost", () => {
        this.httpServer!.removeListener("error", onError);
        resolve();
      });
    });

    this.healthCheckTimer = setInterval(() => {
      this.store.healthCheck();
    }, HEALTH_CHECK_INTERVAL_MS);

    // Ack sweeper: every minute, mark as `failed` any message that requested a
    // response, has passed its expiresAt deadline, and never reached a terminal
    // ack. This unblocks senders waiting on the conversation state machine and
    // gives the dashboard a definitive end-state instead of a "pending forever".
    this.ackSweepTimer = setInterval(() => this.sweepExpiredAcks(), ACK_SWEEP_INTERVAL_MS);

    // Conversation cleanup: hourly, delete conversations whose last activity is
    // older than the retention window. Bounds SQLite growth on long-running
    // registries without affecting any active conversation.
    this.conversationCleanupTimer = setInterval(
      () => this.sweepStaleConversations(),
      CONVERSATION_CLEANUP_INTERVAL_MS,
    );

    // Terminal sweep: every few minutes, delete answered/failed threads older
    // than the short terminal-retention window so resolved traffic can't
    // saturate inboxes or slow the per-call conversation scan.
    this.terminalSweepTimer = setInterval(
      () => this.sweepTerminalConversations(),
      TERMINAL_SWEEP_INTERVAL_MS,
    );

    console.error(`[Registry] Listening on http://localhost:${this.port}`);
    console.error(`[Registry] Dashboard: http://localhost:${this.port}/dashboard`);
  }

  /** Send a payload directly to the WS mapped for `agentId`. Returns false and
   *  evicts the entry from `agentWsMap` if the socket is missing, not OPEN, or
   *  the synchronous send throws. The keepalive interval still catches zombies
   *  whose readyState wrongly reports OPEN within ~30 s, but this helper covers
   *  the cases visible at send time without waiting for the next ping cycle. */
  private sendToAgent(agentId: string, payload: unknown): boolean {
    const ws = this.agentWsMap.get(agentId);
    if (!ws) return false;
    if (ws.readyState !== WebSocket.OPEN) {
      this.agentWsMap.delete(agentId);
      return false;
    }
    try {
      ws.send(JSON.stringify(payload));
      return true;
    } catch (err) {
      this.agentWsMap.delete(agentId);
      console.error(`[Registry] sendToAgent(${agentId}) failed, evicted: ${err instanceof Error ? err.message : err}`);
      return false;
    }
  }

  private sweepStaleConversations(): void {
    try {
      const cutoff = Date.now() - CONVERSATION_RETENTION_MS;
      const removed = this.channelStore.deleteConversationsOlderThan(cutoff);
      if (removed > 0) {
        console.error(`[Registry] Cleanup removed ${removed} stale conversation(s) older than ${CONVERSATION_RETENTION_MS / (24 * 60 * 60_000)} day(s)`);
      }
    } catch (err: unknown) {
      console.error("[Registry] Conversation cleanup failed:", err instanceof Error ? err.message : err);
    }
  }

  private sweepTerminalConversations(): void {
    try {
      const cutoff = Date.now() - TERMINAL_RETENTION_MS;
      const removed = this.channelStore.deleteTerminalConversationsOlderThan(cutoff);
      if (removed > 0) {
        console.error(`[Registry] Terminal sweep removed ${removed} resolved conversation(s) older than ${TERMINAL_RETENTION_MS / 60_000} min`);
      }
    } catch (err: unknown) {
      console.error("[Registry] Terminal sweep failed:", err instanceof Error ? err.message : err);
    }
  }

  private sweepExpiredAcks(): void {
    try {
      const expired = this.channelStore.findExpiredAwaitingReply(Date.now());
      if (expired.length === 0) return;
      for (const message of expired) {
        const { ack, created } = this.channelStore.addAck({
          conversationId: message.conversationId,
          messageId: message.messageId,
          state: "failed",
          actorId: "registry",
          actorType: "registry",
          timestamp: Date.now(),
          attemptCount: message.attemptCount ?? 1,
          detail: "Expired without reply (registry sweeper)",
        });
        if (!created) continue;
        this.eventBus.broadcast({
          type: "channel.ack",
          timestamp: new Date().toISOString(),
          data: ack,
        });
      }
      console.error(`[Registry] Ack sweeper marked ${expired.length} expired message(s) as failed`);
    } catch (err: unknown) {
      console.error("[Registry] Ack sweeper failed:", err instanceof Error ? err.message : err);
    }
  }

  async stop(): Promise<void> {
    if (this.healthCheckTimer) {
      clearInterval(this.healthCheckTimer);
    }
    if (this.ackSweepTimer) {
      clearInterval(this.ackSweepTimer);
    }
    if (this.conversationCleanupTimer) {
      clearInterval(this.conversationCleanupTimer);
    }
    if (this.terminalSweepTimer) {
      clearInterval(this.terminalSweepTimer);
    }

    if (this.wsPingInterval) {
      clearInterval(this.wsPingInterval);
      this.wsPingInterval = null;
    }

    // Close all WS clients
    for (const ws of this.wsClients) {
      ws.terminate();
    }
    this.wsClients.clear();

    if (this.wss) {
      const wss = this.wss;
      this.wss = null;
      const waiter = Promise.withResolvers<void>();
      try {
        wss.close(() => waiter.resolve());
      } catch {
        waiter.resolve();
      }
      await waiter.promise;
    }

    if (this.httpServer?.listening) {
      await new Promise<void>((resolve, reject) => {
        this.httpServer?.close((err) => (err ? reject(err) : resolve()));
      });
    }
    this.channelStore.close();
    this.clientSessions.close();
  }
}
