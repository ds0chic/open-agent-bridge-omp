// Custom extension types for local agent registry and communication
import type { AgentCard } from "./a2a.js";

export interface AgentRegistration {
  agentId: string;
  name: string;
  url: string;
  wsUrl: string;
  port: number;
  projectPath: string;
  projectName: string;
  projectType: string;
  card: AgentCard;
  registeredAt: number;
  entryType?: "agent" | "client";
  /** Channel namespace this session belongs to. Sessions only see messages and
   *  peers sharing the same identity. Defaults to "global" when omitted. */
  identity?: string;
  clientInfo?: {
    clientName: string;
    clientVersion: string;
  };
  /** Exact native session this entry addresses, when the client exposes one.
   *  `id` is host-assigned (Claude session uuid, Codex thread id, OMP session
   *  id) and is never synthesized from the project, a PID, or a timestamp.
   *  Name/remarks persist across resume under the same native id. */
  session?: {
    client: string;
    id: string;
    name?: string;
    remarks?: string;
    /** Public transport description only — never a token or credential. */
    transport?: { kind: "socket" | "ws" | "stdio"; endpoint?: string };
  };
  /** Set when an exact-session client registered without a host id. Such a row
   *  is visible but not addressable, and must not evict another unbound row. */
  sessionStatus?: "unbound";
  /** OS process id of the registering client/agent. Stamped automatically at
   *  registration. Lets `oab prune` verify the owning process is still alive
   *  (same host) and reap zombie entries left by leaked/orphaned sessions. */
  pid?: number;
  /** Hostname of the machine the registering process runs on. `oab prune` only
   *  acts on processes it can verify locally, i.e. entries whose host matches. */
  host?: string;
}

export interface AgentHeartbeat {
  agentId: string;
  timestamp: number;
  status: "alive" | "shutting-down";
}

export interface RegistryEntry extends AgentRegistration {
  lastHeartbeat: number;
  healthy: boolean;
  /** Ephemeral, `/agents` list only: the registry currently has an OPEN
   *  identified socket for this agent. Not persisted. */
  wsConnected?: boolean;
}

export interface AgentListFilter {
  skill?: string;
  /** Channel namespace; when set, only entries with this identity are returned. */
  identity?: string;
  project?: string;
  healthy?: boolean;
  entryType?: "agent" | "client";
}

export interface AgentMessage {
  fromAgentId: string;
  toAgentId: string;
  taskId?: string;
  type: "task.request" | "task.response" | "notification";
  payload: unknown;
  timestamp: number;
}

export type ChannelMessageKind =
  | "chat"
  | "task_request"
  | "task_result"
  | "ack"
  | "error"
  | "presence";

export type ChannelDeliveryState =
  | "queued"
  | "delivered_to_bridge"
  | "displayed_to_client"
  | "answered"
  | "failed";

export interface ChannelMessage {
  conversationId: string;
  messageId: string;
  replyTo?: string;
  fromAgentId: string;
  fromAgentName?: string;
  toAgentId?: string;
  taskId?: string;
  kind: ChannelMessageKind;
  content: string;
  meta?: Record<string, unknown>;
  createdAt: number;
  expiresAt?: number;
  attemptCount?: number;
  requiresAck?: boolean;
  expectsResponse?: boolean;
  /** Channel namespace. Only sessions with a matching identity see this message.
   *  Defaults to "global" when omitted. */
  identity?: string;
}

export interface ChannelAck {
  conversationId: string;
  messageId: string;
  state: ChannelDeliveryState;
  actorId: string;
  actorType: "registry" | "bridge" | "client" | "agent";
  timestamp: number;
  detail?: string;
  /** Which send attempt this ack belongs to (1 = first send, >1 = manual resend). */
  attemptCount?: number;
}

export interface ChannelConversationSnapshot {
  conversationId: string;
  messages: ChannelMessage[];
  acknowledgements: ChannelAck[];
}

export interface ChannelConversationListEntry {
  conversationId: string;
  lastMessage: ChannelMessage;
  pendingReply: boolean;
  expired: boolean;
  lastAckState?: ChannelDeliveryState;
  pendingCount?: number;
  pendingMessageIds?: string[];
  status?: "pending" | "expired" | "answered" | "failed" | "active";
}
