// Client for querying the local registry
import type {
  RegistryEntry,
  AgentListFilter,
  ChannelConversationSnapshot,
  ChannelConversationListEntry,
  ChannelMessage,
} from "../types/messages.js";

const DEFAULT_REGISTRY_URL = "http://localhost:4999";

export class RegistryClient {
  constructor(private readonly registryUrl = DEFAULT_REGISTRY_URL) {}

  async listAgents(filter?: AgentListFilter): Promise<RegistryEntry[]> {
    const params = new URLSearchParams();
    if (filter?.skill) params.set("skill", filter.skill);
    if (filter?.project) params.set("project", filter.project);
    if (filter?.healthy !== undefined) params.set("healthy", String(filter.healthy));
    if (filter?.identity) params.set("identity", filter.identity);
    if (filter?.entryType) params.set("entryType", filter.entryType);

    const url = `${this.registryUrl}/agents${params.size > 0 ? `?${params}` : ""}`;
    const res = await fetch(url);
    if (!res.ok) throw new Error(`Registry error: ${res.status}`);
    return res.json() as Promise<RegistryEntry[]>;
  }

  async getAgent(agentId: string): Promise<RegistryEntry> {
    const res = await fetch(`${this.registryUrl}/agents/${agentId}`);
    if (!res.ok) throw new Error(`Agent not found: ${agentId}`);
    return res.json() as Promise<RegistryEntry>;
  }

  async deregister(agentId: string): Promise<boolean> {
    const res = await fetch(`${this.registryUrl}/agents/${encodeURIComponent(agentId)}`, {
      method: "DELETE",
    });
    if (!res.ok) throw new Error(`Registry error: ${res.status}`);
    const body = await res.json() as { removed: boolean };
    return body.removed;
  }

  async findAgentByProject(projectPath: string): Promise<RegistryEntry | undefined> {
    const agents = await this.listAgents({ project: projectPath });
    return agents.find((a) => a.projectPath === projectPath) ?? agents[0];
  }

  async findClientSession(params: { clientId?: string; project?: string }): Promise<RegistryEntry | undefined> {
    const agents = await this.listAgents();
    const clients = agents.filter((entry) => entry.entryType === "client");

    if (params.clientId) {
      const clientId = params.clientId;
      return clients.find((entry) => entry.agentId === clientId || entry.agentId.startsWith(clientId));
    }

    if (params.project) {
      const project = params.project.toLowerCase();
      return clients.find((entry) =>
        entry.projectPath.toLowerCase().includes(project) ||
        entry.projectName.toLowerCase().includes(project)
      );
    }

    return undefined;
  }

  async findClaudeClient(params: { clientId?: string; project?: string }): Promise<RegistryEntry | undefined> {
    return this.findClientSession(params);
  }

  /** Persist a human name/remarks against a native session identity. */
  async setSessionMetadata(params: {
    client: string;
    sessionId: string;
    identity?: string;
    name?: string;
    remarks?: string;
  }): Promise<{ entriesUpdated: number }> {
    const res = await fetch(`${this.registryUrl}/sessions/metadata`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(params),
    });
    if (!res.ok) throw new Error(`Registry error: ${res.status}`);
    return res.json() as Promise<{ entriesUpdated: number }>;
  }

  /** Manual resend of one existing message. The registry validates that the
   *  original exact target is still live and the same native session, and that
   *  no confirmed delivery exists. It never reroutes. */
  async retryChannelMessage(
    conversationId: string,
    messageId: string,
  ): Promise<{ ok: true; message: ChannelMessage } | { ok: false; error: string }> {
    const res = await fetch(
      `${this.registryUrl}/channel/messages/${encodeURIComponent(conversationId)}/${encodeURIComponent(messageId)}/retry`,
      { method: "POST" },
    );
    if (res.ok) {
      return { ok: true, message: (await res.json()) as ChannelMessage };
    }
    let error = `Registry error: ${res.status}`;
    try {
      const body = (await res.json()) as { error?: unknown };
      if (typeof body.error === "string") error = body.error;
    } catch {
      // non-JSON
    }
    return { ok: false, error };
  }

  async health(): Promise<{ status: string; agents: number }> {
    // A socket that accepts but never answers must not hang a supervisor's
    // start/reuse decision: a non-registry listener would otherwise block
    // `registry start` and every health poll forever.
    const res = await fetch(`${this.registryUrl}/health`, { signal: AbortSignal.timeout(2_000) });
    return res.json() as Promise<{ status: string; agents: number }>;
  }

  async suppressChannelConversation(conversationId: string): Promise<boolean> {
    const res = await fetch(`${this.registryUrl}/channel/conversations/${encodeURIComponent(conversationId)}/suppress`, {
      method: "POST",
    });
    if (!res.ok) throw new Error(`Failed to suppress conversation: ${res.status}`);
    const body = await res.json() as { suppressed: boolean };
    return body.suppressed;
  }

  async reviveChannelConversation(conversationId: string): Promise<boolean> {
    const res = await fetch(`${this.registryUrl}/channel/conversations/${encodeURIComponent(conversationId)}/suppress`, {
      method: "DELETE",
    });
    if (!res.ok) throw new Error(`Failed to revive conversation: ${res.status}`);
    const body = await res.json() as { revived: boolean };
    return body.revived;
  }

  async listChannelConversations(options?: { pendingOnly?: boolean }): Promise<ChannelConversationListEntry[]> {
    const params = new URLSearchParams();
    if (options?.pendingOnly) params.set("pending", "true");
    const url = `${this.registryUrl}/channel/conversations${params.size > 0 ? `?${params}` : ""}`;
    const res = await fetch(url);
    if (!res.ok) throw new Error(`Registry error: ${res.status}`);
    return res.json() as Promise<ChannelConversationListEntry[]>;
  }

  async getChannelConversation(conversationId: string): Promise<ChannelConversationSnapshot | undefined> {
    const res = await fetch(`${this.registryUrl}/channel/conversations/${encodeURIComponent(conversationId)}`);
    if (res.status === 404) return undefined;
    if (!res.ok) throw new Error(`Registry error: ${res.status}`);
    return res.json() as Promise<ChannelConversationSnapshot>;
  }

  /** Resolve a message by id alone (registry primary key), returning the
   *  containing unsuppressed conversation snapshot. `null` means unknown id or
   *  a suppressed conversation; other registry failures throw. */
  async getChannelMessage(messageId: string): Promise<ChannelConversationSnapshot | null> {
    const res = await fetch(`${this.registryUrl}/channel/messages/${encodeURIComponent(messageId)}`);
    if (res.status === 404) return null;
    if (!res.ok) throw new Error(`Registry error: ${res.status}`);
    return res.json() as Promise<ChannelConversationSnapshot>;
  }

  async isAvailable(): Promise<boolean> {
    try {
      const health = await this.health();
      // Any process can answer 200 with JSON; only our registry reports "ok".
      return health.status === "ok";
    } catch {
      return false;
    }
  }
}
