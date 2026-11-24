// In-memory agent store for the registry
import type { AgentRegistration, AgentListFilter, RegistryEntry } from "../types/messages.js";
import type { RegistryEventBus } from "./events.js";

const UNHEALTHY_THRESHOLD_MS = 90_000;   // 90 seconds
const REMOVE_THRESHOLD_MS = 120_000;      // 2 minutes

export class AgentStore {
  private agents = new Map<string, RegistryEntry>();

  constructor(private readonly eventBus?: RegistryEventBus) {}

  register(registration: AgentRegistration): RegistryEntry {
    // Replace a previous connection of the same native session across projects.
    // Legacy clients and project agents retain their project-scoped identity.
    const toRemove: string[] = [];
    for (const [existingId, existing] of this.agents.entries()) {
      if (existingId === registration.agentId) continue;

      const sameClientSession =
        registration.entryType === "client" &&
        existing.entryType === "client" &&
        existing.clientInfo?.clientName === registration.clientInfo?.clientName &&
        (existing.identity ?? "global") === (registration.identity ?? "global") &&
        (registration.session?.id
          ? existing.session?.client === registration.session.client &&
            existing.session.id === registration.session.id
          : !existing.session?.id && existing.projectPath === registration.projectPath) &&
        registration.sessionStatus !== "unbound" &&
        existing.sessionStatus !== "unbound";

      const sameProjectAgent =
        (registration.entryType ?? "agent") === "agent" &&
        (existing.entryType ?? "agent") === "agent" &&
        existing.projectPath === registration.projectPath;

      if (sameClientSession || sameProjectAgent) {
        toRemove.push(existingId);
      }
    }
    for (const id of toRemove) {
      this.agents.delete(id);
      this.eventBus?.broadcast({
        type: "agent.deregistered",
        timestamp: new Date().toISOString(),
        data: { agentId: id },
      });
    }

    const entry: RegistryEntry = {
      ...registration,
      lastHeartbeat: Date.now(),
      healthy: true,
    };
    this.agents.set(registration.agentId, entry);
    this.eventBus?.broadcast({
      type: "agent.registered",
      timestamp: new Date().toISOString(),
      data: entry,
    });
    return entry;
  }

  deregister(agentId: string): boolean {
    const removed = this.agents.delete(agentId);
    if (removed) {
      this.eventBus?.broadcast({
        type: "agent.deregistered",
        timestamp: new Date().toISOString(),
        data: { agentId },
      });
    }
    return removed;
  }

  /** Update the human-facing metadata of every live entry bound to a native
   *  session. Returns how many entries changed. */
  updateSessionMetadata(
    client: string,
    sessionId: string,
    identity: string,
    metadata: { name?: string; remarks?: string },
  ): number {
    let updated = 0;
    for (const [agentId, entry] of this.agents) {
      if (
        entry.session?.client === client &&
        entry.session.id === sessionId &&
        (entry.identity ?? "global") === identity
      ) {
        this.agents.set(agentId, {
          ...entry,
          session: {
            ...entry.session,
            ...(metadata.name !== undefined ? { name: metadata.name } : {}),
            ...(metadata.remarks !== undefined ? { remarks: metadata.remarks } : {}),
          },
        });
        updated++;
      }
    }
    if (updated > 0) {
      this.eventBus?.broadcast({
        type: "agent.updated",
        timestamp: new Date().toISOString(),
        data: { client, sessionId, identity },
      });
    }
    return updated;
  }

  heartbeat(agentId: string): boolean {
    const entry = this.agents.get(agentId);
    if (!entry) return false;
    const timestamp = new Date().toISOString();
    this.agents.set(agentId, { ...entry, lastHeartbeat: Date.now(), healthy: true });
    this.eventBus?.broadcast({
      type: "agent.heartbeat",
      timestamp,
      data: { agentId, timestamp },
    });
    return true;
  }

  get(agentId: string): RegistryEntry | undefined {
    return this.agents.get(agentId);
  }

  list(filter?: AgentListFilter): RegistryEntry[] {
    let entries = Array.from(this.agents.values());

    if (filter?.healthy !== undefined) {
      entries = entries.filter((e) => e.healthy === filter.healthy);
    }
    if (filter?.skill) {
      const tag = filter.skill;
      entries = entries.filter((e) =>
        e.card.skills.some((s) => s.tags.includes(tag) || s.id === tag)
      );
    }
    if (filter?.project) {
      const project = filter.project.toLowerCase();
      entries = entries.filter(
        (e) =>
          e.projectPath.toLowerCase().includes(project) ||
          e.projectName.toLowerCase().includes(project)
      );
    }
    if (filter?.entryType) {
      entries = entries.filter((e) => e.entryType === filter.entryType);
    }
    if (filter?.identity !== undefined) {
      entries = entries.filter((e) => (e.identity ?? "global") === filter.identity);
    }

    return entries;
  }

  findBySkill(tag: string): RegistryEntry[] {
    return this.list({ skill: tag });
  }

  findByProject(projectPath: string): RegistryEntry | undefined {
    return this.agents.get(
      [...this.agents.values()].find((e) => e.projectPath === projectPath)?.agentId ?? ""
    );
  }

  healthCheck(): void {
    const now = Date.now();
    for (const [id, entry] of this.agents) {
      const age = now - entry.lastHeartbeat;
      if (age > REMOVE_THRESHOLD_MS) {
        this.agents.delete(id);
        this.eventBus?.broadcast({
          type: "agent.removed",
          timestamp: new Date().toISOString(),
          data: { agentId: id },
        });
      } else if (age > UNHEALTHY_THRESHOLD_MS && entry.healthy) {
        this.agents.set(id, { ...entry, healthy: false });
        this.eventBus?.broadcast({
          type: "agent.unhealthy",
          timestamp: new Date().toISOString(),
          data: { agentId: id },
        });
      }
    }
  }

  markUnhealthy(agentId: string): void {
    const entry = this.agents.get(agentId);
    if (!entry || !entry.healthy) return;
    this.agents.set(agentId, { ...entry, healthy: false });
    this.eventBus?.broadcast({
      type: "agent.unhealthy",
      timestamp: new Date().toISOString(),
      data: { agentId },
    });
  }

  count(): number {
    return this.agents.size;
  }
}
