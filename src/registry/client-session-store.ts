/**
 * Durable name/remarks for native client sessions.
 *
 * Keyed by the host-assigned session id, so resuming a session keeps its
 * metadata while a new/forked/cleared session starts fresh. Only human-facing
 * metadata lives here: no socket paths, tokens, PIDs, or other transient
 * transport credentials.
 */

import { mkdirSync } from "node:fs";
import { dirname } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { defaultDbPath } from "./channel-store.js";

export interface ClientSessionMetadata {
  client: string;
  identity: string;
  sessionId: string;
  name?: string;
  remarks?: string;
  updatedAt: number;
}

export class ClientSessionStore {
  private db: DatabaseSync;

  constructor(dbPath = defaultDbPath()) {
    mkdirSync(dirname(dbPath), { recursive: true });
    this.db = new DatabaseSync(dbPath);
    this.db.exec("PRAGMA busy_timeout = 5000");
    this.db.exec("PRAGMA journal_mode = WAL");
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS client_sessions (
        client TEXT NOT NULL,
        identity TEXT NOT NULL,
        session_id TEXT NOT NULL,
        name TEXT,
        remarks TEXT,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY (client, identity, session_id)
      );
    `);
  }

  get(client: string, sessionId: string, identity = "global"): ClientSessionMetadata | undefined {
    const row = this.db
      .prepare(
        `SELECT client, identity, session_id, name, remarks, updated_at
         FROM client_sessions
         WHERE client = ? AND identity = ? AND session_id = ?`,
      )
      .get(client, identity, sessionId) as
      | { client: string; identity: string; session_id: string; name: string | null; remarks: string | null; updated_at: number }
      | undefined;
    if (!row) return undefined;
    return {
      client: row.client,
      identity: row.identity,
      sessionId: row.session_id,
      ...(row.name !== null ? { name: row.name } : {}),
      ...(row.remarks !== null ? { remarks: row.remarks } : {}),
      updatedAt: row.updated_at,
    };
  }

  /**
   * Persist metadata against the native identity. An omitted field keeps the
   * value already stored, so registering a resumed session without repeating
   * its name/remarks never erases them.
   */
  upsert(input: {
    client: string;
    identity?: string;
    sessionId: string;
    name?: string;
    remarks?: string;
  }): ClientSessionMetadata {
    const identity = input.identity ?? "global";
    const existing = this.get(input.client, input.sessionId, identity);
    const name = input.name ?? existing?.name;
    const remarks = input.remarks ?? existing?.remarks;
    const updatedAt = Date.now();
    this.db
      .prepare(
        `INSERT INTO client_sessions (client, identity, session_id, name, remarks, updated_at)
         VALUES (?, ?, ?, ?, ?, ?)
         ON CONFLICT(client, identity, session_id) DO UPDATE SET
           name = excluded.name,
           remarks = excluded.remarks,
           updated_at = excluded.updated_at`,
      )
      .run(input.client, identity, input.sessionId, name ?? null, remarks ?? null, updatedAt);
    return {
      client: input.client,
      identity,
      sessionId: input.sessionId,
      ...(name !== undefined ? { name } : {}),
      ...(remarks !== undefined ? { remarks } : {}),
      updatedAt,
    };
  }

  close(): void {
    try {
      this.db.close();
    } catch {
      // already closed
    }
  }
}
