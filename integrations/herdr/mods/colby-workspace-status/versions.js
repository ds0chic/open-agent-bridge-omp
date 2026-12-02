// Undo history for bridge-topology.json, kept beside it in bridge-topology.history.json.
// Mods cannot import across their folders, so colby-topology and colby-workspace-status each
// hold this file; a test keeps the two identical.

const KEEP_VERSIONS = 50;
// The watcher's own bookkeeping is not a change a person would want to undo.
const shapeOf = (t) => JSON.stringify({ roles: (t.roles ?? []).map(({ terminal: _t, cardSent: _c, since: _s, spawn: _p, sendCard: _q, ...rest }) => rest), routes: t.routes ?? [] });
const versionsIn = (text) => { try { return JSON.parse(text).versions ?? []; } catch { return []; } };
const historyText = (versions) => `${JSON.stringify({ versions: versions.slice(-KEEP_VERSIONS) })}\n`;

// The new history if the file changed since the last version, else null.
export function syncVersions(history, topologyText, at) {
  let topology;
  try { topology = JSON.parse(topologyText); } catch { return null; }
  const versions = versionsIn(history);
  if (versions.length && shapeOf(versions.at(-1)) === shapeOf(topology)) return null;
  return historyText([...versions, { at, roles: topology.roles ?? [], routes: topology.routes ?? [] }]);
}

// What a role is doing now outlives an undo: a terminal is never killed, and never started twice.
function restore(current, version) {
  const now = new Map((current.roles ?? []).map((r) => [r.name, r]));
  const roles = version.roles.map(({ terminal, cardSent, since, spawn: _spawn, sendCard: _sendCard, ...role }) => {
    const live = now.get(role.name);
    if (!live) return { ...role, ...(terminal ? { terminal } : {}), ...(cardSent ? { cardSent } : {}), ...(since ? { since } : {}) };
    for (const key of ["terminal", "cardSent", "since", "spawn", "sendCard"]) if (live[key] !== undefined) role[key] = live[key];
    if (!role.session && live.session) role.session = live.session;
    return role;
  });
  return { ...current, roles, routes: version.routes };
}

// Back to the newest version that differs from the file, which may be an edit not recorded yet.
// `left` names terminals whose roles this removes; they keep running.
export function undoVersions(history, topologyText) {
  const current = JSON.parse(topologyText), versions = versionsIn(history);
  while (versions.length) {
    const next = restore(current, versions.at(-1));
    if (shapeOf(next) !== shapeOf(current)) {
      const kept = new Set(next.roles.map((r) => r.name));
      return { history: historyText(versions), topology: `${JSON.stringify(next, null, 2)}\n`, left: (current.roles ?? []).filter((r) => !kept.has(r.name) && r.terminal).map((r) => r.terminal) };
    }
    versions.pop();
  }
  return null;
}
