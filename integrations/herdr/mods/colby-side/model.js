const RANK = { blocked: 4, done: 3, working: 2, idle: 1 };
const SECTIONS = [[4, "Needs you", "blocked"], [3, "Done", "done"], [2, "Working", "working"], [1, "Idle", null]];
const terminalName = (t, program) => t?.name || t?.template || program?.name || t?.address;

// Actual panes own their terminals. Only terminals without a pane inherit a tab.
export function buildGroups({ spaces, agents, terminals, panes, pinned = [], pinnedTerminals = [], sinceOf = () => 0 }) {
  const tabById = new Map();
  for (const space of spaces) for (const tab of space.tabs) tabById.set(tab.id, { ...tab, space });
  const coreByAddress = new Map(terminals.map(t => [t.address, t]));
  const agentByAddress = new Map(agents.map(a => [a.address, a]));
  const paneByAddress = new Map(panes.filter(p => p.terminal).map(p => [p.terminal, p]));
  const ownerByAddress = new Map();
  const owner = address => {
    if (ownerByAddress.has(address)) return ownerByAddress.get(address);
    const trail = new Set();
    let current = address, tab = null;
    while (current && !trail.has(current)) {
      if (ownerByAddress.has(current)) { tab = ownerByAddress.get(current); break; }
      trail.add(current);
      const core = coreByAddress.get(current);
      const actual = paneByAddress.get(current)?.tab ?? agentByAddress.get(current)?.tab;
      if (tabById.has(actual)) { tab = tabById.get(actual); break; }
      const label = core?.labels?.["herdr.tab"];
      const machine = current.includes("/") ? current.slice(0, current.indexOf("/")) : null;
      const qualified = machine && label ? `${machine}/${label}` : label;
      if (tabById.has(qualified)) { tab = tabById.get(qualified); break; }
      current = core?.parent;
    }
    for (const item of trail) ownerByAddress.set(item, tab);
    return tab;
  };
  const tabRows = new Map();
  const pins = new Set(pinned), alonePins = new Set(pinnedTerminals), alone = [];
  const addresses = new Set([...paneByAddress.keys(), ...agentByAddress.keys(), ...coreByAddress.keys()]);
  for (const address of addresses) {
    const core = coreByAddress.get(address), agent = agentByAddress.get(address), pane = paneByAddress.get(address);
    if (core && core.state !== "live") continue;
    const tab = owner(address);
    if (!tab || (!pane && !agent && !core?.parent && !core?.labels?.["herdr.tab"])) continue;
    const background = !pane && !agent;
    const program = agent?.program ?? pane?.program ?? core?.program;
    const rawStatus = agent?.status ?? pane?.status ?? core?.status;
    const status = rawStatus === "error" ? "blocked" : background && rawStatus === "done" ? "idle" : rawStatus;
    const parentCore = coreByAddress.get(core?.parent);
    const parentTab = core?.parent ? owner(core.parent) : null;
    const parentPane = paneByAddress.get(core?.parent);
    const parentAgent = agentByAddress.get(core?.parent);
    const parent = core?.parent ? {
      address: core.parent,
      name: terminalName(parentCore, parentAgent?.program ?? parentPane?.program ?? parentCore?.program) || core.parent,
      tab: parentTab?.id ?? null,
      tabName: parentTab?.name ?? null,
      space: parentTab?.space.id ?? null,
      live: parentCore?.state === "live" || Boolean(parentAgent || parentPane),
      pane: parentPane?.pane ?? parentAgent?.pane ?? null,
    } : null;
    const row = {
      address, name: terminalName(core, program) || address, program,
      pane: pane?.pane ?? agent?.pane ?? null, status, background, parent,
      focused: agent?.focused ?? pane?.focused ?? false,
      rank: RANK[status] ?? 1,
      seq: agent?.seq ?? 0, changedAt: sinceOf({ address }),
      agent: Boolean(agent || pane?.program?.agent),
    };
    // A pinned Tab keeps all its terminals; otherwise a pinned one is listed on its own.
    if (alonePins.has(address) && !pins.has(tab.id)) {
      alone.push(row);
      continue;
    }
    if (!tabRows.has(tab.id)) tabRows.set(tab.id, []);
    tabRows.get(tab.id).push(row);
  }
  const bySpace = spaces.map(space => {
    const tabs = space.tabs.flatMap(tab => {
      const rows = tabRows.get(tab.id) ?? [];
      if (!rows.some(t => t.agent || t.background)) return [];
      const rank = Math.max(...rows.map(t => t.rank));
      const status = rows.reduce((s, t) => (RANK[t.status] ?? 0) > (RANK[s] ?? 0) ? t.status : s, null);
      return [{ ...tab, terminals: rows, rank, status, pinned: pins.has(tab.id),
        changedAt: Math.max(...rows.map(t => t.changedAt)), seq: Math.max(...rows.map(t => t.seq)) }];
    });
    tabs.sort((a, b) => b.changedAt - a.changedAt || b.seq - a.seq);
    return { id: space.id, name: space.name, machine: space.machine, tabs };
  });
  return [[null, "Pinned", null], ...SECTIONS].flatMap(([rank, label, status]) => {
    const members = bySpace.flatMap(space => {
      const tabs = space.tabs.filter(tab => rank === null ? tab.pinned : !tab.pinned && tab.rank === rank);
      return tabs.length ? [{ ...space, tabs }] : [];
    });
    const terminals = rank === null ? alone : [];
    return members.length || terminals.length
      ? [{ id: rank === null ? "pinned" : `status-${rank}`, label, status, spaces: members, terminals }] : [];
  });
}
