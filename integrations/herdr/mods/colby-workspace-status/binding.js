// Kept in both mods because the host forbids imports across mod folders.
// A binding changes identity, terminal and delivery state in one immutable transaction.
export function bindRole(topology, name, session, since, terminal = null) {
  if (!session) throw new Error("先选择会话 ID。");
  const roles = topology.roles ?? [];
  const owner = roles.find(r => r.name !== name && r.session === session);
  if (owner) throw new Error(`会话 ${session} 已绑定角色 ${owner.name}。`);
  const current = roles.find(r => r.name === name) ?? { name };
  const { cardSent: _card, spawn: _spawn, ...rest } = current;
  const next = { ...rest, session, terminal, since, sendCard: since };
  return { ...topology, roles: roles.some(r => r.name === name) ? roles.map(r => r.name === name ? next : r) : [...roles, next] };
}
