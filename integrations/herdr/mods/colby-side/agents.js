// Herdr 0.1.20 sheet-side agents, with Colby's list: Pinned, then status → Space → Tab →
// terminal (model.js). Whole Tabs pin through `colby.agents.pinned-tabs`; a terminal pin
// (`herdr.pinned`) lifts that one agent into Pinned, as upstream does.
import { div, image, svg } from "gpui-kit";
import { h_flex, v_flex } from "gpui-base";
import { agents, terminals, panes, focused, spaces, hc, run, shared, setShared, setAgentOrder, window, layoutOptions } from "herdr";
import { buildGroups } from "./model.js";
import { spaceFace } from "./spaces.js";

const PINNED_TABS = "colby.agents.pinned-tabs";
const EASE = { duration: 140, easing: "ease-out" };
// Row heights. Folds animate to the sum of these, so the builders below use the same ones.
const HEADER_ROW = 26, AGENT_ROW = 30, TERMINAL_ROW = 26, PARENT_ROW = 20;

// Keep the same title rules as the shipped Agents list.
const clean = s => (s ?? "").replace(/^(?:\[ [!.] \] |[✋⏳]\uFE0F?(?=\s)|(?!(?:\p{Emoji}\uFE0F|[#*]\u20E3))[^\p{L}\p{N}\p{Ps}\p{Pi}\p{Emoji_Presentation}])+/u, "").trim();

function labelsFor(list) {
  const leads = new Map();
  for (const pane of panes()) {
    if (!pane.terminal) continue;
    const lead = leads.get(pane.tab);
    if (!lead || (!lead.program?.agent && (pane.program?.agent || (!lead.focused && pane.focused)))) leads.set(pane.tab, pane);
  }
  const tabs = new Map(spaces().flatMap(s => s.tabs).map(tab => [tab.id, tab]));
  const counts = new Map();
  for (const a of list) counts.set(a.tab, (counts.get(a.tab) ?? 0) + 1);
  const labels = new Map();
  const seen = new Map();
  for (const a of list) {
    const tab = tabs.get(a.tab);
    const many = counts.get(a.tab) > 1;
    const lead = many ? a : leads.get(a.tab);
    const program = lead?.program?.name;
    const live = clean(lead?.title);
    const path = /^[~/]|^[A-Za-z]:\\/.test((lead?.title ?? "").replace(/^[^\p{L}\p{N}~/]+/u, ""));
    const telling = live && live !== (lead?.terminal ?? lead?.address) && live !== program && !path && !live.includes("@") && live.toLowerCase() !== lead?.program?.key;
    const label = tab ? ((tab.name === program || !tab.named || many) && telling ? live : tab.name) : a.title || a.program?.name || "";
    const detail = /^\d+$/.test(label) ? null : label;
    const key = JSON.stringify([a.space_name, detail]);
    seen.set(key, (seen.get(key) ?? 0) + 1);
    labels.set(a.address, { label, detail, key });
  }
  for (const entry of labels.values()) {
    if (entry.detail === null && seen.get(entry.key) > 1) entry.detail = entry.label;
  }
  return labels;
}

function tabLabel(tab, lead) {
  const program = lead?.program?.name;
  const live = clean(lead?.title);
  const path = /^[~/]|^[A-Za-z]:\\/.test((lead?.title ?? "").replace(/^[^\p{L}\p{N}~/]+/u, ""));
  const telling = live && live !== lead?.terminal && live !== program && !path && !live.includes("@") && live.toLowerCase() !== lead?.program?.key;
  if ((tab.name === program || !tab.named) && telling) return live;
  return /^\d+$/.test(tab.name) ? program ?? tab.name : tab.name;
}

function age(ms) {
  const minutes = Math.floor(ms / 60000);
  if (minutes < 1) return "<1m";
  if (minutes < 60) return `${minutes}m`;
  const hours = Math.floor(minutes / 60);
  return hours < 24 ? `${hours}h` : `${Math.floor(hours / 24)}d`;
}

function appIcon(program, size, t) {
  if (!program?.icon) return null;
  return program.tint
    ? svg(program.icon).size(size).flex_none().text_color(t.foreground)
    : image(program.icon).size(size).flex_none();
}

function mark(t, status, compact, id, live = true) {
  if (status === "blocked") return h_flex().id(`blocked-${id}`).h(18).px(compact ? 4 : 6).flex_none().items_center().justify_center().rounded(5)
    .bg(t.blocked + "26").text_color(t.blocked).text_size(10.5).font_semibold()
    .when(live, el => el.loop("opacity", { from: 0.55, to: 1, period: 1600 })).child(compact ? "!" : "Needs you");
  const slot = h_flex().w(14).flex_none().items_center().justify_center();
  if (status === "working" && live) return slot.child(svg("mods/workspace-chrome/spinner.svg").size(12).text_color(t.working).spin(900));
  const dot = div().size(7).rounded_full();
  if (status === "working") return slot.child(dot.bg(t.working));
  if (status === "idle") return slot.child(dot.border(1.5).border_color(t.idle ?? t.dim));
  return status === "done" ? slot.child(dot.bg(t.done)) : slot;
}

const chevron = (t, open, size) => svg(`mods/workspace-chrome/chevron-${open ? "down" : "right"}.svg`).size(size).flex_none().text_color(t.dim);

// A foldable block. Rows stay mounted so closing can animate; its height is its rows'.
function fold(id, open, items) {
  const height = open ? items.reduce((sum, item) => sum + item.height, 0) : 0;
  return { height, el: v_flex().id(id).flex_none().h(height).overflow_hidden().opacity(open ? 1 : 0)
    .transition("height", EASE).transition("opacity", EASE).children(items.map(item => item.el)) };
}

// Agent address -> helpers folded (true) or shown (false), as the person last chose. Read fresh
// each time: several copies of this mod share the store, and none may write over another's click.
function helperChoices() {
  try {
    const value = JSON.parse(localStorage.getItem("helpers.folded") ?? "{}");
    return value && typeof value === "object" && !Array.isArray(value) ? value : {};
  } catch { return {}; }
}
const saveHelperChoices = choices => localStorage.setItem("helpers.folded", JSON.stringify(choices));

export class AgentList {
  constructor(cx, persist) {
    this.persist = persist;
    // Group and Space folds; Idle starts closed. Tabs start closed and open by ID.
    this.folded = new Set(JSON.parse(localStorage.getItem("folded-by-status") ?? '["status-1"]'));
    this.expandedTabs = new Set(JSON.parse(localStorage.getItem("expanded-tabs") ?? "[]"));
    this.pendingPins = new Map();
    this.writingPins = new Set();
    this.restoringPins = new Set();
    try { this.changed = JSON.parse(localStorage.getItem("agents.changed") ?? "{}"); }
    catch { this.changed = {}; }
    if (!this.changed || typeof this.changed !== "object" || Array.isArray(this.changed)) this.changed = {};

    if (persist) cx.timer.every(30000, cx => { if (window()?.visible && agents().length) cx.notify(); });
  }

  restorePins(all) {
    const stored = localStorage.getItem("agents.pendingPins");
    if (!stored) return;
    let pins;
    try { pins = JSON.parse(stored); } catch { return; }
    if (!Array.isArray(pins) || !pins.length) return;

    const live = new Map(all.filter(terminal => terminal.state === "live").map(terminal => [terminal.address, terminal]));
    // The core's label is the confirmation, even if the write was sent earlier.
    const pending = pins.filter(address => {
      if (typeof address !== "string" || !address) return false;
      const terminal = live.get(address);
      if (!terminal || terminal.labels?.["herdr.pinned"]) {
        this.restoringPins.delete(address);
        return !terminal;
      }
      if (!this.restoringPins.has(address)) {
        this.restoringPins.add(address);
        run("terminal.pin", { terminal: address, pinned: true });
      }
      return true;
    });
    if (pending.length !== pins.length) localStorage.setItem("agents.pendingPins", JSON.stringify(pending));
  }

  togglePin(agent, cx) {
    const request = this.pendingPins.get(agent.address);
    this.writePin(agent.address, !(request?.visible ? request.pinned : agent.pinned), cx);
  }

  writePin(address, pinned, cx) {
    const request = { pinned, accepted: false, visible: true };
    this.pendingPins.set(address, request);
    this.hovered = null;
    cx.notify();
    // The feedback can expire while an older request still holds up this one.
    cx.timer.after(4000, cx => {
      if (this.pendingPins.get(address) !== request) return;
      request.visible = false;
      if (request.accepted) this.pendingPins.delete(address);
      cx.notify();
    });

    // Use the same core label as terminal.pin, with a result we can check.
    // Serialize clicks on one row so a slow pin cannot overwrite a newer unpin.
    if (this.writingPins.has(address)) return;
    this.writingPins.add(address);
    cx.spawn(async cx => {
      try {
        for (let next = this.pendingPins.get(address); next; next = this.pendingPins.get(address)) {
          let accepted = false;
          try {
            const result = await hc(["label", address, `herdr.pinned=${next.pinned ? "1" : ""}`]);
            accepted = result.code === 0;
          } catch {}
          if (this.pendingPins.get(address) !== next) continue;
          if (accepted && next.visible) next.accepted = true;
          else this.pendingPins.delete(address);
          cx.notify();
          break;
        }
      } finally {
        this.writingPins.delete(address);
      }
    });
  }

  track(list, now) {
    let dirty = false;
    for (const a of list) {
      const status = a.status === "done" ? "idle" : a.status;
      const previous = this.changed[a.address];
      if ((previous?.s ?? previous?.status) === status) continue;
      this.changed[a.address] = { s: status, at: now };
      dirty = true;
    }
    if (!dirty) return;
    const addresses = new Set(list.map(a => a.address));
    for (const [address, entry] of Object.entries(this.changed)) {
      if (!addresses.has(address) && now - entry.at > 30 * 86400000) {
        delete this.changed[address];
      }
    }
    // A fold outlives its agent only as long as the agent's age record does.
    if (this.persist) {
      const choices = helperChoices();
      const stale = Object.keys(choices).filter(a => !addresses.has(a) && !(a in this.changed));
      if (stale.length) { for (const a of stale) delete choices[a]; saveHelperChoices(choices); }
    }
    if (this.persist) localStorage.setItem("agents.changed", JSON.stringify(this.changed));
  }

  agentRow(t, a, { label, detail }, now) {
    const duration = age(now - this.changed[a.address].at);
    const machine = a.address.includes("/") ? a.address.split("/")[0] : null;
    const pic = appIcon(a.program, 15, t);
    const title = a.space_name || label;
    return h_flex().id(`agent-${a.address}`).h(AGENT_ROW).px(8).gap(7).rounded(7).flex_none().items_center()
      .when(a.focused, el => el.bg(t.selected))
      .hover(s => s.bg(t.hover)).cursor_pointer()
      .tooltip([a.space_name, detail, machine].filter(Boolean).join(" · "))
      .on_hover((over, cx) => {
        if (over) this.hovered = a.address;
        else if (this.hovered === a.address) this.hovered = null;
        cx.notify();
      })
      .on_click(() => run("terminal.peek", { terminal: a.address }))
      .when(Boolean(pic), el => el.child(pic))
      .child(h_flex().flex_1().min_w(0).items_center().gap(5)
        .child(div().min_w(0).max_w(detail ? 112 : 200).truncate().text_color(a.status === "idle" && !a.focused ? t.muted : t.foreground).child(title))
        .when(Boolean(detail), el => el.child(div().flex_1().min_w(0).truncate().text_color(t.dim).child(`· ${detail}`))))
      .when(Boolean(machine), el => el.child(div().text_size(10).text_color(t.dim).child(machine)))
      .when(this.hovered === a.address, el => el.child(
        div().id(`pin-${a.address}`).p(2).rounded(4).flex_none().text_color(t.dim).cursor_pointer()
          .hover(s => s.bg(t.hover).text_color(t.foreground))
          .tooltip(a.pinned ? "Unpin" : "Pin to the top")
          .on_click((_e, cx) => {
            cx.stop_propagation();
            this.togglePin(a, cx);
          })
          .child(svg(`mods/workspace-chrome/${a.pinned ? "pin-off" : "pin"}.svg`).size(13))))
      .when(this.hovered !== a.address, el => el.child(div().flex_none().text_size(11.5).text_color(t.dim).child(duration)))
      .child(mark(t, a.status, false, a.address));
  }

  setFold(set, key, id, cx) {
    set.has(id) ? set.delete(id) : set.add(id);
    if (this.persist) localStorage.setItem(key, JSON.stringify([...set]));
    cx.notify();
  }

  toggleTabPin(id, cx) {
    const pinned = new Set(shared(PINNED_TABS) ?? []);
    pinned.has(id) ? pinned.delete(id) : pinned.add(id);
    setShared(PINNED_TABS, [...pinned]);
    cx.notify();
  }

  hover(id) {
    return (over, cx) => {
      if (over) this.hovered = id;
      else if (this.hovered === id) this.hovered = null;
      cx.notify();
    };
  }

  tabRow(t, tab, name, { open, selected, compact, live, now }) {
    const pic = appIcon((tab.terminals.find(row => row.agent) ?? tab.terminals[0]).program, 15, t);
    const toggle = (_e, cx) => {
      cx.stop_propagation();
      this.setFold(this.expandedTabs, "expanded-tabs", tab.id, cx);
    };
    return h_flex().id(`tab-${tab.id}`).relative().h(AGENT_ROW).ml(12).px(8).gap(7).rounded(7).flex_none().items_center()
      .when(!selected, el => el.hover(s => s.bg(t.hover))).cursor_pointer().tooltip(name)
      .on_click(() => run("tab.select", { id: tab.id }))
      // A layer rather than the row's background: opacity can fade, a color cannot.
      .child(div().id(`tab-on-${tab.id}`).absolute().inset_0().rounded(7).bg(t.selected).opacity(selected ? 1 : 0).transition("opacity", EASE))
      .when(Boolean(pic), el => el.child(div().id(`tab-icon-${tab.id}`).flex_none().on_click(toggle).child(pic)))
      .child(div().flex_1().min_w(0).truncate().text_color(tab.status === "idle" && !selected ? t.muted : t.foreground).child(name))
      .child(h_flex().id(`tab-fold-${tab.id}`).h(18).px(3).gap(2).flex_none().items_center().rounded(4).text_size(11.5).text_color(t.dim)
        .hover(s => s.bg(t.hover).text_color(t.foreground)).on_click(toggle).tooltip(open ? "Hide terminals" : "Show terminals")
        .child(chevron(t, open, 11))
        .when(!open, el => el.child(String(tab.terminals.length))))
      .when(!tab.pinned && tab.changedAt > 0, el => el.child(div().flex_none().text_size(11.5).text_color(t.dim).child(age(now - tab.changedAt))))
      // Always shown, so a Tab's pin stays where the pointer expects it.
      .child(div().id(`tab-pin-${tab.id}`).p(2).rounded(4).flex_none().text_color(t.dim).cursor_pointer()
        .opacity(tab.pinned ? 1 : 0.5).hover(s => s.bg(t.hover).text_color(t.foreground).opacity(1))
        .tooltip(tab.pinned ? "取消置顶" : "置顶")
        .on_click((_e, cx) => { cx.stop_propagation(); this.toggleTabPin(tab.id, cx); })
        .child(svg(`mods/workspace-chrome/${tab.pinned ? "pin-off" : "pin"}.svg`).size(13)))
      .child(mark(t, tab.status, compact, tab.id, live));
  }

  // Upstream's helper row, one per terminal of an open Tab; `lines` draw its place under a parent.
  terminalRow(t, row, { lines, helpers, compact, live, agent }) {
    const pic = appIcon(row.program, 14, t);
    return h_flex().id(`terminal-${row.address}`).h(TERMINAL_ROW).ml(24).px(8).rounded(7).flex_none().items_center()
      .hover(s => s.bg(t.hover)).cursor_pointer().tooltip(`${row.name} · ${row.address}`)
      .on_hover(this.hover(row.address))
      .on_click(() => run("terminal.peek", { terminal: row.address }))
      .children(lines.map(line => div().self_start().mt(-4).w(9).h(17).mr(4).flex_none()
        .when(Boolean(line), el => el.border_l(1.5).border_color(t.input))
        .when(line === "└" || line === "├", el => el.border_b(1.5).rounded_bl(6))))
      .when(Boolean(pic), el => el.child(div().mr(8).child(pic)))
      .child(div().flex_1().min_w(0).truncate().text_color(t.muted).child(row.name))
      .when(row.background, el => el.child(div().mr(5).flex_none().text_size(10).text_color(t.dim).child("后台")))
      .when(Boolean(helpers), el => el.child(h_flex().id(`helper-fold-${row.address}`).h(18).px(3).mr(4).gap(2).flex_none().items_center().rounded(4)
        .text_size(11.5).text_color(t.dim)
        .when(!helpers.forced, btn => btn.cursor_pointer().hover(s => s.bg(t.hover).text_color(t.foreground))
          .tooltip(helpers.folded ? "Show helpers" : "Hide helpers")
          .on_click((_e, cx) => {
            cx.stop_propagation();
            saveHelperChoices({ ...helperChoices(), [row.address]: !helpers.folded });
            cx.notify();
          }))
        .child(chevron(t, !helpers.folded, 11))
        .when(helpers.folded, btn => btn.child(String(helpers.count)))))
      .when(Boolean(agent) && this.hovered === row.address, el => el.child(
        div().id(`pin-${row.address}`).p(2).mr(2).rounded(4).flex_none().text_color(t.dim).cursor_pointer()
          .hover(s => s.bg(t.hover).text_color(t.foreground)).tooltip(agent.pinned ? "Unpin" : "Pin to the top")
          .on_click((_e, cx) => { cx.stop_propagation(); this.togglePin(agent, cx); })
          .child(svg(`mods/workspace-chrome/${agent.pinned ? "pin-off" : "pin"}.svg`).size(13))))
      .child(mark(t, row.status, compact, row.address, live));
  }

  // Where a child came from, when its parent sits in another Tab.
  parentRow(t, row) {
    const { parent } = row;
    const text = `父：${parent.tabName ? `${parent.tabName} / ` : ""}${parent.name} · ${parent.address}`;
    return h_flex().id(`parent-${row.address}`).h(PARENT_ROW).ml(24).pl(30).pr(8).flex_none().items_center()
      .text_size(10.5).text_color(t.dim).tooltip(parent.live ? text : `${text} · 已结束`)
      .child(div().flex_1().min_w(0).truncate().child(text));
  }

  // A Tab's terminals, each under its parent when both are here.
  terminalItems(t, tab, view) {
    const here = new Set(tab.terminals.map(row => row.address));
    const children = new Map();
    for (const row of tab.terminals) {
      const parent = here.has(row.parent?.address) ? row.parent.address : null;
      if (!children.has(parent)) children.set(parent, []);
      children.get(parent).push(row);
    }
    const blocked = row => row.status === "blocked" || (children.get(row.address) ?? []).some(blocked);
    const choices = helperChoices();
    const walk = (row, lines) => {
      const kids = children.get(row.address) ?? [];
      const forced = kids.some(blocked);
      // Until the person chooses, the layout's option decides; a helper that needs you always shows.
      const folded = (choices[row.address] ?? layoutOptions().helpers === "folded") && !forced;
      const items = [{ height: TERMINAL_ROW, el: this.terminalRow(t, row, { lines,
        helpers: kids.length ? { folded, forced, count: kids.length } : null,
        compact: view.compact, live: view.live, agent: view.agents.get(row.address) }) }];
      if (row.parent && !here.has(row.parent.address)) items.push({ height: PARENT_ROW, el: this.parentRow(t, row) });
      if (kids.length) items.push(fold(`helpers-${row.address}`, !folded, kids.flatMap((kid, i) => {
        const last = i === kids.length - 1;
        const above = lines.length ? [...lines.slice(0, -1), lines.at(-1) === "└" ? "" : "│"] : [];
        return walk(kid, [...above, last ? "└" : "├"]);
      })));
      return items;
    };
    return (children.get(null) ?? []).flatMap(row => walk(row, []));
  }

  spaceHeader(t, id, space, open) {
    const { mark: face, label } = spaceFace(t, space.name, shared("space.colors")?.[space.id]);
    return h_flex().id(id).h(HEADER_ROW).px(8).gap(9).rounded(7).flex_none().items_center()
      .hover(s => s.bg(t.hover)).cursor_pointer().tooltip(space.machine ? `${space.name} · ${space.machine}` : space.name)
      .on_click((_e, cx) => this.setFold(this.folded, "folded-by-status", id, cx))
      .child(face)
      .child(div().flex_1().min_w(0).truncate().text_color(t.muted).child(label))
      .when(Boolean(space.machine), el => el.child(div().flex_none().text_size(10).text_color(t.dim).child(space.machine)))
      .when(!open, el => el.child(div().flex_none().text_size(11.5).text_color(t.dim).child(String(space.tabs.length))).child(chevron(t, false, 13)));
  }

  // Upstream's section heading: the label in its status color, a quiet count, a chevron when closed.
  sectionHeader(t, group, count, open) {
    const idle = group.id === "status-1";
    const color = group.status ? t[group.status] ?? t.dim : group.id === "pinned" ? t.dim : t.muted;
    return h_flex().id(`agent-section-${group.id}`).mt(4).h(HEADER_ROW).px(8).gap(7).flex_none().items_center().text_size(11.5)
      .text_color(color).child(div().font_medium().truncate().child(group.label))
      .child(div().text_color(t.dim).child(String(count)))
      .rounded(7).hover(s => s.bg(t.hover)).cursor_pointer()
      .on_click((_e, cx) => this.setFold(this.folded, "folded-by-status", group.id, cx))
      .child(div().flex_1())
      .when(!open || idle, el => el.child(chevron(t, open, 13)));
  }

  rows(t, rail) {
    const all = terminals();
    if (this.persist) this.restorePins(all);
    const list = agents().map(agent => {
      const request = this.pendingPins.get(agent.address);
      if (!request?.visible) return agent;
      if (request.accepted && agent.pinned === request.pinned) {
        this.pendingPins.delete(agent.address);
        return agent;
      }
      return { ...agent, pinned: request.pinned };
    });
    const now = Date.now();
    this.track(list, now);
    const byAddress = new Map(list.map(a => [a.address, a]));
    const allPanes = panes();
    const groups = buildGroups({ spaces: spaces(), agents: list, terminals: all, panes: allPanes,
      pinned: shared(PINNED_TABS) ?? [], pinnedTerminals: list.filter(a => a.pinned).map(a => a.address),
      sinceOf: a => this.changed[a.address]?.at ?? 0 });
    const order = groups.flatMap(group => [...group.terminals, ...group.spaces.flatMap(s => s.tabs.flatMap(tab => tab.terminals))])
      .flatMap(row => byAddress.get(row.address) ?? []);
    setAgentOrder(order.map(a => a.address));
    // A fixed cell centered in the rail: the rail is wider where window buttons sit above it.
    if (rail) return order.map((a, i) => h_flex().flex_none().justify_center().child(h_flex().id(`agent-${a.address}`).w(36).h(26).px(1).gap(3)
      .rounded(6).flex_none().items_center().when(a.focused, el => el.bg(t.selected)).hover(s => s.bg(t.hover))
      .tooltip(`${a.space_name} · ${a.tab_name}`).on_click(() => run("terminal.peek", { terminal: a.address }))
      .child(h_flex().flex_1().min_w(0).justify_end().child(appIcon(a.program, 15, t) ?? div().text_color(a.focused ? t.foreground : t.muted).child(String(i + 1))))
      .child(mark(t, a.status, true, a.address))));

    const titles = labelsFor(order);
    const selected = focused()?.tab;
    return groups.flatMap(group => {
      const open = !this.folded.has(group.id);
      const compact = group.id !== "pinned";
      const loose = group.terminals.map(row => ({ height: AGENT_ROW,
        el: this.agentRow(t, byAddress.get(row.address), titles.get(row.address), now) }));
      const blocks = group.spaces.map(space => {
        const id = `${group.id}/space-${space.id}`;
        const spaceOpen = !this.folded.has(id);
        const body = fold(`body-${id}`, spaceOpen, space.tabs.flatMap(tab => {
          const tabOpen = this.expandedTabs.has(tab.id);
          const lead = allPanes.find(p => p.tab === tab.id && p.program?.agent) ?? allPanes.find(p => p.tab === tab.id);
          const live = open && spaceOpen;
          return [
            { height: AGENT_ROW, el: this.tabRow(t, tab, tabLabel(tab, lead),
              { open: tabOpen, selected: tab.id === selected, compact, live, now }) },
            fold(`terminals-${tab.id}`, tabOpen, this.terminalItems(t, tab, { compact, live: live && tabOpen, agents: byAddress })),
          ];
        }));
        return { height: HEADER_ROW + body.height,
          el: v_flex().flex_none().child(this.spaceHeader(t, id, space, spaceOpen)).child(body.el) };
      });
      const count = group.terminals.length + group.spaces.reduce((n, space) => n + space.tabs.length, 0);
      return [this.sectionHeader(t, group, count, open), fold(`body-${group.id}`, open, [...loose, ...blocks]).el];
    });
  }
}
