// Status groups contain spaces, tabs and their actual terminals, each shown once.
// Child rows always open a peek.

import { View, div, image, svg } from "gpui-kit";
import { v_flex, h_flex } from "gpui-base";
import { agents, terminals, panes, focused, spaces, run, theme, shared, setShared, setAgentOrder, window, layout } from "herdr";
import { buildGroups } from "./model.js";

function find(node, id) {
  if (node?.id === id) return node;
  for (const child of node?.children ?? []) {
    const found = find(child, id);
    if (found) return found;
  }
  return null;
}

// The sidebar's rail goes by its width, not a flag: dragging its edge narrows it too.
const narrow = () => (find(layout(), "sidebar")?.size?.px ?? Infinity) < 160;

// To the rail (on macOS wide enough for the traffic lights), or back to the width it had.
function toggleSidebar() {
  const width = find(layout(), "sidebar")?.size?.px;
  if (!narrow()) setShared("sidebar.width", width);
  // Mods edited before the rail went by width still read the flag.
  setShared("sidebar.collapsed", !narrow());
  run("layout.resize", { id: "sidebar", px: narrow() ? (shared("sidebar.width") ?? 268) : window()?.platform === "macos" ? 76 : 44 });
}

const PINNED_TABS = "colby.agents.pinned-tabs";
// Same avatar palette as the shipped Spaces sidebar.
const MARK = { ansi6: "#22a99a", ansi3: "#e3814f", ansi4: "#5b8def", ansi5: "#8b7cf6", ansi2: "#3fae6a", ansi1: "#d9649a" };

// Drop agent status marks without eating an emoji chosen as the title.
const clean = (s) => (s ?? "").replace(/^(?:\[ [!.] \] |[✋⏳]\uFE0F?(?=\s)|(?!(?:\p{Emoji}\uFE0F|[#*]\u20E3))[^\p{L}\p{N}\p{Ps}\p{Pi}\p{Emoji_Presentation}])+/u, "").trim();

function leadPanes(all) {
  const leads = new Map();
  for (const p of all) {
    if (!p.terminal) continue;
    const current = leads.get(p.tab);
    if (!current || (!current.program?.agent && (p.program?.agent || (!current.focused && p.focused)))) leads.set(p.tab, p);
  }
  return leads;
}

function tabTitle(tab, lead) {
  const prog = lead?.program?.name;
  if (!lead?.program?.agent) return tab.name;
  const live = clean(lead.title);
  const path = /^[~/]|^[A-Za-z]:\\/.test((lead.title ?? "").replace(/^[^\p{L}\p{N}~/]+/u, ""));
  const telling = live && live !== (lead.terminal ?? lead.address) && live !== prog && !path && !live.includes("@") && live.toLowerCase() !== lead.program.key;
  return (tab.name === prog || !tab.named) && telling ? live : tab.name;
}

function duration(ms) {
  const m = Math.floor(ms / 60000);
  if (m < 1) return "<1m";
  if (m < 60) return `${m}m`;
  const h = Math.floor(m / 60);
  return h < 24 ? `${h}h` : `${Math.floor(h / 24)}d`;
}

// The agent's icon from the app's program table: a one-color glyph or a picture.
function icon(p, size, color) {
  if (!p?.icon) return null;
  return p.tint ? svg(p.icon).size(size).flex_none().text_color(color) : image(p.icon).w(size).h(size).flex_none();
}

// The line tying a Space's rows together, in the row's own coordinates.
const guide = (t, left, top = 0) => div().absolute().left(left).top(top).bottom(0).w(1).bg(t.border);

// Native motion only: these run without re-entering render. Nested sections share one
// timing so a parent's height and its child's stay in step.
const EASE = { duration: 160, easing: "ease-out" };
const pulse = (el) => el.loop("opacity", { from: 0.55, to: 1, period: 1600 });

// A foldable section. Rows stay mounted so closing can animate; `height` must equal the
// rows' real height. `overlap` keeps connectors that reach above the first row unclipped.
const reveal = (id, open, height, overlap, rows) => v_flex().id(id).flex_none().mt(-overlap).pt(overlap)
  .h((open ? height : 0) + overlap).overflow_hidden().opacity(open ? 1 : 0)
  .transition("height", EASE).transition("opacity", EASE).children(rows);

export default class Agents extends View {
  init(_props, cx) {
    this.folded = new Set(JSON.parse(localStorage.getItem("folded-by-status") ?? '["status-1"]').filter(id => !id.startsWith("tab-")));
    this.expandedTabs = new Set(JSON.parse(localStorage.getItem("expanded-tabs") ?? "[]"));
    // Each agent's last state and when it changed (ms), kept across restarts.
    try { this.changed = JSON.parse(localStorage.getItem("changed") ?? "{}"); } catch { this.changed = {}; }
    if (!this.changed || typeof this.changed !== "object" || Array.isArray(this.changed)) this.changed = {};
    cx.timer.every(30000, (cx) => cx.notify());
  }

  // Stamps agents whose state changed. Done and idle count as one: looking at a
  // finished agent turns done into idle, and looking isn't the agent doing anything.
  track(list, now) {
    let dirty = false;
    for (const a of list) {
      const s = a.status === "done" ? "idle" : a.status;
      if (this.changed[a.address]?.s === s) continue;
      this.changed[a.address] = { s, at: now };
      dirty = true;
    }
    if (!dirty) return;
    // Gone and old: the list alone is empty right after a start.
    const listed = new Set(list.map((a) => a.address));
    for (const [k, c] of Object.entries(this.changed)) if (!listed.has(k) && now - c.at > 30 * 86400000) delete this.changed[k];
    localStorage.setItem("changed", JSON.stringify(this.changed));
  }

  since(a) {
    return this.changed[a.address]?.at ?? 0;
  }


  toggleFold(id, cx) {
    this.folded.has(id) ? this.folded.delete(id) : this.folded.add(id);
    localStorage.setItem("folded-by-status", JSON.stringify([...this.folded]));
    cx.notify();
  }

  toggleTab(id, cx) {
    this.expandedTabs.has(id) ? this.expandedTabs.delete(id) : this.expandedTabs.add(id);
    localStorage.setItem("expanded-tabs", JSON.stringify([...this.expandedTabs]));
    cx.notify();
  }

  // previous: the terminal above in this tab; its connector runs up to that one.
  terminalRow(t, terminal, compact, previous, live) {
    const pic = icon(terminal.program, 14, t.foreground);
    const parent = terminal.parent;
    const parentLabel = parent ? `父：${parent.tabName ? parent.tabName + " / " : ""}${parent.name} · ${parent.address}` : "";
    const up = previous ? 13 + (previous.parent ? 20 : 0) : 5;
    const row = h_flex()
      .relative()
      .id(`terminal-${terminal.address}`)
      .ml(46).pl(24).pr(8).rounded(6).h(26).flex_none().gap(0).items_center().text_size(12)
      .hover(s => s.bg(t.hover)).cursor_pointer()
      .tooltip(`${terminal.name} · ${terminal.address}${terminal.background ? " · 后台" : ""}`)
      .on_click(() => run("terminal.peek", { terminal: terminal.address }))
      .child(guide(t, -16))
      .child(div().absolute().left(8).top(-up).w(10).h(up + 13).border_l(1).border_b(1).border_color(t.border).rounded_bl(6))
      .when(Boolean(pic), el => el.child(div().mr(8).child(pic)))
      .child(div().flex_1().min_w(0).truncate().text_color(t.muted).child(terminal.name))
      .when(terminal.background, el => el.child(div().mr(5).text_size(10).text_color(t.dim).child("后台")))
      .child(this.status(t, terminal, compact, live));
    const result = [row];
    if (parent) result.push(h_flex().relative().id(`parent-${terminal.address}`).ml(46).pl(46).pr(8).h(20).flex_none().items_center()
      .text_size(10.5).text_color(t.dim).tooltip(parentLabel + (parent.live ? "" : " · 已结束"))
      .child(guide(t, -16))
      .child(div().flex_1().min_w(0).truncate().child(parentLabel)));
    return result;
  }

  // compact: a ! for blocked where a header already says "Needs you".
  // live: false inside a folded section, where nothing should keep animating.
  status(t, a, compact = false, live = true) {
    const color = t[a.status] ?? t.dim;
    if (a.status === "working") return live
      ? svg("mods/workspace-chrome/spinner.svg").size(12).mx(1).flex_none().text_color(t.working).spin(900)
      : div().size(7).mx(3).flex_none().rounded(4).bg(t.working);
    const id = `blocked-${a.address ?? a.id}`;
    if (a.status === "blocked" && compact) return div().id(id).size(14).flex_none().rounded(4).bg(t.blocked + "26").text_size(10.5).font_bold().text_color(t.blocked).flex().items_center().justify_center().when(live, pulse).child("!");
    if (a.status === "blocked") return div().id(id).flex_none().px(6).h(18).rounded(5).bg(t.blocked + "26").text_size(10.5).font_semibold().text_color(t.blocked).flex().items_center().when(live, pulse).child("Needs you");
    // Idle: a ring; done: a dot.
    if (a.status === "idle") return div().size(7).mx(3).flex_none().rounded(4).border(1.5).border_color(t.idle ?? t.dim);
    return div().size(7).mx(3).flex_none().rounded(4).bg(a.status === "done" ? color : t.dim + "00");
  }

  render(cx) {
    const t = theme();
    const collapsed = narrow();
    const list = agents();
    const now = Date.now();
    this.track(list, now);
    const pinned = shared(PINNED_TABS) ?? [];
    const allPanes = panes();
    const groups = buildGroups({ spaces: spaces(), agents: list, terminals: terminals(), panes: allPanes, pinned,
      sinceOf: a => this.since(a) });
    const tabs = groups.flatMap(g => g.spaces.flatMap(s => s.tabs));
    const tabCounts = new Map();
    for (const agent of list) tabCounts.set(agent.tab, (tabCounts.get(agent.tab) ?? 0) + 1);
    const leads = leadPanes(allPanes);
    const tabNames = new Map(tabs.map(tab => {
      const lead = leads.get(tab.id);
      return [tab.id, tabTitle(tabCounts.get(tab.id) > 1 ? { ...tab, named: false } : tab, lead)];
    }));
    const ordered = tabs.flatMap(tab => tab.terminals);
    setAgentOrder(ordered.map(terminal => terminal.address));
    const focus = focused();

    const colors = shared("space.colors") ?? {};
    const chevron = (id) => svg(`mods/workspace-chrome/chevron-${this.folded.has(id) ? "right" : "down"}.svg`).size(11).flex_none().text_color(t.dim);

    // Same quiet section label as "Spaces"; only the mark carries the status color.
    const statusHeader = (group, count, index) => {
      const urgent = group.status === "blocked";
      const mark = group.id === "pinned" ? svg("mods/workspace-chrome/pin.svg").size(11).flex_none().text_color(t.muted)
        : div().id(`mark-${group.id}`).size(6).mx(2).flex_none().rounded(3).bg(t[group.status] ?? t.idle ?? t.dim).when(urgent && this.folded.has(group.id), pulse);
      return h_flex().id(group.id).mt(index === 0 ? 0 : 12).pl(6).pr(8).h(26).flex_none().gap(6).items_center().rounded(6)
        .text_size(11.5).font_medium().cursor_pointer().tooltip(group.label).hover(s => s.bg(t.hover))
        .on_click((_e, cx) => this.toggleFold(group.id, cx))
        .child(h_flex().w(10).flex_none().items_center().justify_center().child(mark))
        .child(div().flex_1().min_w(0).truncate().text_color(urgent ? t.blocked : t.muted).child(group.label))
        .child(div().flex_none().text_size(11).text_color(t.dim).child(String(count)))
        .child(chevron(group.id));
    };

    // The avatar and its colors match this space's row in the Spaces list.
    const spaceHeader = (id, space, index) => {
      const color = colors[space.id] ?? "ansi6";
      const fill = color.startsWith("#") ? color : MARK[color] ?? t[color];
      const label = space.machine ? `${space.name} · ${space.machine}` : space.name;
      return h_flex().id(id).mt(index === 0 ? 4 : 8).ml(14).pl(8).pr(8).h(26).flex_none().gap(8).items_center().rounded(6)
        .text_size(12).font_medium().cursor_pointer().tooltip(label).hover(s => s.bg(t.hover))
        .on_click((_e, cx) => this.toggleFold(id, cx))
        .child(h_flex().size(16).flex_none().rounded(4).bg(fill).items_center().justify_center().text_size(9.5).font_bold().text_color("#ffffff").child([...space.name][0]?.toUpperCase() ?? "?"))
        .child(div().flex_1().min_w(0).truncate().text_color(t.muted).child(label))
        .child(div().flex_none().text_size(11).text_color(t.dim).child(String(space.tabs.length)))
        .child(chevron(id));
    };

    const tabRow = (tab, index, live) => {
      const open = this.expandedTabs.has(tab.id);
      const on = tab.id === focus?.tab;
      const pic = icon((tab.terminals.find(terminal => terminal.agent) ?? tab.terminals[0])?.program, 16, t.foreground);
      const pin = div().id(`pin-${tab.id}`).flex_none().p(2).rounded(4).text_color(tab.pinned ? t.muted : t.dim).cursor_pointer()
        .opacity(tab.pinned ? 1 : 0.5).transition("opacity", EASE)
        .tooltip(tab.pinned ? "取消置顶" : "置顶")
        .hover(s => s.bg(t.hover).text_color(t.foreground).opacity(1))
        .on_click((_e, cx) => {
          cx.stop_propagation();
          const next = new Set(shared(PINNED_TABS) ?? []);
          next.has(tab.id) ? next.delete(tab.id) : next.add(tab.id);
          setShared(PINNED_TABS, [...next]);
          cx.notify();
        }).child(svg("mods/workspace-chrome/pin.svg").size(12));
      return h_flex().relative().id(`tab-${tab.id}`).ml(38).mt(4).pl(8).pr(8).h(30).flex_none().rounded(8).items_center().gap(6)
        .cursor_pointer().when(!on, el => el.hover(s => s.bg(t.hover)))
        .on_click(() => run("tab.select", { id: tab.id }))
        // A layer rather than the row's bg: colors can't transition, opacity can.
        .child(div().id(`selected-${tab.id}`).absolute().top(0).bottom(0).left(0).right(0).rounded(8).bg(t.selected)
          .opacity(on ? 1 : 0).transition("opacity", { duration: 120, easing: "ease-out" }))
        .child(guide(t, -8, index === 0 ? -7 : -4))
        .when(Boolean(pic), el => el.child(div().id(`icon-${tab.id}`).mr(2).on_click((_e, cx) => { cx.stop_propagation(); this.toggleTab(tab.id, cx); }).child(pic)))
        .child(div().flex_1().min_w(0).truncate().text_color(t.foreground).child(tabNames.get(tab.id) ?? tab.name))
        .when(!tab.pinned && Boolean(tab.changedAt), el => el.child(div().flex_none().text_size(11).text_color(t.dim).child(duration(now - tab.changedAt))))
        .child(h_flex().id(`fold-${tab.id}`).h(18).px(3).gap(3).items_center().rounded(4).text_size(11)
          .text_color(t.dim).hover(s => s.bg(t.hover).text_color(t.foreground))
          .on_click((_e, cx) => { cx.stop_propagation(); this.toggleTab(tab.id, cx); })
          .when(!open, el => el.child(String(tab.terminals.length)))
          .child(svg(`mods/workspace-chrome/chevron-${open ? "down" : "right"}.svg`).size(11).flex_none()))
        .child(pin)
        .child(h_flex().flex_none().min_w(14).items_center().justify_center().child(this.status(t, tab, !tab.pinned, live)));
    };

    // Heights the folds animate to, from the same sizes the rows are built with:
    // terminal 26 (+20 with a parent label), tab 30+4, space 26+4 first or 26+8 after.
    const terminalsHeight = (tab) => tab.terminals.reduce((n, x) => n + 26 + (x.parent ? 20 : 0), 0);
    const tabHeight = (tab) => 34 + (this.expandedTabs.has(tab.id) ? terminalsHeight(tab) : 0);
    const tabsHeight = (space) => space.tabs.reduce((n, tab) => n + tabHeight(tab), 0);
    const spacesHeight = (group) => group.spaces.reduce((n, space, index) =>
      n + 26 + (index === 0 ? 4 : 8) + (this.folded.has(`${group.id}/space-${space.id}`) ? 0 : tabsHeight(space)), 0);

    const rows = collapsed ? ordered.map((terminal, i) => h_flex().id(`rail-${terminal.address}`).h(26).px(8).flex_none().items_center().gap(4)
      .tooltip(terminal.name).hover(s => s.bg(t.hover)).on_click(() => run("terminal.peek", { terminal: terminal.address }))
      .child(div().flex_1().min_w(0).whitespace_nowrap().text_right().text_color(t.muted).child(String(i + 1)))
      .child(h_flex().w(14).flex_none().items_center().justify_center().child(this.status(t, terminal, true))))
      : groups.flatMap((group, groupIndex) => {
        const groupOpen = !this.folded.has(group.id);
        return [statusHeader(group, group.spaces.reduce((n, s) => n + s.tabs.length, 0), groupIndex),
          reveal(`body-${group.id}`, groupOpen, spacesHeight(group), 0, group.spaces.flatMap((space, index) => {
            const id = `${group.id}/space-${space.id}`;
            const spaceOpen = groupOpen && !this.folded.has(id);
            return [spaceHeader(id, space, index),
              reveal(`body-${id}`, !this.folded.has(id), tabsHeight(space), 3, space.tabs.flatMap((tab, tabIndex) => {
                const open = this.expandedTabs.has(tab.id);
                return [tabRow(tab, tabIndex, spaceOpen),
                  reveal(`body-${tab.id}`, open, terminalsHeight(tab), 5, tab.terminals.flatMap((terminal, i, all) =>
                    this.terminalRow(t, terminal, !tab.pinned, all[i - 1], spaceOpen && open)))];
              }))];
          }))];
      });

    return v_flex().size_full().min_h(0).bg(t.chrome).border_t(1).border_color(t.border).text_size(13)
      .when(!collapsed, el => el.child(h_flex().h(31).pl(16).pr(10).flex_none().items_center().justify_between().text_size(11.5).text_color(t.dim)
        .child("Agents")
        .child(div().id("agents-layers").size(26).flex_none().flex().items_center().justify_center().tooltip("Status → Space → Tab → Terminals").child(svg("mods/workspace-chrome/layers.svg").size(14)))))
      .when(groups.length === 0 && !collapsed, el => el.child(div().px(12).text_size(12).text_color(t.dim)
        .child("No agent status yet. Agents show up here when they report their status. Older versions and agents inside tmux may not.")))
      .child(v_flex().id("ag-list").flex_1().min_h(0).px(collapsed ? 0 : 8).pb(14).overflow_y_scrollbar().mode("always").children(rows))
      .when(collapsed, el => el.child(h_flex().h(28).items_center().justify_center()
        .child(div().id("collapse").text_size(13).text_color(t.dim).hover(s => s.text_color(t.foreground)).on_click(toggleSidebar).child("»"))));
  }
}
