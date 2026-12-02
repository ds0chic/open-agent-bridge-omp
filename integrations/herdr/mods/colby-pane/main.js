// Personal pane header: double-click a title to name its terminal.

import { View, div, svg, image } from "gpui-kit";
import { h_flex } from "gpui-base";
import { panes, terminals, props, run, theme, home, openOverlay, focused, layout } from "herdr";

const EASE = { duration: 120, easing: "ease-out" };
// Four 20px buttons, three 8px gaps, and the 8px gap before them.
const ACTIONS_WIDTH = 112;

function icon(p, size, color) {
  if (!p?.icon) return null;
  return p.tint ? svg(p.icon).size(size).flex_none().text_color(color) : image(p.icon).w(size).h(size).flex_none();
}

function folder(cwd) {
  if (!cwd) return "";
  const h = home();
  return cwd === h ? "~" : cwd.startsWith(h + "/") ? "~" + cwd.slice(h.length) : cwd;
}

function paneFrame(node) {
  if (!node || node.hidden) return null;
  if (node.content?.tab && node.content.pane) return node.content.pane;
  let children = node.children ?? [];
  if (node.type === "stack") {
    const visible = children.filter(child => !child.hidden);
    children = [visible.find(child => child.id === node.active) ?? visible[0]];
  }
  for (const child of children) {
    const frame = paneFrame(child);
    if (frame) return frame;
  }
  return null;
}

export default class Pane extends View {
  init() { this.hovered = false; }

  me() {
    return panes().find((p) => p.pane === props()?.pane);
  }

  button(t, id, icon, command, args) {
    return div()
      .id(id)
      .p(3)
      .rounded(4)
      .text_color(t.dim)
      .hover((s) => s.bg(t.hover).text_color(t.foreground))
      .on_click((_e, cx) => {
        cx.stop_propagation();
        run(command, args);
      })
      .child(svg(`mods/colby-pane/${icon}.svg`).size(14));
  }

  render(cx) {
    const t = theme();
    const p = this.me();
    if (!p) return div();
    const customName = terminals().find(t => t.address === p.terminal)?.labels?.["colby.pane-name"];
    const name = p.name || customName || ((p.program?.agent || p.program?.shell) && p.program.name) || p.title || p.program?.name || "shell";
    const pic = icon(p.program, 14, t.dim);
    const st = p.status;
    const pane = p.pane;
    const on = focused()?.pane === pane;
    const bottom = paneFrame(layout())?.header?.position === "bottom";
    return h_flex()
      .id(`pane-head-${pane}`)
      .size_full()
      .px(10)
      .gap(8)
      .items_center()
      .bg(t.background)
      .when(bottom, el => el.border_t(1))
      .when(!bottom, el => el.border_b(1))
      .border_color(t.border)
      .text_size(12)
      .on_hover((hovered, cx) => { this.hovered = hovered; cx.notify(); })
      .on_click(() => run("pane.focus", { pane }))
      .when(Boolean(pic), (el) => el.child(pic))
      .child(div().id(`pane-name-${pane}`).flex_none().truncate().max_w(260).font_medium().text_color(t.foreground)
        .opacity(on ? 1 : 0.62).transition("opacity", EASE)
        .tooltip("双击重命名；清空恢复自动标题")
        .on_mouse_down("left", (e, cx) => {
          if (e.click_count !== 2 || !p.terminal) return;
          cx.stop_propagation();
          openOverlay({ mod: "colby-pane-name", kind: "dialog", width: 420, height: 210,
            props: { pane: p.pane, terminal: p.terminal, value: p.name || customName || "", legacyName: customName } });
        }).child(name))
      .child(div().flex_1().truncate().text_color(t.dim).child(folder(p.cwd)))
      .when(st === "working", el => el.child(svg("mods/workspace-chrome/spinner.svg").size(12).flex_none().text_color(t.working).spin(900)))
      .when(st === "blocked", el => el.child(div().id(`pane-blocked-${pane}`).flex_none().px(6).h(18).flex().items_center().rounded(5).bg(t.blocked + "26").text_size(10.5).font_semibold().text_color(t.blocked)
        .loop("opacity", { from: 0.55, to: 1, period: 1600 }).child("Needs you")))
      .when(st === "done", el => el.child(div().size(7).flex_none().rounded(4).bg(t.done)))
      // Always mounted so the buttons can slide in; ml(-8) cancels the row gap at width 0.
      .child(div().id(`ph-actions-${pane}`).flex_none().ml(-8).w(this.hovered ? ACTIONS_WIDTH : 0).overflow_hidden()
        .opacity(this.hovered ? 1 : 0).transition("width", EASE).transition("opacity", EASE)
        .child(h_flex().flex_none().w(ACTIONS_WIDTH).pl(8).gap(8).items_center()
          .child(this.button(t, `ph-r-${pane}`, "split-right", "pane.split", { direction: "right", pane }))
          .child(this.button(t, `ph-d-${pane}`, "split-down", "pane.split", { direction: "down", pane }))
          .child(this.button(t, `ph-z-${pane}`, p.zoomed ? "unzoom" : "zoom", "pane.zoom", { pane }))
          .child(this.button(t, `ph-x-${pane}`, "close", "pane.close", { pane }))));
  }
}
