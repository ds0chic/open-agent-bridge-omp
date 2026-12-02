import { View, div, svg } from "gpui-kit";
import { h_flex } from "gpui-base";
import { spaces, agents, theme, run, window, keys, shared } from "herdr";
import { poll } from "./bridge.js";
import { followRelay } from "./relay.js";

export default class WorkspaceStatus extends View {
  init(_props, cx) {
    this.watch(cx);
    cx.timer.every(10000, (cx) => this.watch(cx));
    this.relay = "starting"; // or a state pushed by relay.py: connecting, connected, down, off
    this.followRelay(cx, true);
  }

  // Follows relay.py's pushed state; starts it if nothing answers. When it goes away
  // (herdr-core restarted) it is started once more; after that only 连接 starts it.
  followRelay(cx, start) {
    if (this.relayFollowing) return;
    this.relayFollowing = true;
    const once = this.relayLost !== true;
    cx.spawn(async (cx) => {
      try {
        await followRelay((s) => { this.relay = s; if (s === "connected") this.relayLost = false; cx.notify(); }, (sock) => { this.relaySocket = sock; }, start,
          (e) => { this.relayError = e; });
      } catch { this.relay = "off"; }
      this.relayFollowing = false;
      cx.notify();
      if (once && this.relay === "off" && start) { this.relayLost = true; this.followRelay(cx, true); }
    });
  }

  clickRelay(cx) {
    if (this.relay === "off") { this.relay = "starting"; cx.notify(); this.followRelay(cx, true); }
    else if (this.relay === "down" && this.relaySocket) this.relaySocket.write("reconnect\n").catch(() => {});
  }

  relayButton(t) {
    const r = this.relay;
    const text = r === "connected" ? "已连接" : r === "starting" || r === "connecting" ? "连接中…" : "连接";
    const color = r === "connected" ? t.done : r === "starting" || r === "connecting" ? t.dim : t.blocked;
    return h_flex().id("status-relay").h(20).px(8).gap(6).items_center().rounded(5).border(1).border_color(color).text_color(color).hover(s => s.bg(t.hover))
      .on_click((_e, cx) => this.clickRelay(cx))
      .child(div().size(6).flex_none().rounded(3).bg(color)).child(`远程中继 ${text}`);
  }

  watch(cx) {
    if (this.polling) return;
    this.polling = true;
    cx.spawn(async () => {
      try { await poll(); } finally { this.polling = false; }
    });
  }

  // The palette key as actually bound, not a hardcoded one; without a
  // binding the hint stays useful ("commands") instead of lying.
  hint(t) {
    const mac = window()?.platform === "macos";
    const mod = { cmd: mac ? "⌘" : "Ctrl+", ctrl: mac ? "⌃" : "Ctrl+", shift: mac ? "⇧" : "Shift+", alt: mac ? "⌥" : "Alt+", option: mac ? "⌥" : "Alt+" };
    const b = keys().find((k) => k.section === "global" && k.action === "app.palette");
    const parts = b && b.keys.endsWith("--") ? [...b.keys.slice(0, -2).split("-"), "-"] : b?.keys.split("-");
    const key = parts && parts.map((p) => mod[p.toLowerCase()] ?? p.toUpperCase()).join("");
    return key ?? null;
  }

  render() {
    const t = theme();
    const space = spaces().find(s => s.active);
    const list = agents();
    const count = status => list.filter(a => a.status === status).length;
    const needs = count("blocked"), working = count("working"), done = count("done"), idle = count("idle");
    const key = this.hint(t);
    const bridge = shared("colby.bridge");
    const label = (icon, text) => h_flex().gap(6).items_center().child(svg(`mods/workspace-chrome/${icon}.svg`).size(13).flex_none()).child(div().max_w(220).truncate().child(text));
    const stat = (mark, n, text, color) => h_flex().gap(5).items_center().text_color(color).child(mark).child(`${n} ${text}`);
    const dot = color => div().size(6).flex_none().rounded(3).bg(color);
    return h_flex().size_full().px(14).gap(16).items_center().bg(t.chrome).border_t(1).border_color(t.border).text_size(11.8).text_color(t.dim)
      .child(label(space?.machine ? "server" : "monitor", space?.machine ?? "This computer"))
      .when(Boolean(space?.branch), el => el.child(label("branch", space.branch)))
      .when(list.length > 0, el => el.child(div().w(1).h(12).flex_none().bg(t.border)))
      // Most urgent first; a state with nobody in it says nothing.
      .when(needs > 0, el => el.child(stat(dot(t.blocked).id("status-blocked").loop("opacity", { from: 0.45, to: 1, period: 1600 }), needs, "needs you", t.blocked)))
      .when(done > 0, el => el.child(stat(dot(t.done), done, "done", t.muted)))
      .when(working > 0, el => el.child(stat(svg("mods/workspace-chrome/spinner.svg").size(11).flex_none().text_color(t.working).spin(900), working, "working", t.muted)))
      .when(idle > 0, el => el.child(stat(dot(t.input), idle, "idle", t.dim)))
      .child(div().flex_1())
      .when(bridge?.problems > 0, el => el.child(h_flex().id("status-bridge").h(20).px(6).gap(5).items_center().text_color(t.blocked)
        .child(dot(t.blocked).id("status-bridge-dot").loop("opacity", { from: 0.45, to: 1, period: 1600 })).child(`${bridge.problems} bridge`)))
      .when(Boolean(bridge?.down), el => el.child(div().child("bridge offline")))
      .child(this.relayButton(t))
      .child(h_flex().id("palette").h(20).px(6).gap(6).items_center().rounded(5).hover(s => s.bg(t.hover).text_color(t.foreground))
        .on_click(() => run("app.palette"))
        .when(Boolean(key), el => el.child(div().text_size(11).child(key)))
        .child("commands"));
  }
}
