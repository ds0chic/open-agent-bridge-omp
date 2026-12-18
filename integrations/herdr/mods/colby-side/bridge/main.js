import { div } from "gpui-kit";
import { h_flex, v_flex } from "gpui-base";
import { nextCommand, openOverlay, run, shared } from "herdr";
import { poll } from "./bridge.js";
import { followRelay } from "./relay.js";
import { bridgeProblemCount } from "./classify.js";

export default class BridgeStatus {
  static active;

  constructor(cx) {
    BridgeStatus.active = this;
    this.watch(cx);
    cx.timer.every(10000, (cx) => this.watch(cx));
    this.relay = "starting"; // or a state pushed by relay.py: connecting, connected, down, off
    this.followRelay(cx, true);
    // The details popup asks for a reconnect here: a task it started itself would end with it.
    cx.spawn(async (cx) => { for (;;) if (await nextCommand() === "relay") this.clickRelay(cx); });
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

  close() {
    if (BridgeStatus.active === this) BridgeStatus.active = undefined;
  }

  watch(cx) {
    if (this.polling) return;
    this.polling = true;
    cx.spawn(async () => {
      try { await poll(); } finally { this.polling = false; }
    });
  }

  get count() {
    return bridgeProblemCount(shared("colby.bridge"), this.relay);
  }

  badge(t, narrow, count) {
    const label = `${count} bridge`;
    return h_flex().id("status-bridge").h(22).px(narrow ? 0 : 6).gap(4).flex_none()
      .justify_center().items_center().rounded(7).text_size(11.5).text_color(t.blocked)
      .when(narrow, el => el.w(12)).when(!narrow, el => el.bg(t.blocked + "22")).hover(s => s.bg(t.hover)).cursor_pointer()
      .accessibility_label(`${label} · Bridge details`).tooltip(`${label} · Bridge details`)
      .on_click(() => openOverlay({ mod: "colby-side", kind: "popup", width: 320, height: 240, props: { menu: "bridge" } }))
      .child(div().id("status-bridge-dot").size(6).flex_none().rounded_full().bg(t.blocked)
        .loop("opacity", { from: 0.45, to: 1, period: 1600 }))
      .when(!narrow, el => el.child(label));
  }

  details(t) {
    const snapshot = shared("colby.bridge");
    const relayDown = this.relay === "off" || this.relay === "down";
    return v_flex().id("bridge-details").size_full().p(12).gap(8).bg(t.popover).text_size(12).text_color(t.foreground)
      .child(div().font_semibold().child("Bridge"))
      .when(snapshot?.down === true, el => el.child(div().text_color(t.blocked).child(snapshot.port ? "无法读取本机 OAB Hub（端口 " + snapshot.port + "）。" : "请检查 bridge-alerts.json 配置。")))
      .when(snapshot?.problems > 0, el => el.child(div().child(`${snapshot.problems} 项协作问题`)))
      .when(relayDown, el => el.child(h_flex().id("status-relay").h(26).px(8).items_center().rounded(7).bg(t.raised)
        .text_color(t.blocked).hover(s => s.bg(t.hover)).cursor_pointer().tooltip(this.relayError ?? "重新连接远程中继")
        .on_click(() => run("colby-side.relay")).child("连接远程中继")))
      .child(v_flex().id("bridge-alerts").flex_1().min_h(0).gap(4).overflow_y_scrollbar().text_color(t.muted)
        .children((snapshot?.alerts ?? []).map(text => div().child(text))));
  }
}
