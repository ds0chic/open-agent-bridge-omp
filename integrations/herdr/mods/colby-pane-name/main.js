import { View, div } from "gpui-kit";
import { v_flex, h_flex, InputState, Input } from "gpui-base";
import { props, closeOverlay, theme, hc, run } from "herdr";

export default class PaneName extends View {
  init(_props, cx) {
    this.input = InputState.new({ value: props()?.value ?? "" });
    this.input.set_selected_range({ start: 0, end: (props()?.value ?? "").length });
    this.input.on("submit", (_e, cx) => this.save(cx));
    this.input.on("change", (_e, cx) => { this.error = ""; cx.notify(); });
    this.input.focus();
    cx.timer.after(300, () => this.input.focus());
    this.handle = cx.focus_handle();
    this.saving = false;
    this.error = "";
  }

  async save(cx) {
    if (this.saving) return;
    const name = this.input.value().trim();
    if (name.length > 80 || /[\u0000-\u001f\u007f]/.test(name)) {
      this.error = "名称最多 80 个字符，不能包含换行或控制字符";
      cx.notify();
      return;
    }
    this.saving = true;
    cx.notify();
    try {
      if (props().legacyName) {
        const result = await hc(["label", props().terminal, "colby.pane-name="]);
        if (result.code !== 0) throw new Error(result.stderr || result.stdout);
      }
      run("pane.rename", { pane: props().pane, name });
      closeOverlay(props().overlay);
    } catch (error) {
      this.error = String(error.message || error);
    } finally {
      this.saving = false;
      cx.notify();
    }
  }

  render() {
    const t = theme();
    const button = (id, text, action, primary = false) => h_flex().id(id).h(32).px(14).items_center().rounded(8)
      .border_1().border_color(primary ? t.solid : t.input).bg(primary ? t.solid : t.raised)
      .text_color(primary ? t.solid_foreground : t.foreground).text_size(12.5).font_medium().cursor_pointer()
      .hover(s => s.opacity(0.88)).on_click(action).child(text);
    return v_flex().id("pane-name-dialog").size_full().track_focus(this.handle)
      .on_key_down((e, cx) => { if (e.key === "escape") { closeOverlay(props().overlay); cx.stop_propagation(); } })
      .p(18).gap(12).bg(t.popover).text_color(t.foreground)
      .child(h_flex().items_center().child(div().flex_1().text_size(15).font_semibold().child("面板名称"))
        .child(div().text_size(11).text_color(t.dim).child("Esc")))
      .child(Input.new(this.input).w_full().h(36).flex_none().px(10).rounded(9).border_1().border_color(t.accent).bg(t.background).text_color(t.foreground))
      .child(div().text_size(11.5).text_color(t.dim).child("名称跟随终端；清空后使用自动标题"))
      .when(Boolean(this.error), el => el.child(div().text_size(12).text_color(t.blocked).child(this.error)))
      .child(h_flex().gap(8).justify_end()
        .child(button("pane-name-cancel", "取消", () => closeOverlay(props().overlay)))
        .child(button("pane-name-save", this.saving ? "保存中…" : "保存", (_e, cx) => this.save(cx), true)));
  }
}
