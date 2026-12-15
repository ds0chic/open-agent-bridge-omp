// Copied into the disposable hosted QA checkout only, not a product module.
use crate::state::{PanelState, WorkspaceTarget};
use std::{cell::RefCell, path::PathBuf};

const DRAFT: &str = "unsent-native-panel-draft";
thread_local! { static PROBE: RefCell<Option<Probe>> = const { RefCell::new(None) }; }
struct Probe {
    dir: PathBuf,
    conversation: String,
    selected: bool,
    seen_a: bool,
    seen_b: bool,
    had_connected: bool,
    disconnected: bool,
    reconnected: bool,
    submitted_a: bool,
    submitted_b: bool,
}
pub fn connection(connected: bool) {
    PROBE.with_borrow_mut(|slot| if let Some(p) = slot {
        if !connected && p.had_connected { p.disconnected = true; }
        if connected {
            p.had_connected = true;
            if p.disconnected { p.reconnected = true; }
        }
    });
}
pub fn before_frame(state: &mut PanelState, tx: &tokio::sync::mpsc::UnboundedSender<crate::state::UiAction>) {
    PROBE.with_borrow_mut(|slot| {
        if slot.is_none() {
            let Some(dir) = std::env::var_os("OAB_PANEL_QA_DIR") else { return };
            let Ok(conversation) = std::env::var("OAB_PANEL_QA_CONVERSATION") else { return };
            *slot = Some(Probe { dir: dir.into(), conversation, selected: false, seen_a: false,
                seen_b: false, had_connected: state.ws_connected, disconnected: false, reconnected: false,
                submitted_a: false, submitted_b: false });
        }
        let Some(p) = slot else { return };
        p.seen_a = false;
        p.seen_b = false;
        if !p.selected && state.ws_connected && state.conversations.iter().any(|c| c.conversation_id == p.conversation) {
            let action = state.select_conversation_node(p.conversation.clone());
            let target = WorkspaceTarget::Conversation { conversation_id: p.conversation.clone() };
            let key = state.draft_key(&target);
            state.drafts.insert(key, DRAFT.into());
            let _ = tx.send(action);
            p.selected = true;
        }
    });
}
pub fn painted(conversation: &str, text: &str, visible: bool) {
    if !visible { return; }
    PROBE.with_borrow_mut(|slot| if let Some(p) = slot {
        if conversation == p.conversation {
            p.seen_a |= text == "native-panel-before";
            p.seen_b |= text == "native-panel-after";
        }
    });
}
pub fn after_frame(state: &PanelState, ctx: &egui::Context) {
    PROBE.with_borrow_mut(|slot| {
        let Some(p) = slot else { return };
        if state.selected_conv_id.as_deref() != Some(p.conversation.as_str()) || !state.ws_connected { return }
        let target = WorkspaceTarget::Conversation { conversation_id: p.conversation.clone() };
        if state.drafts.get(&state.draft_key(&target)).map(String::as_str) != Some(DRAFT) { return }
        let phase = if p.seen_a && !p.submitted_a {
            p.submitted_a = true;
            "before"
        } else if p.seen_b && p.submitted_a && p.reconnected && !p.submitted_b {
            p.submitted_b = true;
            "after"
        } else { return };
        let bitmap = p.dir.join(format!("{phase}.bmp"));
        let evidence = p.dir.join(format!("{phase}.json"));
        let conversation = p.conversation.clone();
        ctx.request_screenshot(move |img| {
            let Some(path) = bitmap.to_str() else { return; };
            let Some(first) = img.pixels.first() else { return; };
            if img.size[0] < 300 || img.size[1] < 200 || img.pixels.iter().all(|px| px == first) { return; }
            if crate::write_color_image_bmp(path,&img).is_err() { return; }
            let record = serde_json::json!({"pid":std::process::id(),"phase":phase,
                "conversationId":conversation,"draftPreserved":true,"frameSize":img.size});
            let temp=evidence.with_extension("tmp");
            if std::fs::write(&temp,record.to_string()).is_ok() {
                let _=std::fs::rename(temp,evidence);
            }
        });
    });
}
