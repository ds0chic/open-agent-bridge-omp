use crate::api_client::{maintenance_retry, ApiClient, HttpError};
use crate::state::{BroadcastBatchSummary, UiUpdate, WorkspaceRequest};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Keep only the latest unresolved intent per draft, in memory. The write
/// worker is serial; a UI retry after a lost reply reuses the exact key.
/// Successful submissions and edits start a new intent. Never replay on reconnect.
#[derive(Clone, Debug, Default)]
pub struct Submissions(Arc<Mutex<HashMap<String, Pending>>>);

#[derive(Debug)]
struct Pending {
    intent: serde_json::Value,
    key: String,
}

/// Release the key only once the active panel observes confirmation. A result
/// discarded after an A → B → A switch must not turn a retry into a new send.
#[derive(Clone, Debug)]
pub struct SubmissionKey {
    store: Submissions,
    id: String,
}

impl SubmissionKey {
    pub fn confirm(self, draft: &str) {
        let mut pending = self.store.0.lock().expect("submission keys");
        if pending.get(draft).is_some_and(|p| p.key == self.id) {
            pending.remove(draft);
        }
    }
}

impl Submissions {
    fn begin(
        &self,
        draft: &str,
        identity: &str,
        request: &WorkspaceRequest,
    ) -> Option<SubmissionKey> {
        let intent = match request {
            WorkspaceRequest::Send(r) => serde_json::json!(["send", identity, r]),
            WorkspaceRequest::Reply(r) => serde_json::json!(["reply", identity, r]),
        };
        let mut pending = self.0.lock().expect("submission keys");
        if let Some(previous) = pending.get(draft).filter(|p| p.intent == intent) {
            return Some(SubmissionKey {
                store: self.clone(),
                id: previous.key.clone(),
            });
        }
        let key = uuid::Uuid::new_v4().to_string();
        pending.insert(
            draft.to_owned(),
            Pending {
                intent,
                key: key.clone(),
            },
        );
        Some(SubmissionKey {
            store: self.clone(),
            id: key,
        })
    }
}

/// Submission and native delivery are distinct. A recorded failure still has a
/// conversation to inspect, and must never cause the panel to auto-submit again.
pub async fn submit(
    client: &ApiClient,
    identity: &str,
    request: WorkspaceRequest,
    revive_conv_id: Option<String>,
    draft_key: String,
) -> UiUpdate {
    let backend = client.base_url().to_owned();
    let fail = |error| UiUpdate::SendFailed {
        backend: backend.clone(),
        error,
    };
    let maintenance = |retry_after| UiUpdate::Maintenance {
        backend: backend.clone(),
        retry_after,
        finished_send: true,
        finished_wake: None,
    };
    let (submitted_text, submitted_reply) = match &request {
        WorkspaceRequest::Send(req) => (req.message.clone(), None),
        WorkspaceRequest::Reply(req) => (req.message.clone(), req.reply_to.clone()),
    };
    let (owner, submitted_from) = match &request {
        WorkspaceRequest::Send(req) => (req.identity.as_deref(), req.conversation_id.clone()),
        WorkspaceRequest::Reply(req) => (req.identity.as_deref(), req.conversation_id.clone()),
    };
    let owner = owner.unwrap_or(identity);
    if let Some(cid) = revive_conv_id {
        if let Err(e) = client.revive_conversation(&cid, owner).await {
            if let Some(wait) = maintenance_retry(&e) {
                return maintenance(wait);
            }
            return fail(format!("恢复归档失败，未提交消息：{e}"));
        }
    }
    let broadcast = matches!(&request, WorkspaceRequest::Send(r) if r.broadcast == Some(true));
    let key = client.submissions.begin(&draft_key, owner, &request);
    let id = key.as_ref().map(|k| k.id.as_str());
    let result = match &request {
        WorkspaceRequest::Send(req) => client.send_message(req, id).await,
        WorkspaceRequest::Reply(req) => client.reply_message(req, id).await,
    };
    let receipt = match result {
        Ok(r) if r.ok => r,
        Ok(_) => {
            if let Some(key) = key {
                key.confirm(&draft_key);
            }
            return fail("Hub 未接受提交，草稿已保留。".into());
        }
        Err(e) => {
            if let Some(wait) = maintenance_retry(&e) {
                return maintenance(wait);
            }
            // The hub answers 4xx before storing a direct message or reply. A broadcast
            // may be refused after some recipients were stored, so it stays unconfirmed.
            if !broadcast
                && e.downcast_ref::<HttpError>()
                    .is_some_and(|h| h.status.is_client_error())
            {
                if let Some(key) = key {
                    key.confirm(&draft_key);
                }
                return fail(format!("未发送，Hub 已拒绝：{e}。草稿已保留。"));
            }
            return fail(format!("提交未获确认：{e}。草稿已保留，请先核对记录。"));
        }
    };

    if let WorkspaceRequest::Send(req) = &request {
        if req.broadcast == Some(true) {
            let Some(sent) = receipt.sent_count else {
                return fail("广播结果不完整，请先核对记录。".into());
            };
            let failed = receipt.failed_count;
            if sent == 0 || failed > sent {
                return fail("广播未确认有效收件人，草稿已保留，请先核对记录。".into());
            }
            let skipped = match receipt.skipped.as_slice() {
                _ if receipt.replayed => {
                    "Hub 此前已记录这条广播，本次没有重发；当时如有未发送的会话，这里不再列出。".into()
                }
                [] => String::new(),
                [first, ..] => format!(
                    "另有 {} 个会话未发送：{}",
                    receipt.skipped.len(),
                    first["error"].as_str().unwrap_or("Hub 未说明原因")
                ),
            };
            return UiUpdate::SendRecorded {
                confirmation: key,
                submitted_text,
                submitted_reply,
                backend,
                submitted_from,
                draft_key,
                conversation_id: None,
                failed: failed > 0,
                broadcast_summary: Some(BroadcastBatchSummary {
                    timestamp_str: chrono::Local::now().format("%H:%M:%S").to_string(),
                    message_preview: req.message.chars().take(120).collect(),
                    sent_count: sent,
                    failed_count: failed,
                }),
                message: if failed > 0 {
                    format!(
                        "已提交 {sent} 条广播，其中 {failed} 条投递失败。请核对回执，勿重复广播。{skipped}"
                    )
                } else {
                    format!("已提交 {sent} 条广播，送达以回执为准。{skipped}")
                },
            };
        }
    }

    let Some(message) = receipt.message else {
        return fail("缺少对话编号，草稿已保留，请先核对记录。".into());
    };
    if message.conversation_id.is_empty()
        || submitted_from
            .as_ref()
            .is_some_and(|id| id != &message.conversation_id)
    {
        return fail("对话编号不匹配，草稿已保留，请先核对记录。".into());
    }
    // V2 may omit deliveryState. Never turn an unfamiliar or uncertain
    // explicit V4 receipt into a green result that erases the draft.
    let failed = !matches!(
        receipt.delivery_state.as_deref(),
        None | Some(
            "queued"
                | "dispatched"
                | "delivered_to_bridge"
                | "accepted"
                | "native_inserted"
                | "displayed"
                | "displayed_to_client"
                | "answered"
                | "delivered"
        )
    );
    let kind = match request {
        WorkspaceRequest::Send(_) => "消息",
        WorkspaceRequest::Reply(_) => "回复",
    };
    UiUpdate::SendRecorded {
        confirmation: key,
        submitted_text,
        submitted_reply,
        backend,
        submitted_from,
        conversation_id: Some(message.conversation_id),
        broadcast_summary: None,
        failed,
        draft_key,
        message: if failed {
            format!("{kind}已记录，但投递回执异常。草稿已保留，请先查询状态，勿重复提交。")
        } else {
            format!("{kind}已提交，送达以回执为准。")
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use oab_protocol::api::{ReplyRequest, SendRequest};

    #[test]
    fn peer_send_and_reply_receive_stable_submission_keys() {
        let store = Submissions::default();

        let send_req = WorkspaceRequest::Send(SendRequest {
            target: Some("peer-alpha::agent-1".into()),
            message: "hello peer".into(),
            ..Default::default()
        });
        let k1 = store
            .begin("draft-send", "global", &send_req)
            .expect("peer send must get a SubmissionKey");
        let k2 = store
            .begin("draft-send", "global", &send_req)
            .expect("identical peer send retry must reuse SubmissionKey");
        assert_eq!(k1.id, k2.id);

        let reply_req = WorkspaceRequest::Reply(ReplyRequest {
            to: Some("peer-alpha::agent-1".into()),
            conversation_id: Some("conv-1".into()),
            reply_to: Some("msg-1".into()),
            message: "reply peer".into(),
            ..Default::default()
        });
        let r1 = store
            .begin("draft-reply", "global", &reply_req)
            .expect("peer reply must get a SubmissionKey");
        let r2 = store
            .begin("draft-reply", "global", &reply_req)
            .expect("identical peer reply retry must reuse SubmissionKey");
        assert_eq!(r1.id, r2.id);
        assert_ne!(k1.id, r1.id);
    }
}
