//! QA overlay only: copy under oab-server/tests after building exact product.
#![cfg(windows)]
use anyhow::{ensure, Context, Result};
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde_json::{json, Value};
use std::{env, fs::File, path::PathBuf, process::{Command, Stdio}, time::Duration};
use tokio::net::TcpStream;
use tokio_tungstenite::{tungstenite::Message, MaybeTlsStream, WebSocketStream};

const BASE: &str = "http://127.0.0.1:4999";
const ID: &str = "managed-receipt-qa";
const AID: &str = "client-omp-managed-receipt-qa";
const SID: &str = "ed2917de-5d85-4a6e-b6ff-47988fd409be";
type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn receive(ws: &mut Ws, kind: &str) -> Result<Value> {
    tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(frame) = ws.next().await {
            if let Message::Text(wire) = frame.context("fixture WS receive")? {
                let frame: Value = serde_json::from_str(&wire).context("fixture WS decode")?;
                if frame["type"] == kind {
                    return Ok(frame);
                }
            }
        }
        anyhow::bail!("fixture WS ended before expected event")
    }).await.context("fixture WS deadline")?
}

async fn get(client: &Client, path: &str) -> Result<Value> {
    Ok(client.get(format!("{BASE}{path}")).send().await?.error_for_status()?.json().await?)
}

async fn post(client: &Client, path: &str, value: Value) -> Result<Value> {
    let response = client.post(format!("{BASE}{path}")).json(&value).send().await?.error_for_status()?;
    if path == "/channel/messages" {
        ensure!(response.status().as_u16() == 201, "fixture message was not created");
        return Ok(response.json().await?);
    }
    Ok(Value::Null)
}

struct Coordinator(std::process::Child);
impl Drop for Coordinator {
    fn drop(&mut self) {
        if !matches!(self.0.try_wait(), Ok(Some(_))) {
            // This handle belongs only to the CLI subprocess we started.
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

#[tokio::test]
async fn managed_receipt_through_real_coordinator() -> Result<()> {
    let mode = env::var("QA_RECEIPT_MODE")?;
    ensure!(matches!(mode.as_str(), "lost" | "delayed"), "invalid receipt fixture mode");
    let delayed = mode == "delayed";
    let root = PathBuf::from(env::var_os("AGENT_BRIDGE_STATE_DIR").context("fixture root")?);
    let db = root.join("registry-v2.sqlite");
    ensure!(env::var_os("OAB_DB").as_deref() == Some(db.as_os_str()), "fixture DB mismatch");
    let expected_instance = env::var("QA_RECEIPT_INSTANCE")?;
    let candidate = env::var_os("QA_RECEIPT_BINARY").context("fixture candidate")?;
    let digest = env::var("QA_RECEIPT_SHA256")?;
    let client = Client::builder().no_proxy().timeout(Duration::from_millis(650)).build()?;
    let old = get(&client, "/health").await?;
    ensure!(old["status"] == "ok" && old["managedHub"]["instanceId"] == expected_instance,
        "managed fixture not enrolled");
    let registered = json!({"agentId":AID,"name":AID,"entryType":"client","identity":ID,
        "projectPath":root,"projectName":"qa","card":{"name":AID,"url":""},
        "clientInfo":{"clientName":"omp","clientVersion":"0"},"session":{"client":"omp","id":SID},
        "sessionStatus":"bound"});
    post(&client, "/agents/register", registered.clone()).await?;
    let (mut ws, _) = tokio::time::timeout(Duration::from_secs(3),
        tokio_tungstenite::connect_async("ws://127.0.0.1:4999/ws")).await??;
    ensure!(receive(&mut ws, "snapshot").await?["managedHubInstanceId"] == expected_instance,
        "snapshot is from different fixture");
    let claim = json!({"type":"identify_managed","identity":ID,"instanceId":expected_instance,
        "sessions":[{"agentId":AID,"client":"omp","nativeSessionId":SID}]});
    ws.send(Message::Text(claim.to_string().into())).await?;
    ensure!(receive(&mut ws, "identified_managed").await?["sessions"] == claim["sessions"],
        "fixture route not recognized");
    let saved = post(&client, "/channel/messages", json!({"fromAgentId":"receipt-qa-sender",
        "toAgentId":AID,"content":"Managed receipt fixture","identity":ID})).await?;
    let delivery = receive(&mut ws, "channel.message").await?;
    ensure!(delivery["data"]["messageId"] == saved["messageId"] &&
        delivery["managedReceipt"]["nativeSessionId"] == SID && saved["attemptCount"] == 1,
        "delivery does not match fixture");
    let proof = delivery["managedReceipt"]["proof"].as_str().context("fixture receipt missing")?;
    let ack = |state: &str| json!({"messageId":saved["messageId"],
        "conversationId":saved["conversationId"],"attemptCount":saved["attemptCount"],
        "actorId":AID,"actorType":"client","state":state,"managedReceiptProof":proof});
    let conversation = saved["conversationId"].as_str().context("fixture conversation missing")?;
    let path = format!("/channel/conversations/{conversation}?identity={ID}");
    let check = |view: Value, terminal: bool| -> Result<()> {
        let messages = view["messages"].as_array().context("fixture message list")?;
        let receipts = view["acknowledgements"].as_array().context("fixture receipt list")?;
        ensure!(messages.len() == 1 && messages[0]["messageId"] == saved["messageId"] &&
            messages[0]["attemptCount"] == 1, "fixture message was lost, replayed, or retried");
        ensure!(receipts.len() == if terminal { 2 } else { 1 }, "unexpected durable receipt count");
        for stage in ["delivered_to_bridge", "displayed_to_client"].into_iter().take(receipts.len()) {
            ensure!(receipts.iter().filter(|r| r["state"] == stage &&
                r["messageId"] == saved["messageId"] && r["actorId"] == AID &&
                r["attemptCount"] == 1).count() == 1, "missing unique durable fixture receipt");
        }
        Ok(())
    };
    post(&client, "/channel/ack", ack("delivered_to_bridge")).await?;
    check(get(&client, &path).await?, false)?;
    let stderr = root.join("receipt-coordinator.stderr");
    let mut child = Coordinator(Command::new(root.join("oab.exe"))
        .args(["upgrade-hub", "--backend-url", BASE, "--db"]).arg(&db)
        .arg("--binary").arg(candidate).arg("--sha256").arg(&digest).current_dir(&root)
        .stdin(Stdio::null()).stdout(Stdio::null()).stderr(File::create(&stderr)?).spawn()?);
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            ensure!(child.0.try_wait()?.is_none(), "coordinator exited before witnessed drain");
            let during = get(&client, "/health").await?;
            ensure!(during["managedHub"] == old["managedHub"], "instance changed with pending receipt");
            if during["status"] == "draining" { return Ok(()); }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    }).await.context("no witnessed draining phase")??;
    println!("receipt-coordinator: draining witnessed with persisted intermediate");
    if delayed {
        post(&client, "/channel/ack", ack("displayed_to_client")).await?;
    } else {
        // Disconnect only the fixture's own normal native route. Never replay.
        tokio::time::timeout(Duration::from_secs(1), ws.close(None)).await??;
    }
    drop(ws);
    let rc = tokio::time::timeout(Duration::from_secs(24), async {
        loop {
            if let Some(rc) = child.0.try_wait()? { return Ok::<_, std::io::Error>(rc); }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.context("coordinator finish deadline")??;
    let end = get(&client, "/health").await?;
    ensure!(end["managedHub"]["databaseId"] == old["managedHub"]["databaseId"],
        "ready database no longer matches fixture");
    let live = end["managedHub"]["instanceId"].as_str().context("ready fixture instance missing")?;
    let layout = oab_sys::hub_upgrade::Layout::for_db(&std::fs::canonicalize(&db)?)?;
    let deployment = layout.deployment()?.context("fixture deployment missing")?;
    ensure!(deployment.pending.is_none() && deployment.active_instance.as_deref() == Some(live),
        "ready fixture journal did not settle");
    let artifact = deployment.current.context("fixture deployed artifact missing")?;
    let baseline = env::var("QA_RECEIPT_BASELINE_SHA256")?;
    if live != expected_instance && (artifact.sha256 == digest || artifact.sha256 == baseline) {
        let instance: oab_sys::hub_upgrade::Instance =
            oab_sys::hub_upgrade::read_optional(&layout.instance())?.context("fixture owner missing")?;
        ensure!(instance.id.to_string() == live && instance.artifact == artifact &&
            instance.owner.is_current(instance.owner.pid), "fixture cleanup replacement owner not confirmed");
        // Record cleanup ownership even if the coordinator reports a rollback/failure.
        std::fs::write(root.join("receipt-confirmed-instance"), live)?;
    }
    ensure!(end["status"] == "ok", "fixture instance is not ready");
    if delayed {
        ensure!(rc.success() && live != expected_instance && artifact.sha256 == digest,
            "candidate did not become ready after terminal");
    } else {
        ensure!(!rc.success() && end["managedHub"] == old["managedHub"], "lost terminal did not leave old Hub ready");
        ensure!(std::fs::read_to_string(stderr)?.contains("could not drain; the previous Hub still accepts work"),
            "coordinator did not report ordinary drain refusal");
        post(&client, "/agents/register", registered).await?;
    }
    check(get(&client, &path).await?, delayed)?;
    println!("receipt-coordinator: {mode} durable receipt assertions passed");
    Ok(())
}
