// Fake `grok agent --leader stdio`: answers initialize, then either reports the
// prompt as running on the queue (and never ends the turn) or refuses an
// unknown session, the way the real leader does.
import { createInterface } from "node:readline";

const mode = process.argv[2];
const send = (message) => process.stdout.write(`${JSON.stringify({ jsonrpc: "2.0", ...message })}\n`);
createInterface({ input: process.stdin }).on("line", (line) => {
  const message = JSON.parse(line);
  if (message.method === "initialize") {
    send({ id: message.id, result: { protocolVersion: 1 } });
    return;
  }
  const { sessionId, prompt } = message.params;
  if (mode === "unknown") {
    send({ id: message.id, error: { code: -32602, message: "Invalid params", data: `unknown session id: ${sessionId}` } });
    return;
  }
  send({ method: "_x.ai/queue/changed", params: { sessionId: "other", entries: [], runningText: prompt[0].text } });
  send({ method: "_x.ai/queue/changed", params: { sessionId, entries: [], runningText: prompt[0].text } });
});
