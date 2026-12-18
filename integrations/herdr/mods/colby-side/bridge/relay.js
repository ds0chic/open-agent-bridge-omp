// The remote relay in ~/herdr-bridge. relay.py runs it for as long as herdr-core
// runs and pushes its state over 127.0.0.1:47001; nothing here polls. The view
// starts relay.py when nothing answers, and again once if it goes away (herdr-core
// restarting); after that, 连接 starts it by hand.
import { exec, home, readTextFile } from "herdr";
import net from "net";

const PORT = 47001;

export async function startRelay() {
  const dir = `${home()}\\herdr-bridge`;
  const raw = await readTextFile(`${dir}\\relay.json`);
  if (raw == null) return; // A UI-only install has no configured relay.
  const config = JSON.parse(raw.replace(/^\uFEFF/, ""));
  const python = config.pythonw === undefined
    ? `${home()}\\AppData\\Local\\Programs\\Python\\Python313\\pythonw.exe` // legacy install
    : config.pythonw;
  if (typeof python !== "string" || !/^[a-z]:[\\/]/i.test(python) || !/[\\/]pythonw\.exe$/i.test(python))
    throw new Error("relay.json: pythonw must be an absolute local path to pythonw.exe");
  // One exec only: a failed/uncertain launch must not trigger another interpreter.
  return exec(python, [`${dir}\\relay.py`, "--detach"], { timeout: 15000 });
}

async function open() {
  try { return await net.connect("127.0.0.1", PORT); } catch { return null; }
}

// Calls onState("connecting" | "connected" | "down" | "off") on every change and
// resolves when the relay goes away. onSocket gets the socket, to send "reconnect".
// relay.py also repeats its state every 10 seconds. A read that fails (rather than
// ending) reopens the socket, so only a relay that is really gone shows as off.
export async function followRelay(onState, onSocket, start = true, onError = () => {}) {
  let socket = await open();
  if (!socket && start) { await startRelay(); socket = await open(); }
  let last = null;
  while (socket) {
    onSocket(socket);
    let rest = "";
    try {
      for (;;) {
        const bytes = await socket.read(256);
        if (bytes === null) { socket = null; break; }
        rest += String.fromCharCode(...bytes); // the states are ASCII words
        const lines = rest.split("\n");
        rest = lines.pop();
        const s = lines.length ? lines[lines.length - 1].trim() : null;
        if (s && s !== last) { last = s; onState(s); }
      }
    } catch (e) {
      onError(String(e?.message ?? e));
      try { socket.close(); } catch {}
      socket = await open();
    }
  }
  onSocket(null);
  onState("off");
}
