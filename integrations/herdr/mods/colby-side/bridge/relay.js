// The remote relay in ~/herdr-bridge. relay.py runs it for as long as herdr-core
// runs and pushes its state over 127.0.0.1:47001; nothing here polls. The view
// starts relay.py when nothing answers, and again once if it goes away (herdr-core
// restarting); after that, 连接 starts it by hand.
import { exec, home } from "herdr";
import net from "net";

const PORT = 47001;

export function startRelay() {
  // --detach returns once relay.py answers, and leaves it running with no window.
  const python = `${home()}\\AppData\\Local\\Programs\\Python\\Python313\\pythonw.exe`;
  return exec(python, [`${home()}\\herdr-bridge\\relay.py`, "--detach"], { timeout: 15000 });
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
