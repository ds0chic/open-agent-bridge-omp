import { exec, panes, spaces, window, run } from "herdr";
import { resolvePath } from "./roots.js";
import { powershellArgs } from "./powershell.js";

const viewer = mod => mod === "files-plus" || mod === "preview-plus";
const pathKey = (path, on) => {
  if (!on && window().platform === "windows") {
    const normalized = resolvePath("/", path);
    return /^[a-z]:\//i.test(normalized) ? normalized[0].toLowerCase() + normalized.slice(1) : normalized;
  }
  const parts = [];
  for (const part of path.split("/")) {
    if (part === "..") parts.pop();
    else if (part && part !== ".") parts.push(part);
  }
  return "/" + parts.join("/");
};

// hc connect can exit on stdin EOF before returning a pending response.
const WINDOWS_QUERY = `param($request)
$p=[Diagnostics.Process]::new()
$p.StartInfo.FileName=(Get-Command hc -ErrorAction Stop).Source
$p.StartInfo.Arguments='connect'
$p.StartInfo.UseShellExecute=$false
$p.StartInfo.CreateNoWindow=$true
$p.StartInfo.RedirectStandardInput=$true
$p.StartInfo.RedirectStandardOutput=$true
$p.StartInfo.RedirectStandardError=$true
$p.StartInfo.StandardOutputEncoding=[Text.UTF8Encoding]::new($false)
try {
  [void]$p.Start()
  $p.StandardInput.WriteLine($request)
  $p.StandardInput.Flush()
  $reply=$p.StandardOutput.ReadLine()
  $p.StandardInput.Close()
  $p.WaitForExit()
  if ($p.ExitCode -ne 0) { throw $p.StandardError.ReadToEnd() }
  $reply
} finally { $p.Dispose() }`;

export async function findOpenFile(file, on, preferredSpace) {
  if (!panes().some(pane => viewer(pane.mod))) return null;
  const query = JSON.stringify({ jsonrpc: "2.0", id: "files-plus-open", method: "doc.get", params: { name: "herdr-app", ...(on ? { on } : {}) } });
  const result = window().platform === "windows"
    ? await exec("powershell", powershellArgs(WINDOWS_QUERY, [query]))
    : await exec("sh", ["-c", 'printf "%s\\n" "$1" | hc connect', "files-plus", query]);
  if (result.code !== 0) throw new Error("Cannot check open files");
  const reply = result.stdout.split("\n").filter(Boolean).map(line => JSON.parse(line)).find(value => value.id === "files-plus-open");
  if (reply?.error || !Array.isArray(reply?.result?.value?.spaces)) throw new Error("Cannot check open files");
  const qualify = id => on ? `${on}/${id}` : id;
  const livePanes = new Map(panes().map(pane => [pane.pane, pane]));
  const liveSpaces = spaces();
  const matches = [];
  for (const space of reply.result.value.spaces) {
    const spaceId = qualify(space.id), liveSpace = liveSpaces.find(value => value.id === spaceId);
    if (!liveSpace) continue;
    for (const tab of space.tabs || []) {
      const tabId = qualify(tab.id);
      if (!liveSpace.tabs.some(value => value.id === tabId)) continue;
      const visit = node => {
        const content = node.content, target = content?.props, pane = livePanes.get(qualify(node.id));
        if (pane?.tab === tabId && pane.mod === content?.mod && viewer(content?.mod)
          && (content.mod !== "files-plus" || target?.role === "preview")
          && typeof target?.file === "string" && (target.on || null) === (on || null) && pathKey(target.file, on) === pathKey(file, on)) {
          matches.push({ space: spaceId, tab: tabId, pane: pane.pane });
        }
        for (const child of node.children || []) visit(child);
      };
      visit(tab.root);
    }
  }
  return matches.find(match => match.space === preferredSpace) || matches[0] || null;
}

export function focusOpenFile(target) {
  run("space.select", { id: target.space });
  run("tab.select", { id: target.tab });
  const zoomed = panes().find(pane => pane.tab === target.tab && pane.zoomed && pane.pane !== target.pane);
  if (zoomed) run("pane.zoom", { pane: zoomed.pane });
  run("pane.focus", { pane: target.pane });
}
