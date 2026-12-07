// Lazy tree and read-only preview adapted from Herdr files.
import { View, div, svg } from "gpui-kit";
import { v_flex, h_flex, Editor, EditorState } from "gpui-base";
import { spaces, panes, focused, exec, readTextFile, watchFolder, window as appWindow, props, shared, setShared, run, openOverlay, layout, notify } from "herdr";
import { workspaceOf, describeRoots, reloadWorkspace, dirname, basename, joinPath, label, rootOf, relativePath, contains, windowsFolder } from "./roots.js";
import { captureTarget, installed, REVISION, menuLayout, menuItems } from "./actions.js";
import { appearance, sourceStyle } from "./appearance.js";
import { visibleRows, retainClosingRows, TreeView, RowChunk, CHUNK_SIZE, FOLDER_MOTION } from "./tree.js";
import { metrics, calibrationProbe, viewport, zoom, dialogLayout } from "./metrics.js";
import { panelWidth, fittedWidth, shouldFit, findNode } from "./fit.js";
import { dragMove } from "./drag.js";
import { OPEN_LOCATION, openLocation } from "./preferences.js";
import { findOpenFile, focusOpenFile } from "./open-files.js";
import { powershellArgs } from "./powershell.js";
import { repoStatus } from "./repo-status.js";

const PER_FOLDER = 500, TOTAL = 5000;
const LANG = { ts: "js", tsx: "js", mts: "js", cts: "js", jsx: "js", mjs: "js", toml: "yaml", jsonc: "json", svelte: "html", vue: "html", md: "markdown" };
const RICH = /\.(md|markdown|png|jpe?g|webp|svg|pdf)$/i;
const collator = globalThis.Intl?.Collator ? new globalThis.Intl.Collator() : { compare: (a, b) => a.localeCompare(b) };
const same = (a, b) => JSON.stringify(a) === JSON.stringify(b);
const statusDue = (scan, now, dirtyAt, urgentAt) => !scan || scan.started < urgentAt || now >= scan.pollAt || (scan.started < dirtyAt && now >= scan.watchAt);

export function changedDirectories(paths, roots, expanded) {
  const directories = new Set(); let git = false;
  for (const source of paths) for (const root of roots) {
    const base = contains(root.path, source) ? root.path : root.physical;
    if (!base || (base !== root.path && !contains(base, source))) continue;
    const relative = source.slice(base.length).replace(/\\/g, "/").replace(/^\/+/, "");
    if (relative === ".git" || relative.startsWith(".git/")) {
      if (/^\.git\/(HEAD|index|packed-refs|refs(?:\/.*)?)$/.test(relative) && !relative.endsWith(".lock")) git = true;
      continue;
    }
    git = true;
    // A watch that overflowed reports its root. Reload all expanded folders under it.
    if (!relative) {
      for (const folder of expanded) if (contains(root.path, folder)) directories.add(folder);
      continue;
    }
    const slash = relative.lastIndexOf("/");
    const parent = slash === -1 ? root.path : joinPath(root.path, relative.slice(0, slash));
    if (expanded.has(parent)) directories.add(parent);
    const folder = joinPath(root.path, relative);
    if (expanded.has(folder)) directories.add(folder);
  }
  return { paths: directories, git };
}

export function location(previous) {
  const space = spaces().find(s => s.active), f = focused();
  const pane = f?.pane ? panes().find(p => p.pane === f.pane) : null;
  const preview = ["files-plus", "preview-plus"].includes(pane?.mod);
  const cwd = (f?.space === space?.id ? pane?.cwd || f?.cwd || (preview && previous?.space === space.id ? previous.cwd : null) : null) || space?.folder;
  const on = f && space && f.space === space.id && f.pane === null && f.terminal ? (f.terminal.includes("/") ? f.terminal.split("/")[0] : null) : space?.machine ?? null;
  const entry = workspaceOf(space?.id);
  return { space: space?.id, cwd, on, entry, key: entry ? JSON.stringify([space.id, entry.folders]) : JSON.stringify([space?.id, cwd, on]) };
}

export async function directory(path, on) {
  if (windowsFolder(path, on)) {
    const r = await exec("powershell", powershellArgs("param($p) @(Get-ChildItem -LiteralPath $p -Force | Where-Object Name -ne '.git' | Select-Object -First 501 | ForEach-Object { @{ name=$_.Name; dir=($_.PSIsContainer -and -not ($_.Attributes -band [IO.FileAttributes]::ReparsePoint)) } }) | ConvertTo-Json -Compress", [path]), { on });
    if (r.code !== 0) throw new Error(r.stderr || "Cannot list this folder");
    const result = JSON.parse(r.stdout || "[]");
    return Array.isArray(result) ? result : [result];
  }
  const script = 'n=0; for p in "$1"/* "$1"/.[!.]* "$1"/..?*; do [ -e "$p" ] || [ -L "$p" ] || continue; name=${p##*/}; [ "$name" = .git ] && continue; if [ -d "$p" ] && [ ! -L "$p" ]; then kind=d; else kind=f; fi; printf "%s\\0%s\\0" "$kind" "$name"; n=$((n+1)); [ "$n" -gt 500 ] && break; done; test -d "$1"';
  const r = await exec("sh", ["-c", script, "files-plus", path], { on });
  if (r.code !== 0) throw new Error(r.stderr || "Cannot list this folder");
  const fields = r.stdout.split("\0"), out = [];
  for (let i = 0; i + 1 < fields.length; i += 2) out.push({ name: fields[i + 1], dir: fields[i] === "d" });
  return out;
}

export class FilesPanel extends View {
  location() {
    const loc = location(this.browsingLocation);
    this.browsingLocation = loc;
    return loc;
  }
  initPanel(cx) {
    this.entries = new Map(); this.folders = new Set(); this.pending = new Map(); this.watches = new Map(); this.marks = {};
    this.entryCount = 0; this.limits = new Set(); this.treeVersion = 0; this.chunks = []; this.gitStatus = new Map();
    this.windowActive = appWindow()?.active !== false;
    this.look = appearance();
    this.lookKey = JSON.stringify(this.look);
    this.treeView = cx.new(TreeView, { chunks: [], panel: this, look: this.look });
    this.revision = shared(REVISION);
    this.refresh(cx);
    cx.timer.every(500, cx => this.refreshIfDue(cx));
  }
  refreshIfDue(cx) {
    const active = appWindow()?.active !== false;
    const refocused = active && !this.windowActive, now = Date.now();
    this.windowActive = active;
    if (refocused) {
      if (!this.watches.size) {
        this.directoryPollAt = 0;
        this.urgentAt = now + 1;
      } else {
        this.urgentAt = Math.max(this.urgentAt, this.dirtyAt);
      }
    }
    if (!active || this.visible === false || this.loading !== null || this.changeTimer) return;
    const recover = now >= this.directoryPollAt, paths = this.changedFolders;
    if (recover || paths.size || this.rootInfo?.some(({ top }) => top && statusDue(this.gitStatus.get(top), now, this.dirtyAt, this.urgentAt))) {
      this.changedFolders = new Set();
      this.refresh(cx, { paths: recover ? undefined : paths, recover });
    }
  }
  stopWatches() {
    for (const watch of this.watches?.values() ?? []) watch.pending?.cancel();
    this.watches?.clear();
  }
  watch(path, cx) {
    if (this.on || this.watches.has(path)) return;
    const watch = {};
    this.watches.set(path, watch);
    cx.spawn(async cx => {
      try {
        while (this.watches.get(path) === watch) {
          watch.pending = watchFolder(path);
          const paths = await watch.pending;
          if (paths.length && this.watches.get(path) === watch) this.queueChanges(paths, cx);
        }
      } catch { if (this.watches.get(path) === watch) this.watches.delete(path); }
    });
  }
  queueChanges(paths, cx) {
    const changes = changedDirectories(paths, this.rootInfo, this.folders);
    if (!changes.git) return;
    for (const path of changes.paths) this.changedFolders.add(path);
    this.dirtyAt = Date.now() + 1;
    if (this.changeTimer) return;
    const generation = this.generation;
    this.changeTimer = true;
    cx.timer.after(200, cx => {
      if (generation !== this.generation) return;
      this.changeTimer = false;
      this.refreshIfDue(cx);
    });
  }
  watchConfig(id, file, cx) {
    const key = file ? `${id}:${file}` : null;
    if ((this.configWatch?.key ?? null) === key) return;
    this.configWatch?.pending?.cancel();
    this.configWatch = null;
    if (!file) return;
    const watch = this.configWatch = { key };
    cx.spawn(async cx => {
      try {
        await reloadWorkspace(id).catch(() => null);
        cx.notify();
        while (this.configWatch === watch) {
          watch.pending = watchFolder(dirname(file));
          const paths = await watch.pending;
          if (this.configWatch !== watch) return;
          if (paths.some(path => path === file || path.replace(/^\/private\/tmp\//, "/tmp/") === file)) {
            await reloadWorkspace(id).catch(() => null);
            if (this.configWatch === watch) this.refresh(cx, { describe: true });
          }
        }
      } catch { if (this.configWatch === watch) this.configWatch = null; }
    });
  }
  current(context, loc = this.location()) { return this.context === context && (this.role === "preview" ? context !== null : loc.key === context); }
  dropFolder(path) {
    this.entryCount -= this.entries.get(path)?.length || 0;
    const removed = this.entries.delete(path), limited = this.limits.delete(path);
    this.pending.delete(path); this.limited = this.limits.size > 0;
    return removed || limited;
  }
  async loadFolder(path, context) {
    if (!this.current(context) || !this.folders.has(path)) return false;
    const entries = this.entries, pending = this.pending, request = {};
    pending.set(path, request);
    try {
      const list = await directory(path, this.on);
      if (entries !== this.entries || pending.get(path) !== request || !this.current(context) || !this.folders.has(path)) return false;
      const used = this.entryCount - (this.entries.get(path)?.length || 0);
      const next = list.slice(0, Math.max(0, Math.min(PER_FOLDER, TOTAL - used))).sort((a, b) => Number(b.dir) - Number(a.dir) || collator.compare(a.name, b.name));
      if (!same(this.entries.get(path), next)) { this.entries.set(path, next); this.entryCount = used + next.length; this.treeVersion++; }
      if (list.length > next.length) this.limits.add(path); else this.limits.delete(path);
      for (const child of [...this.folders]) if (child !== path && dirname(child) === path && !next.some(entry => entry.dir && joinPath(path, entry.name) === child)) {
        for (const folder of [...this.folders]) if (contains(child, folder)) { this.folders.delete(folder); this.dropFolder(folder); }
      }
      this.limited = this.limits.size > 0;
      return true;
    } catch (error) {
      if (entries === this.entries && pending.get(path) === request && this.current(context)) throw error;
      return false;
    } finally { if (pending.get(path) === request) pending.delete(path); }
  }
  refresh(cx, options = {}) {
    const loc = this.location(), context = loc.key, now = Date.now();
    const visiting = context !== this.context;
    if (visiting) {
      this.context = context; this.spaceId = loc.space; this.root = loc.cwd; this.on = loc.on; this.workspace = loc.entry;
      this.entries = new Map(); this.folders = new Set(loc.entry ? loc.entry.folders.map(f => f.path) : loc.cwd ? [loc.cwd] : []);
      this.pending = new Map(); this.marks = {}; this.rootInfo = null; this.stopWatches(); this.show(null); this.error = null; this.loading = null;
      this.generation = {}; this.entryCount = 0; this.limits.clear(); this.gitStatus.clear(); this.changedFolders = new Set(); this.changeTimer = false;
      this.dirtyAt = 0; this.urgentAt = now + 1;
      this.refreshAgain = null; this.treeVersion++; this.selectedFile = null;
      this.closingKeys = new Set(); this.exitTimer = null; this.fresh = new Set(); this.revealPath = null;
      this.manualWidthSpace = null; this.lastRequestedWidth = null; this.resizePending = null; this.fitSignature = null; this.fitCause = "user";
    }
    if (options.urgent) this.urgentAt = now + 1;
    this.watchConfig(loc.space, loc.entry?.file, cx);
    if (this.loading === context) {
      const queued = this.refreshAgain;
      this.refreshAgain = queued ? {
        paths: queued.paths && options.paths ? new Set([...queued.paths, ...options.paths]) : undefined,
        describe: queued.describe || options.describe,
        recover: queued.recover || options.recover,
      } : options;
      return;
    }
    this.syncTree(cx, loc);
    if (!loc.cwd && !loc.entry) { this.directoryPollAt = Infinity; return; }
    if (!options.paths) this.directoryPollAt = now + (loc.on ? 10000 : 60000);
    const generation = this.generation, before = this.treeVersion, oldError = this.error, oldLimited = this.limited;
    this.loading = context; this.refreshAgain = null;
    cx.spawn(async cx => {
      try {
        const roots = !this.rootInfo || options.describe || (options.recover && this.rootInfo.some(root => !root.exists || !root.top))
          ? await describeRoots(loc.entry?.folders || [{ path: loc.cwd }], loc.on) : this.rootInfo;
        if (!this.current(context) || generation !== this.generation) return;
        const rootsChanged = roots !== this.rootInfo && !same(roots, this.rootInfo);
        if (rootsChanged) this.treeVersion++;
        this.rootInfo = roots;
        for (const [path, watch] of this.watches) if (!roots.some(root => root.path === path && root.exists)) {
          this.watches.delete(path);
          watch.pending?.cancel();
        }
        for (const root of roots) if (root.exists) this.watch(root.path, cx);
        // Drop entries for folders removed on disk so their budget can be reused.
        const queue = [...(options.paths || this.folders)], listing = queue.length > 0;
        let readError = null;
        await Promise.all(Array.from({ length: Math.min(4, queue.length) }, async () => {
          while (queue.length && generation === this.generation) {
            const path = queue.shift(), root = rootOf(path, roots);
            if (!this.folders.has(path)) continue;
            if (!root || root.exists === false) { this.dropFolder(path); continue; }
            try { await this.loadFolder(path, context); }
            catch (error) {
              if (generation !== this.generation) return;
              if (this.dropFolder(path)) this.treeVersion++;
              if (path === root.path) readError = error.message || String(error);
              else if (this.folders.delete(path)) this.treeVersion++;
            }
          }
        }));
        if (!this.current(context) || generation !== this.generation) return;
        if (listing) this.error = readError;
        let rebuildMarks = rootsChanged;
        const tops = new Set(roots.map(f => f.top).filter(Boolean));
        for (const cwd of tops) {
          const previous = this.gitStatus.get(cwd), { dirtyAt, urgentAt } = this;
          if (!statusDue(previous, Date.now(), dirtyAt, urgentAt)) continue;
          const after = Math.max(dirtyAt, urgentAt, (previous?.started ?? -1) + 1);
          const scan = await repoStatus(cwd, loc.on, {
            after, visiting, urgent: !previous || previous.started < urgentAt, allowInactive: visiting,
          }, cx, () => this.generation === generation);
          if (!this.current(context) || generation !== this.generation) return;
          if (!scan) continue;
          const text = scan.status?.code === 0 ? scan.status.stdout : previous?.text ?? "";
          this.gitStatus.set(cwd, { text, started: scan.started, pollAt: scan.pollAt, watchAt: scan.watchAt });
          rebuildMarks ||= text !== (previous?.text ?? "");
        }
        if (rebuildMarks) {
          const marks = {};
          for (const cwd of tops) {
            const text = this.gitStatus.get(cwd)?.text;
            if (!text) continue;
            for (const item of text.split("\0", TOTAL)) {
              if (!item) break;
              const xy = item.slice(0, 2), absolute = joinPath(cwd, item.slice(3));
              const mark = xy === "??" || xy.includes("A") ? "A" : xy.includes("U") ? "U" : xy.includes("D") ? "D" : "M";
              for (const root of roots) {
                const base = root.physical || root.path;
                if (contains(base, absolute)) marks[joinPath(root.path, absolute.slice(base.length).replace(/^\/+/, ""))] = mark;
              }
            }
          }
          if (!same(this.marks, marks)) { this.marks = marks; this.treeVersion++; }
        }
        if (listing && this.file) this.show(this.file, cx);
      } catch (error) { if (this.current(context) && generation === this.generation) this.error = error.message || String(error); }
      finally {
        if (generation === this.generation && this.loading === context) {
          this.loading = null;
          if (oldError !== this.error || oldLimited !== this.limited) this.treeVersion++;
          if (before !== this.treeVersion) { this.syncTree(cx); cx.notify(); }
          const again = this.refreshAgain; this.refreshAgain = null;
          if (again && this.current(context)) this.refresh(cx, again);
        }
      }
    });
  }
  toggle(path, cx) {
    if (this.folders.has(path)) {
      const rows = this.rowModel || [], index = rows.findIndex(row => row.path === path);
      if (index >= 0) for (let i = index + 1; i < rows.length && rows[i].depth > rows[index].depth; i++) this.closingKeys.add(rows[i].key);
      if (this.closingKeys.size) {
        const token = this.exitTimer = {}, generation = this.generation;
        cx.timer.after(FOLDER_MOTION.duration, cx => {
          if (this.exitTimer !== token || this.generation !== generation) return;
          this.exitTimer = null; this.closingKeys.clear(); this.treeVersion++; this.syncTree(cx); cx.notify();
        });
      }
      for (const folder of [...this.folders]) if (contains(path, folder)) { this.folders.delete(folder); this.dropFolder(folder); }
    } else {
      this.revealPath = path;
      this.folders.add(path);
      if (!this.entries.has(path) && !this.pending.has(path)) {
        const context = this.context, pending = this.pending;
        cx.spawn(async cx => {
          let completed = false;
          try { completed = await this.loadFolder(path, context); }
          catch (error) { if (this.current(context)) { completed = true; this.error = error.message || String(error); } }
          finally { if (completed && pending === this.pending) { this.revealPath = path; this.treeVersion++; this.syncTree(cx); this.revealPath = null; cx.notify(); } }
        });
      }
    }
    this.treeVersion++; this.syncTree(cx); this.revealPath = null; cx.notify();
  }
  openFile(path, root, cx) {
    this.selectedFile = path; this.treeVersion++; this.syncTree(cx);
    const request = this.openRequest = {};
    const stack = props()?.previewStack, context = this.context, space = this.spaceId, on = this.on;
    const destination = openLocation(shared(OPEN_LOCATION)), pane = focused()?.pane;
    cx.spawn(async cx => {
      try {
        const existing = await findOpenFile(path, on, space);
        if (!this.current(context) || this.openRequest !== request) return;
        if (existing) { focusOpenFile(existing); return; }
        if (destination === "pane" && !pane) {
          notify({ title: "Select a center pane before opening a file", level: "info" });
          return;
        }
        const rich = RICH.test(path) && (destination !== "internal" || stack) && await installed("preview-plus").catch(() => false);
        if (!this.current(context) || this.openRequest !== request) return;
        if (destination !== "internal") {
          const mod = rich ? "preview-plus" : "files-plus";
          const previewProps = { file: path, root, on, ...(rich ? {} : { role: "preview" }) };
          if (destination === "tab") run("tab.new", { space, name: basename(path), mod, props: previewProps });
          else run("pane.split", { pane, direction: "right", mod, props: previewProps });
        } else if (rich) {
          setShared("preview-plus.target", { ...(shared("preview-plus.target") || {}), [space]: { file: path, root, on } });
          run("layout.select", { stack, child: "preview-plus" });
        } else this.show(path, cx);
      } catch {
        if (this.current(context) && this.openRequest === request) notify({ title: "Cannot check open files. Try again.", level: "error" });
      }
      cx.notify();
    });
  }
  show(path, cx) {
    const same = path && this.file === path;
    const previousError = this.fileError;
    let changed = !same;
    if (!same) { this.code?.release(); this.code = null; this.previewText = null; }
    this.file = path; this.fileError = null; this.openRequest = null;
    const request = this.previewRequest = {};
    if (!same && cx) cx.notify();
    if (!path || !cx) return;
    const context = this.context, on = this.on;
    cx.spawn(async cx => {
      try {
        const text = await readTextFile(path, { on });
        if (this.previewRequest !== request || !this.current(context)) return;
        if (text === null || text.includes("\0")) {
          changed = Boolean(this.code);
          this.code?.release(); this.code = null;
          this.fileError = text === null ? "This file is no longer available" : "Binary file, no text preview"; changed ||= this.fileError !== previousError; return;
        }
        const value = text.length > 400000 ? text.slice(0, 400000) + "\n… (file truncated)" : text;
        if (this.code && this.previewText === value && this.previewStyle === JSON.stringify(sourceStyle())) return;
        this.previewText = value; changed = true; this.updatePreview();
      } catch { if (this.previewRequest === request && this.current(context)) { changed = Boolean(this.code); this.code?.release(); this.code = null; this.fileError = "Cannot preview this file (binary, too large, or unreadable)"; changed ||= this.fileError !== previousError; } }
      finally { if (changed && this.previewRequest === request && this.current(context)) cx.notify(); }
    });
  }
  updatePreview() {
    const style = sourceStyle(), ext = this.file.split(".").pop().toLowerCase();
    this.code?.release();
    this.code = EditorState.new({ language: LANG[ext] ?? ext, readonly: true, value: this.previewText, ...style });
    this.previewStyle = JSON.stringify(style);
  }
  initPreview(cx) {
    const p = props();
    this.context = JSON.stringify([p.file, p.on]);
    this.on = p.on ?? null;
    this.show(p.file, cx);
    cx.timer.every(10000, cx => this.show(p.file, cx));
  }
  renderPreview(cx) {
    const { colors: t, font } = appearance();
    if (this.code && this.previewStyle !== JSON.stringify(sourceStyle())) {
      cx.timer.after(0, cx => { this.updatePreview(); cx.notify(); });
    }
    return v_flex().id("file-viewer").size_full().min_w(0).min_h(0).bg(t.background).text_color(t.foreground).font_family(font).text_size(13)
      .child(div().h(42).px(14).flex().items_center().flex_none().border_b(0.5).border_color(t.border)
        .child(div().truncate().tooltip(this.file).font_semibold().child(basename(this.file))))
      .child(this.code ? Editor.new(this.code).flex_1().min_h(0) : div().p(12).text_color(t.muted).child(this.fileError || "Loading file…"));
  }
  target(path, kind, root) { return captureTarget(this.spaceId, path, kind, root, this.on, this.rootInfo?.find(folder => folder.path === root)?.physical || root); }
  menu(path, kind, root, event, cx) {
    cx.stop_propagation();
    const target = this.target(path, kind, root), geometry = menuLayout(menuItems(target), "", metrics(), viewport(), event.position, zoom());
    openOverlay({ mod: "files-plus", kind: "popup", ...geometry, props: { role: "menu", target, geometry, pointer: event.position } });
  }
  syncTree(cx, loc = this.location()) {
    const roots = this.rootInfo || this.workspace?.folders || [];
    this.activeRoot = rootOf(loc.cwd, roots)?.path;
    const look = appearance(), lookKey = JSON.stringify(look), lookChanged = this.lookKey !== lookKey;
    const signature = JSON.stringify([this.treeVersion, this.activeRoot, look]);
    if (signature === this.treeSignature) return;
    this.treeSignature = signature;
    this.look = look;
    this.lookKey = lookKey;
    let rows = visibleRows(this);
    if (this.revealPath) {
      const previous = new Set((this.rowModel || []).map(row => row.key));
      this.fresh = new Set(rows.filter(row => (row.path && contains(this.revealPath, row.path) || row.key === `empty-${this.revealPath}`) && !previous.has(row.key)).map(row => row.key));
      rows = visibleRows(this);
    }
    rows = retainClosingRows(this.rowModel || [], rows, this.closingKeys);
    this.rowModel = rows;
    const count = Math.ceil(rows.length / CHUNK_SIZE), previous = this.chunks;
    const retained = new Map(previous.map(chunk => [chunk.id, chunk])), chunks = [];
    for (let index = 0; index < count; index++) {
      const part = rows.slice(index * CHUNK_SIZE, (index + 1) * CHUNK_SIZE), key = JSON.stringify([part, look]);
      const id = part[0].id, data = { rows: part, panel: this, look }, chunk = retained.get(id);
      if (!chunk) chunks.push({ id, entity: cx.new(RowChunk, data), key });
      else {
        if (chunk.key !== key) { chunk.entity.set_props(data); chunk.key = key; }
        chunks.push(chunk); retained.delete(id);
      }
    }
    for (const chunk of retained.values()) chunk.entity.release();
    this.chunks = chunks;
    this.fresh.clear();
    if (lookChanged || chunks.length !== previous.length || chunks.some((chunk, i) => chunk !== previous[i])) this.treeView.set_props({ chunks: chunks.map(chunk => chunk.entity), panel: this, look });
    this.scheduleFit(cx, this.fitCause || "background"); this.fitCause = "background";
  }
  panelTitle() { const cwd = this.location().cwd || this.root; return cwd ? basename(cwd) : "Files"; }
  scheduleFit(cx, cause = "background") {
    const fit = props()?.fit;
    if (!fit?.node || this.file) return;
    const signature = JSON.stringify([this.treeVersion, this.panelTitle(), metrics(), viewport(), zoom(), fit]);
    if (signature === this.fitSignature && cause !== "user") return;
    this.fitSignature = signature;
    const token = { context: this.context, cause: cause === "user" || this.fitTimer?.cause === "user" ? "user" : "background" };
    this.fitTimer = token;
    cx.timer.after(250, cx => {
      if (this.fitTimer !== token || token.context !== this.context || this.file || !this.visible || this.manualWidthSpace === this.spaceId) return;
      this.fitTimer = null;
      const tree = layout();
      if (!findNode(tree, fit.node)) return;
      const desired = fittedWidth(panelWidth(this.rowModel || [], this.panelTitle(), metrics()), fit, tree, viewport(), zoom());
      if (!shouldFit(desired, this.panelSize.width / zoom(), token.cause)) return;
      this.lastRequestedWidth = desired; this.resizePending = token;
      run("layout.resize", { id: fit.node, px: desired });
      cx.spawn(async cx => { await cx.sleep(0); cx.notify(); });
      cx.timer.after(500, () => { if (this.resizePending === token) this.resizePending = null; });
    });
  }
  panelResized(size, cx) {
    const previous = this.panelSize, view = JSON.stringify([viewport(), zoom()]);
    this.panelSize = size; this.visible = size.width > 0 && size.height > 0;
    if (!this.visible) return;
    const width = size.width / zoom();
    if (this.resizePending && Math.abs(width - this.lastRequestedWidth) <= 4) this.resizePending = null;
    else if (previous?.width > 0 && Math.abs(size.width - previous.width) / zoom() > 4 && this.sizeViewport === view && this.lastRequestedWidth !== null && this.lastRequestedWidth !== undefined && !this.resizePending && Math.abs(width - this.lastRequestedWidth) > 4) this.manualWidthSpace = this.spaceId;
    this.sizeViewport = view;
    this.scheduleFit(cx, previous ? "background" : "user");
  }
  scheduleSync(cx) {
    if (this.syncPending) return;
    this.syncPending = true;
    cx.timer.after(0, cx => {
      this.syncPending = false;
      const loc = this.location(), revision = shared(REVISION);
      if (loc.key !== this.context || this.revision !== revision) {
        const urgent = this.revision !== revision;
        this.revision = revision;
        this.refresh(cx, { urgent });
      } else this.syncTree(cx, loc);
      if (this.code && this.previewStyle !== JSON.stringify(sourceStyle())) { this.updatePreview(); cx.notify(); }
    });
  }
  renderPanel(cx) {
    const loc = this.location();
    this.scheduleFit(cx);
    const activeRoot = rootOf(loc.cwd, this.rootInfo || this.workspace?.folders || [])?.path;
    const look = appearance(), { colors: t, font } = look;
    if (loc.key !== this.context || this.revision !== shared(REVISION) || activeRoot !== this.activeRoot || this.treeSignature !== JSON.stringify([this.treeVersion, activeRoot, look]) || this.code && this.previewStyle !== JSON.stringify(sourceStyle())) this.scheduleSync(cx);
    const entry = workspaceOf(this.spaceId), roots = this.rootInfo || entry?.folders || [];
    const fileRoot = this.file ? rootOf(this.file, roots) : null;
    const add = Boolean(this.root || entry?.folders.length) && this.on === null && appWindow().platform !== "windows";
    const title = this.file ? fileRoot ? `${label(fileRoot)}/${relativePath(fileRoot.path, this.file)}` : relativePath(this.root, this.file) : entry?.name || (this.root ? label({ path: this.root }) : "");
    const bare = props()?.bare === true;
    return v_flex().id("files-plus").size_full().min_w(0).min_h(0).overflow_hidden()
      .when(!bare, el => el.rounded(10).bg(t.background).border_1().border_color(t.border))
      .text_color(t.foreground).font_family(font).text_size(13)
      .on_size_change((size, cx) => this.panelResized(size, cx))
      .on_mouse_down("left", event => { if (event.bounds) this.panelBounds = event.bounds; })
      .on_mouse_up("left", () => { this.dragCandidate = null; })
      .on_click((_event, cx) => {
        const row = this.clickedRow; this.clickedRow = null;
        if (row) { if (row.kind === "file") this.openFile(row.path, row.root, cx); else this.toggle(row.path, cx); }
      })
      .on_mouse_move((event, cx) => dragMove(this, event, cx))
      .child(calibrationProbe(cx => { this.scheduleFit(cx); cx.notify(); }))
      // Always opaque: the text-measuring probe above sits behind this header.
      .child(h_flex().h(42).flex_none().px(14).gap(8).items_center().bg(t.background)
        .when(!bare, el => el.border_b_1().border_color(t.border))
        .when(Boolean(this.file), el => el.child(h_flex().id("files-back").size(24).items_center().justify_center().rounded(6).cursor_default().role("button").accessibility_label("Back to files").tooltip("Back to files").text_color(t.muted).hover(s => s.bg(t.hover).text_color(t.foreground)).active(s => s.bg(t.selected).text_color(t.foreground))
          .on_mouse_down("left", (_event, cx) => cx.stop_propagation())
          .on_click((_event, cx) => { cx.stop_propagation(); this.show(null, cx); cx.notify(); }).child(svg("mods/files-plus/arrow-left.svg").size(14))))
        .child(div().id("files-title").flex_1().min_w(0).truncate().font_semibold().tooltip(loc.cwd || this.root || "").child(this.panelTitle()))
        .child(h_flex().id("add-folder").size(24).items_center().justify_center().rounded(6).cursor_default().text_color(add ? t.muted : t.dim).role("button").accessibility_label("Add folder").tooltip("Add folder…").disabled(!add)
          .when(add, el => el.hover(s => s.bg(t.hover).text_color(t.foreground)).active(s => s.bg(t.selected).text_color(t.foreground)).on_mouse_down("left", (_event, cx) => cx.stop_propagation())).on_click((_event, cx) => {
            if (!add) return;
            const root = entry?.folders[0]?.path || this.root;
            const target = this.target(root, "root", root);
            openOverlay({ mod: "files-plus", kind: "dialog", modal: true, ...dialogLayout("add-root", target), props: { role: "dialog", action: "add-root", target } });
            cx.stop_propagation();
          }).child(svg("mods/files-plus/plus.svg").size(14)))
        .when(Boolean(this.file), el => el.child(div().max_w(140).truncate().text_size(12).text_color(t.dim).tooltip(this.file).child(title)))
        .child(h_flex().id("files-settings").size(24).flex_none().items_center().justify_center().rounded(6).cursor_default().role("button").accessibility_label("Files settings").tooltip("Files settings").text_color(t.muted).hover(s => s.bg(t.hover).text_color(t.foreground))
          .on_mouse_down("left", (_event, cx) => cx.stop_propagation())
          .on_click((_event, cx) => {
            cx.stop_propagation();
            openOverlay({ mod: "files-plus", kind: "dialog", modal: true, width: 360, height: 264, props: { role: "settings" } });
          }).child(svg("mods/files-plus/settings.svg").size(14))))
      .when(Boolean(entry?.error), el => el.child(div().px(14).py(8).text_size(12).text_color(t.ansi1).child(entry.error)))
      .when(!this.file, el => el.child(this.treeView))
      .when(Boolean(this.file), el => el.child(v_flex().id("files-preview").flex_1().min_h(0)
        .child(this.code ? Editor.new(this.code).flex_1().min_h(0) : div().p(12).text_color(t.muted)
          .when(!this.fileError, el => el.loop("opacity", { from: 0.5, to: 1, period: 1200, easing: "ease-out" })).child(this.fileError || "Loading file…"))));
  }
  close() {
    this.context = null; this.generation = {}; this.pending = new Map(); this.previewRequest = null; this.openRequest = null; this.fitTimer = null; this.exitTimer = null;
    this.stopWatches(); this.configWatch?.pending?.cancel(); this.configWatch = null;
    this.code?.release(); this.treeView?.release(); for (const chunk of this.chunks || []) chunk.entity.release();
  }
}
