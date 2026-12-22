# Changes

## 2026-12-22

Ported from Herdr 0.1.21 `sheet-tabs`; compare the next version with `git diff v0.1.21 <new-tag> -- defaults/mods/sheet-tabs`.

- Tabs scrolled out of view are counted on each side (`‹ 2`, `3 ›`); a click lists them under the same titles as the row. The cut edges fade; the scrollbar is gone.
- The counts use Colby's geometry: the active slot reports its feet (18 px) but takes no room for them, and tabs start 9 px in, or at 0 in the compact row. The 9 px at each end are now real children of the strip, not padding, so a row that fits no longer scrolls by 9–18 px. `scroll_to_item` counts the first one.
- The list is a second copy of this mod and never listens for commands, so 「全部关闭」 still runs once.
- The mod loads on the official binary: without the native `herdr-ui` module, the import falls back to `herdr-ui.js` here, whose markers draw nothing. Only dragging a pane across tabs is missing.

- The active tab leaves 84 px for the counts, so they never cut its end off. In a short row Files and Changes go down to icons first; shorter still, only the cut edges fade.

Verification: `view.test.mjs` lays the strip out by GPUI's rules and compares the counts at every offset. `herdr-app check` passed on the official and the patched 0.1.21 build, on Windows and Linux; a real drag of a pane onto another tab passed in a Linux window. Not exercised: a live window on Windows.

## 2026-12-07

Forked again from Herdr 0.1.20 `sheet-tabs`; its icons come from the shipped `sheet-tabs`, `tabs` and `pane` folders.

- Colby parts only: 「全部关闭」 before the window buttons with a divider (also in the compact row), a 140 ms fade on the active tab, a pulse on a blocked tab, room for the close button on every tab, and titles that keep a leading emoji.
- Dragging a pane across tabs is back: `PaneDropTab` on every tab and `PaneDropBlank` on the unused room come from `herdr-ui`, a native patch ported to 0.1.20 (herdr-app branch `colby/0.1.20-pane-drop`). This mod does not load on the official binary.

## 2026-12-02

- Removed the Topology button; the `colby-topology` page and layout are gone (backup: `%LOCALAPPDATA%\herdr-app-backup\topology-1202`).
- 「全部关闭」(power button, red on hover) asks in the confirm dialog, then runs `close-all.ps1` with `exec` (Herdr starts it with `CREATE_NO_WINDOW`: no console window): `hc server stop` (every terminal, parked so OMP sessions recover on the next start), then one process snapshot and one taskkill for leftover core, every `omp.exe` and the relay tree (bridge.py, ssh, OAB registry 4999), then the Herdr window last, so the script may end with it. Log: `%TEMP%\herdr-close-all.log`. Herdr start brings the relay and registry back (colby-workspace-status).
- First version went through Windows PowerShell + WMI and flashed a console; replaced the same day (DryRun now 640 ms).
- `view.test.mjs`: the node proxy is a thenable, so `renderView` returns it wrapped.

Verification: `herdr-app check` passed; `node --experimental-vm-modules --test view.test.mjs` 3/3; the WMI launch with `-DryRun` listed core x3, relay, registry and exited cleanly. Not exercised: the real close and the button in a live window.

## 2026-11-24

- Restored Colby motion and Topology; retained Herdr 0.1.17 `PaneDropTab` and `PaneDropBlank` markers for cross-tab drops.

## 2026-11-16

- Adopt Herdr 0.1.16 tab labels, saved-panel parsing and wheel gestures verbatim. User-assigned names follow the official rule. Keep Colby motion, topology entry and native cross-tab pane drop markers.

## 2026-11-11

- Ported from Herdr 0.1.15 `tabs`: the tab strip scrolls the active tab into view (ScrollHandle, `track_scroll`, per-tab size tracking); the pane drop area after the tabs stays.

## 2026-11-09

Cloned from Herdr 0.1.14 `tabs`. It is no longer updated by Herdr. After an upstream sync, compare with `git diff <old-tag> <new-tag> -- defaults/mods/tabs` and port what matters.

- The active tab has no border; its background fades (140 ms). Inactive icons sit at 70%.
- Every tab reserves its close button's space, so switching never moves the row; only the active tab's button is visible and clickable. Do not animate that button's width: a `transition("width")` inside this auto-sized row collapsed the active tab.
- A Topology button opens the `colby-topology` page and pulses when the bridge has a problem.
- Blocked tabs pulse. `+` is an icon, a divider separates the window buttons, and Close turns red on hover.

Verification: `herdr-app check` passed (exit 0); tab switching and the Files/Changes buttons were exercised in the live window. Dragging a pane onto a tab and the motion itself were not exercised.

- Switching tabs no longer shifts the row: the active slot's foot padding is offset by a negative margin (the row keeps 9px at each end for the feet), and a hidden bold copy fixes each label's width.