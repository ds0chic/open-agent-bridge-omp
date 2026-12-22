# Changes

## 2026-12-22

- Ported from Herdr 0.1.21 `sheet-side`: the dot on Settings also shows for an update that waits to be downloaded, except while automatic updates are fetching it. Nothing else changed upstream; compare the next version with `git diff v0.1.21 <new-tag> -- defaults/mods/sheet-side`.

## 2026-12-07

Forked from Herdr 0.1.20 `sheet-side`; replaces `colby-spaces`, `colby-agents` and `colby-workspace-status`. It is no longer updated by Herdr: after an upstream sync, compare with `git diff v0.1.20 <new-tag> -- defaults/mods/sheet-side` and port what matters.

- `spaces.js`: upstream, plus a 140 ms fade on the selected row, a status dot on a row that needs you (pulsing) or is done (upstream shows status only on the rail), a pulse on a blocked rail dot, and `spaceFace` so the agents list shows the same space mark.
- `agents.js`: upstream's section headings, status marks, rows, helper connectors, helper folding (`helpers` option) and terminal pin. Colby's list on top: Pinned, then status → Space → Tab → terminal (`model.js`); whole Tabs pin through `colby.agents.pinned-tabs`; a pinned terminal moves to Pinned and appears once; Tabs start closed and open by ID (`expanded-tabs`); a terminal row opens a peek, a Tab row selects the Tab; the upstream sort switch is not offered.
- Bridge watching and the relay live in `bridge/`, run by the footer copy only. Healthy: nothing shows. Problems: an `N bridge` chip (a dot on the rail) that opens details. The details popup asks the footer to reconnect with the `colby-side.relay` command, since a task started by the popup would end with it.

## Previous module histories

The following user-visible work was carried forward from the retired standalone mods.

### Agents

#### 2026-11-24

- Restored the Colby status/Space/Tab tree and whole-Tab pins over Herdr 0.1.17; absorbed emoji-safe live agent titles and kept pane-backed child agents' own Done status.

#### 2026-11-16

- Use Herdr 0.1.16 parsing for stored agent-change timestamps. Program names and icons come from the official program table; keep Colby status/Space/Tab grouping and whole-Tab pins.

#### 2026-11-13

- Normalize raw `error` to `blocked` at the grouping boundary for agents, panes and background terminals. The same status drives Needs you, row marks, Tab rollup and rank. Background `done` still becomes `idle`. Ranking now lives only in the model.
- Update the legacy held-Done regression to the current-status contract: foreground done stays Done, background done becomes Idle, and background error moves the tab to Needs you.

#### 2026-11-11

- Ported from Herdr 0.1.15 `agents`: the held-status ordering was dropped, so rows sort by their current status; child rows always open a peek.

#### 2026-11-05

- Forked Herdr 0.1.13 Agents for the personal `colby` layout. Added Pinned / Needs you / Done / Working / Idle groups, then Space, Tab and terminal; each terminal appears in its actual Tab, pane-less children follow their nearest owned Tab, and custom whole-Tab pins use `colby.agents.pinned-tabs`.
- Tabs start collapsed; manual expansion persists by Tab ID in `expanded-tabs`. Status, Space and Tab folds remain independent. Terminal rows open peek; Tab rows select their Tab. Rows show parent information, status marks and theme-aware selection.
- Added stepped 12px hierarchy indentation, equal 20px group/Space/Tab edges, and consistent 4/8/12px vertical gaps. Live checks confirmed no clipping and preserved expansion, pinning and selection.
- Verification: model/view checks passed 10/10; Herdr checks and live hierarchy interactions passed.

#### 2026-11-09

- Restyled to match the shipped Spaces list: quiet status headings, shared Space avatars, tree connectors, aligned pin/status marks and the Spaces row radius.
- Verification: 10/10 checks passed; the live list was inspected with every Tab expanded, then restored.

##### Motion (Herdr 0.1.14)

- Native motion only, with no timers. Status, Space and Tab folds animate height/opacity; selected Tab background and pin opacity fade; Needs you badges and marks pulse. Folded sections stop pulses and spinners.
- Verification: 12/12 checks passed, including fold heights; live layout showed no clipping.

### Spaces

#### 2026-12-01

- Kept complete emoji avatars and hid Git labels that repeat the space name after the emoji. Kept Colby selection motion and status dots.

#### 2026-11-24

- Restored Colby selection motion and status dots; used the Herdr 0.1.17 repository-name rule for hidden bare worktrees.

#### 2026-11-16

- Adopted Herdr 0.1.16 repository refresh limits, cancelled folder watches, transient-error grouping, saved-value parsing, machine logout warning, active-space scrolling and label sizing. Kept only the Colby selection motion and status dots.

#### 2026-11-11

- Ported from Herdr 0.1.15 `spaces`: Git branch reads use refs only and run together; a remote machine that needs login shows how to sign in.

#### 2026-11-09

- Forked Herdr 0.1.14 `spaces`; only `row()` differed. Selected rows fade over 140ms; blocked/done spaces show status dots, with blocked pulsing.
- Verification: `herdr-app check` passed. The list was inspected live; blocked/done states were not present then.

### Workspace bridge status

#### 2026-11-24

- Kept Topology available in the status bar when the bridge was healthy, while the button showed unresolved bridge alerts.

#### 2026-11-13

- Claims require a healthy session, complete whitespace-delimited nonce, one deduplicated native session and no conflicting role. Reconciliation checks current topology inside compare-and-swap; conflicts settle on the next poll.
- Exact-terminal following shares the manual binding transaction, clears old delivery state and queues a card. Ambiguous, unhealthy or occupied targets do not move. Card completion checks both native session ID and send token.

#### 2026-11-12

- Role memory writes one role file per role only when its text changes; role slugs combine cleaned names with a SHA-256 prefix. Removed-role cleanup only deletes `.md` files in the role directory.
- A role whose session disappears follows its terminal only when the exact terminal record names one other healthy, unoccupied session. The role rebinds and receives a new card. No timer sends messages.
- Role cards include the role-file path. Claude Code and Codex lack Herdr terminal recovery records, so their roles still require manual rebinding after `/clear`.

#### 2026-11-09

- Forked Herdr 0.1.14 `workspace-status`. The bridge monitor polls the OAB registry every 10 seconds, publishes `colby.bridge`, shows problem counts and raises one toast for newly observed problems; thresholds live in `bridge-alerts.json`.
- Snapshots include every live session; role placement uses OMP's exact terminal recovery record. Role cards use terminal remarks, session-bound claims and declared routes. The monitor detects but does not enforce roles or permissions.
- Topology history, session-following, launcher prompts and relay state were integrated. The relay runs with herdr-core, keeps the reverse SSH tunnel and OAB registry available, reconnects after tunnel loss, and reports state over `127.0.0.1:47001`.
- Problems present at startup are counted without a toast; switching layouts does not repeat them. Verification: `herdr-app check` passed and the idle count was seen live.
