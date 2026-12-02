# Changes

## 2026-11-24

- Restored the Colby status/Space/Tab tree and whole-Tab pins over Herdr 0.1.17; absorbed emoji-safe live agent titles and kept pane-backed child agents' own Done status.

## 2026-11-16

- Use Herdr 0.1.16 parsing for stored agent-change timestamps. Program names and icons come from the official program table; keep Colby status/Space/Tab grouping and whole-Tab pins.

## 2026-11-13

- Normalize raw `error` to `blocked` at the grouping boundary for agents, panes and background terminals. The same status drives Needs you, row marks, Tab rollup and rank. Background `done` still becomes `idle`. Ranking now lives only in the model.
- Update the legacy held-Done regression to the current-status contract: foreground done stays Done, background done becomes Idle, and background error moves the tab to Needs you.

## 2026-11-11

- Ported from Herdr 0.1.15 `agents`: the held-status ordering was dropped, so rows sort by their current status; child rows always open a peek.

## 2026-11-05

Forked the Herdr 0.1.13 Agents mod for the personal `colby` layout.

- Group by Pinned / Needs you / Done / Working / Idle, then Space, Tab and terminal.
- Show each terminal once in its actual Tab; pane-less children follow their nearest owned Tab.
- Use real Tab names and terminal names; show parent information as a non-interactive label.
- Pin whole Tabs using `colby.agents.pinned-tabs` shared state, independently of terminal pins; keep the existing pin control visible on each Tab row for a stable click target.
- Start every Tab's terminal list collapsed. Persist manual expansion by Tab ID in `expanded-tabs`, independently of status/Space folding, so status changes, pinning and reloads retain the user's choice. Discard legacy Tab fold entries while retaining group/Space fold preferences.
- Open the existing terminal peek when clicking a terminal row. Clicking a Tab selects it.
- Give status headings a short color bar, fine divider, count badge and persistent fold chevron; Working follows the theme's working color and Idle uses its blue. Indent Space headers with a quieter tint and left rule, Tab rows another step, and terminal rows with existing tree connectors.
- Shift Space headers and all descendant rows another 12 window points to the right, preserving the stepped Tab/terminal indentation and aligned right-side controls. Verified in the live window; `herdr-app check C:/Users/Colby/.config/herdr-app/mods/colby-agents` passed.
- Highlight the currently shown Tab with the theme's selected background, following `focused().tab` even when its terminal list is collapsed or a mod pane holds focus. Terminal rows keep their status markers without a second selection background; hovering the selected Tab preserves its highlight.
- Use equal 20px steps for status group → Space → Tab background edges (left margins 0 / 20 / 40). Verified in the live window after the spacing adjustment; `herdr-app check C:/Users/Colby/.config/herdr-app/mods/colby-agents` passed.
- Set vertical gaps to 4px from status heading to the first Space and from Space to Tab, 8px between Spaces, and 12px before status groups. Preserve the equal 20px horizontal hierarchy steps. Verified in the live window; `herdr-app check C:/Users/Colby/.config/herdr-app/mods/colby-agents` passed (exit 0).

Verification: `node --experimental-vm-modules --test model.test.mjs view.test.mjs` passed all 10 checks (exit 0), including default collapse, independent expansion for new Tabs, manual collapse/expansion persistence, status changes, pinning, view reloads and Tab selection with terminal or mod focus. `herdr-app check C:/Users/Colby/.config/herdr-app/mods/colby-agents` passed (exit 0). Live desktop checks confirmed that switching between herdr改造 and 修复主会话 moves the highlight to the selected Tab row without highlighting its terminal row. Earlier checks covered hierarchy styling, expansion preservation through group folding, persisted `expanded-tabs`, pinning/unpinning, peek and parent labels.

Switch back to the shipped interface with `herdr-app do layout.switch --name main`; select this fork with `herdr-app do layout.switch --name colby`.

## 2026-11-09

Restyled to match the shipped Spaces list. This replaces the tinted heading boxes and 20px steps recorded above.

- Status headings are quiet section labels with a small status mark. Space headings use the same colored avatar as the Spaces list.
- Each level's icon starts under its parent's text; a thin guide joins a Space's rows and connectors join a Tab's terminals. Vertical gaps stay 4/8/12px.
- Tab rows use the Spaces row radius, show an agent's icon before a shell's, keep the pin visible and align status marks in one column.

Verification: `node --experimental-vm-modules --test model.test.mjs view.test.mjs` passed all 10 checks (exit 0); `herdr-app check` passed; the live window was inspected with every Tab temporarily expanded, then the source was restored.

### Motion (Herdr 0.1.14)

Native motion only, as Herdr's mod guide asks; no timers were added.

- Status, Space and Tab folds animate height and opacity (160 ms ease-out). Rows stay mounted, so each section's height is computed from the row sizes in `render`; change those together.
- The selected Tab's background is a fading layer. Pin opacity fades too.
- "Needs you" badges pulse, as does the Needs you heading's mark while folded. Spinners and pulses are replaced or off inside folded sections.

Verification: 12 of 12 checks passed (exit 0), including fold heights; `herdr-app check` passed; the live window showed no clipping with every Tab temporarily expanded, then the source was restored byte for byte. Screenshots cover end states, not the motion itself.
