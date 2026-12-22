# Changes

## 2026-12-22

- Compared with Herdr 0.1.21 `sheet-pane`: unchanged since 0.1.20, so only the recorded version moves.

## 2026-12-07

Forked again from Herdr 0.1.20 `sheet-pane`; icons come from the shipped `pane` folder.

- Colby parts only: the actions slide in on hover (120 ms), "Needs you" pulses, and double-clicking the title opens `colby-pane-name`. Names still stored as the `colby.pane-name` label keep showing. Unfocused titles use upstream's muted color.

## 2026-11-24

- Restore the official pane-name and header-position fields while keeping the Colby header and double-click dialog; the dialog now renames through `pane.rename`.

## 2026-11-09

Native motion for Herdr 0.1.14; no timers.

- Pane actions slide and fade in on hover (120 ms ease-out). They stay mounted; `ACTIONS_WIDTH` must match the four buttons and their gaps.
- An unfocused pane's title fades to 62% so the focused pane stands out.
- "Needs you" pulses.

Verification: `node --test view.test.mjs` passed (exit 0); `herdr-app check` passed; the focus dimming was seen in the live window. Hover motion was not exercised.
