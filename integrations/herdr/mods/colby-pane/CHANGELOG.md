# Changes

## 2026-11-24

- Restore the official pane-name and header-position fields while keeping the Colby header and double-click dialog; the dialog now renames through `pane.rename`.

## 2026-11-09

Native motion for Herdr 0.1.14; no timers.

- Pane actions slide and fade in on hover (120 ms ease-out). They stay mounted; `ACTIONS_WIDTH` must match the four buttons and their gaps.
- An unfocused pane's title fades to 62% so the focused pane stands out.
- "Needs you" pulses.

Verification: `node --test view.test.mjs` passed (exit 0); `herdr-app check` passed; the focus dimming was seen in the live window. Hover motion was not exercised.
