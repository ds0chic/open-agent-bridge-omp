# Changes

## 2026-12-01

- Keep complete emoji avatars and hide Git labels that repeat the space name after the emoji. Keep Colby selection motion and status dots.

## 2026-11-24

- Restored Colby selection motion and status dots; use the Herdr 0.1.17 repository-name rule for hidden bare worktrees.

## 2026-11-16

- Adopt Herdr 0.1.16 repository refresh limits, cancelled folder watches, transient-error grouping, saved-value parsing, machine logout warning, active-space scrolling and label sizing. Keep only the Colby selection motion and status dots on top of the official sidebar.

## 2026-11-11

- Ported from Herdr 0.1.15 `spaces`: git branch reads use refs only and run together; a remote machine that needs login shows how to sign in.

## 2026-11-09

Cloned from Herdr 0.1.14 `spaces`. It is no longer updated by Herdr. After an upstream sync, compare with `git diff <old-tag> <new-tag> -- defaults/mods/spaces` and port what matters. Only `row()` differs.

- The selected row's background fades (140 ms).
- A row shows a status dot when its space needs you (pulsing) or has finished.

Verification: `herdr-app check` passed (exit 0); the list was seen in the live window. No space was blocked or done at the time, so the dots were not seen.
