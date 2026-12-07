# Changes

## 2026-12-07

- Match the official prompt and confirmation styling without changing rename or legacy-label cleanup behavior.

## 2026-11-24

- Keep the custom rename dialog; clear a legacy terminal label only when present, then persist the name with the official `pane.rename` command.
- A legacy-label cleanup error keeps the dialog open and prevents renaming.
