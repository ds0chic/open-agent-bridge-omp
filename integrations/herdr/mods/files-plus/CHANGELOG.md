# Local changes

## 2026-12-07

- In the sheet's bare Files stack, rely on the sheet background and outline rather than drawing a second panel frame.

## 2026-12-01

- Share Git scans with Changes, pause background refresh while the window is inactive and slow down scans on large repositories.
- List native paths on remote Windows machines with the existing literal-path PowerShell reader. Keep the Files Plus rule that linked folders are leaves.
- Keep multi-root file trees, refresh changed directories ahead of Git status, and release folder watches on leaving a workspace.

## 2026-11-05

Installed Files Plus from source snapshot `92cef9f1d7d27bc869ed7bf8571fb1a98401dc95` in the personal `colby` layout, paired with Preview Plus. Retained the `files`, `panel-body` and `changes` layout IDs and existing panel sizing.

- Bind Windows PowerShell arguments as escaped single-quoted literals and emit UTF-8 so Chinese, spaces, parentheses, apostrophes and dollar signs survive directory listings and file operations.
- Keep `hc connect` stdin open until its document reply arrives on Windows. Closing the input pipeline early could produce an empty reply and prevent further file opens.
- Preserve the upstream default: clicking a file opens a center tab. The header settings control also offers a center pane or the right panel. Existing preview tabs/panes are reused.

2026-11-09: PowerShell literals now double curly quotes (U+2018–U+201B) as well as `'`; PowerShell ends single-quoted strings at those too, which truncated paths and let a file name run commands. Checked against real PowerShell with a harmless payload.

Verification: four real Windows integration checks in `C:/Users/Colby/tmp/herdr-viewer-install-20261105/tests/windows.test.mjs` passed, including quoted Unicode paths, create/rename/copy without overwriting, image staging and an isolated real-core duplicate lookup. Native checks exercised Markdown, relative links, inline PNG, standalone PNG/Fit and repeated-click deduplication. `herdr-app check` passed.
