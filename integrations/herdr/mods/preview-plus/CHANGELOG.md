# Local changes

## 2026-12-07

- Match bare Files in the sheet stack. Keep the back button to the tree and the existing standalone preview appearance.

## 2026-11-05

Installed Preview Plus from source snapshot `92cef9f1d7d27bc869ed7bf8571fb1a98401dc95`, paired with Files Plus in the personal `colby` layout.

- Emit UTF-8 from Windows standalone directory listings.
- Invoke the installed Python 3 through `py -3` on Windows, avoiding the `python` Microsoft Store alias. Image staging uses only Python's standard library.
- Show Back in preview tabs when navigation history is available.
- A single click on an enlarged inline image returns to the preceding document. Dragging more than four window points keeps the image open, including a drag that ends at its starting position; wheel zoom remains available. Directly opened images stay open when there is no navigation history.

2026-11-09: The Windows directory listing now doubles curly quotes (U+2018–U+201B) as well as `'` when building its PowerShell literal.

Native verification covered Chinese Markdown, tables, relative links, inline PNG and standalone PNG with Fit. Windows regression checks confirmed original image bytes and 640×400 dimensions; `herdr-app check` passed.

Image-navigation verification: `node --experimental-vm-modules --test tests/preview-navigation.test.mjs` passed all four checks (exit 0) in `C:/Users/Colby/tmp/herdr-viewer-install-20261105`; `herdr-app check C:/Users/Colby/.config/herdr-app/mods/preview-plus` passed. The user confirmed that single-click return works in the live Herdr window.

PDF rendering remains macOS-only upstream behavior. On Windows use the preview's Open control for the system PDF application. Remote text is supported upstream; remote media and the wider macOS test suite were not validated here. The unmodified upstream preview suite is not Windows-portable: its initial run had 3 passes, 18 failures and 2 skips (POSIX temporary-path assumptions and unavailable `python3`), so this installation does not claim that suite passes.
