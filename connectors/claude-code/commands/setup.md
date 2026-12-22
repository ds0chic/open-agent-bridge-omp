---
description: Diagnose the configured OAB Hub and connector without changing them
disable-model-invocation: true
---

Check the configured Hub with `hub_status`. Then run `oab doctor` in the
terminal. Report the Hub and connector results separately.
If the tools or the command are unavailable, report the client error and ask the user to
check that the Rust `open-agent-bridge` executable is on the harness PATH
and the intended Hub/profile is reachable. Do not install or start anything.

Tool access alone does not establish native delivery. Codex CLI needs its
wrapper bound to the intended thread; Claude needs its native inbox.
Do not claim either works from a shared working directory or version number.
