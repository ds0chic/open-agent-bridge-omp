---
description: Check that open-agent-bridge is installed, the registry is up, and this session is registered
argument-hint: '[--identity <name>]'
allowed-tools: Bash(open-agent-bridge:*), Bash(oab:*), Bash(npm:*), AskUserQuestion
---

Check the configured Antigravity bridge and report the first actionable problem. Arguments: `$ARGUMENTS`. Use the intended Hub/profile throughout; if an identity is supplied use it for status, discovery and doctor.

1. Run `open-agent-bridge --version`. If missing, recommend the native Rust release for the operator's platform (with its bundled connectors) and stop.
2. Run `oab status`. If the Hub is down, report it and offer to run `oab up` only with the user's approval.
3. Run `oab doctor` and `oab discover --harness antigravity`. Report the actual registration/binding; the current directory alone does not identify an open chat. Do not claim a live delivery test from this check.
4. If the connector is missing, recommend `oab setup antigravity` for CLI or `oab setup antigravity --desktop` for Desktop. For a missing attachment, use the exact attach command shown by that window's hook, including its profile. Do not install, restart or change configuration during a diagnostic.
