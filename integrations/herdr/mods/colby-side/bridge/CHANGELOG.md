# Changes

## 2026-12-22

- The first prompt of a started role claims it with `manage_session(action="update", …)`. It asked for `session_info`, which the Hub stopped publishing in 2.3.0, so a started role stayed in `starting` and got no card.

## 2026-11-24

- Keep Topology available in the status bar even when the bridge is healthy, so the layout can use the shipped tab bar. The button still shows unresolved bridge alerts.

## 2026-11-13

- Claims require a healthy session with the complete whitespace-delimited nonce, one native session after deduplication and no conflicting role. Reconciliation checks the current topology inside the compare-and-swap write; a conflict is reread on the next poll.
- Exact-terminal following shares the manual binding transaction, clears old delivery state and queues a card. A healthy old session does not block a fork record. Ambiguous, unhealthy or occupied targets do not move.
- Card completion checks both native session ID and send token, so an older response cannot clear a newer request or mark a replacement session as notified.

## 2026-11-12

Role memory (see `colby-topology/ROLE-MEMORY.md`). The watcher stands in for client hooks, so nothing is added to OMP, Claude Code or Codex.

- Each poll computes one role file per role (`roleFile`, `planRoleFiles` in `classify.js`) and writes it to `<app home>/topology/roles/<slug>.md` only when the text changed. The slug is the cleaned role name plus a 16-hex SHA-256 prefix of the exact name, so it depends on that name alone and two names never share a file. A file of a role that left the topology is deleted, only `.md` files in that folder are ever deleted, and with no roles left the folder is removed. Nothing is written while the topology file is invalid. Listing and deleting use `fs/promises` (`readdir`, `unlink`, `rmdir`), because the `herdr` module has only `readTextFile` and `writeTextFile`.
- A role whose bound session is gone or offline follows its terminal to the session that terminal now runs (`followSessions`): it needs `terminal` and `session`, an exact terminal record naming one other healthy session, and that session held by no other role. It then rebinds, resets `since` and sets `sendCard`, so the card goes out again. Only OMP has such a record (`recovery/sessions/`); Claude Code and Codex write none that names a Herdr terminal (the registry holds a session id, a name, a project path and the pid of the bridge's own process), so those roles still need their session rebound by hand after `/clear`. Nothing is sent on a timer.
- The role card handed to a new terminal as a system prompt, and the one sent over the bridge (`pendingCards`), now carry the role file path.

## 2026-11-09

Cloned from Herdr 0.1.14 `workspace-status`. It is no longer updated by Herdr. After an upstream sync, compare with `git diff <old-tag> <new-tag> -- defaults/mods/workspace-status` and port what matters.

- Agents are counted by state, most urgent first: needs you (pulsing), done, working (spinner), idle. Empty states are hidden.
- The commands hint is a hover target.
- Watches open-agent-bridge every 10 seconds (`bridge.js`, rules in `classify.js`) because the status bar is in every Colby layout. Publishes shared `colby.bridge`, shows a problem count, and raises one toast per poll for new problems: failed, stuck, unknown, a role whose session left, or traffic outside the declared routes. Thresholds are in `bridge-alerts.json` in the app home. Roles are only detected, never enforced.
- Each poll records `bridge-topology.json` in `bridge-topology.history.json` when its roles or routes changed, so 撤销 on the topology page covers an agent's edits too. `versions.js` is shared with `colby-topology` by copy, because a mod cannot import across folders.
- The published snapshot includes every live session, one card per native session id, so a session with no role and no recent messages can still be given a role.
- An OMP session is placed in its Space from the record OMP writes for its own terminal (`recovery/sessions/<sha256 of socket and address>.json`, from `herdr-session-recovery.ts`). This is the terminal's own statement, not a match by name or folder. `terminalSocket` in the rules holds the socket value. Claude and Codex write no such record, so they stay under 未归属 until placed by hand.
- A card's title is the terminal's remark (label `colby.pane-name`, set from the pane header) whenever its terminal is known, ahead of a role's `label` and the session title. A role-less card also offers the remark as its role name, unless that name is taken.
- A session receives its role card only when `sendCard` is set, by the topology page's 保存 or by an agent; saving routes, permissions or a prompt interrupts nobody.
- A role is tied to its session id. A changed session name counts as drift only when the role sets `expectName`, because OMP generates titles that change with the task.
- A role with `workers: true` may talk to sessions that hold no role, since it opens workers per round. Talking to another role still has to follow the routes.
- Applies `bridge-topology.json` on each poll. A role with `spawn` is started with `hc run --no-parent`, with its role card as a system prompt where the client has that flag (`launchers` in `bridge-alerts.json`). The new session's first message has it call `session_info` with a one-off token in `remarks`, which ties the role to that exact session.
- A role whose `canTerminal` or `canSubagent` is set gets its role card over the bridge, by exact agent id, once per change of card or session. Roles with neither set are never messaged. No hooks or extensions are involved: sub-agents are limited only by the prompt, and sub-terminals are also checked against `hc ls` parents, raising a problem for a child that holds no role.
- 连接 / 已连接 shows the remote relay in `~/herdr-bridge`, with no polling. `relay.py` runs bridge.py and the `ssh -R` tunnel for exactly as long as herdr-core runs (it waits on the core process handle), restarts the tunnel when ssh exits (2 s up to 60 s apart), and pushes its state over 127.0.0.1:47001; `relay.js` holds that socket open. The bar starts relay.py when nothing answers, and once more if it goes away; 连接 starts it, or asks a running one to reconnect now. This replaced the `HerdrRelay` scheduled task and its `sync.ps1`, removed on 2026-11-10.
- Problems already present when the app starts are counted but raise no toast; switching layouts never repeats one.

Verification: `herdr-app check` passed (exit 0); the idle count was seen in the live window. The other states were not present at the time.
