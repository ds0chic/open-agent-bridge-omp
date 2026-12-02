import { OpenCodeClientProfile } from "./opencode-client-profile.js";

/** Grok Build (`grok`). Its MCP client names itself `grok-shell-<server>`; the
 *  adapter is bound by `GROK_SESSION_ID` and starts turns through the leader
 *  (see grok-leader-client.ts), so channel handling matches OMP and OpenCode. */
export class GrokClientProfile extends OpenCodeClientProfile {
  readonly id: string = "grok";
}
