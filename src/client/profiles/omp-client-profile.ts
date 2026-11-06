import { PiClientProfile } from "./opencode-client-profile.js";

/** OMP (oh-my-pi coding agent) talks to the bridge exactly like pi: MCP tools
 *  from the adapter, turns from an in-process extension. OMP's MCP client
 *  identifies itself as `omp-coding-agent`; it has no extension API to register
 *  an MCP server, so the installer writes the entry to the OMP MCP config. */
export class OmpClientProfile extends PiClientProfile {
  readonly id: string = "omp";
}
