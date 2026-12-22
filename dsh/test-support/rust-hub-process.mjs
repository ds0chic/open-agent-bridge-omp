// Child process that stands in for `oab-server` in the autostart tests. It takes
// the plugin's real command line, so an argument the plugin drops fails the test.
import { parseArgs } from "node:util";
import { startRustHub } from "./rust-hub.js";

const { values } = parseArgs({
	options: {
		headless: { type: "boolean" },
		host: { type: "string" },
		port: { type: "string" },
		profile: { type: "string", default: "default" },
	},
});
if (!values.headless || !values.host || !values.port) throw new Error("expected --headless --host --port");
await startRustHub({ host: values.host, port: Number(values.port), profile: values.profile });
