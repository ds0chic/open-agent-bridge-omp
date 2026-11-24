import { createServer as createHttpServer } from "node:http";
import { createServer as createTcpServer, type Socket } from "node:net";
import { Command } from "commander";
import { afterEach, describe, expect, it } from "vitest";
import { registerRegistryCommand } from "../cli/commands/registry.js";
import { reserveTcpPort } from "./helpers/mcp-test-harness.js";

/**
 * `registry start` is what supervisors call. If a registry already answers on
 * the port, a second invocation must reuse it and exit cleanly — otherwise a
 * keeper loop that cannot see the listener turns into a failed-spawn storm
 * (observed: 94 EADDRINUSE failures in registry.log). A port held by anything
 * that is not a healthy registry must still fail, so the error stays truthful.
 */

const cleanups: Array<() => Promise<void> | void> = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

/** Three call sites run the same command, so they share one definition. */
function start(port: number): Promise<unknown> {
	const cli = new Command();
	cli.exitOverride();
	registerRegistryCommand(cli);
	return cli.parseAsync(["node", "oab", "registry", "start", "--port", String(port)]);
}

describe("registry start idempotence", () => {
	it("exits cleanly when a healthy registry already serves the port", async () => {
		const healthy = createHttpServer((req, res) => {
			if (req.url === "/health") {
				res.setHeader("content-type", "application/json");
				res.end(JSON.stringify({ status: "ok", agents: 0 }));
				return;
			}
			res.statusCode = 404;
			res.end();
		});
		const port = await reserveTcpPort();
		const ready = Promise.withResolvers<void>();
		healthy.listen(port, "localhost", () => ready.resolve());
		await ready.promise;
		cleanups.push(() => {
			healthy.closeAllConnections();
			const closed = Promise.withResolvers<void>();
			healthy.close(() => closed.resolve());
			return closed.promise;
		});

		// Twice, to show the reuse path is stable rather than a one-shot.
		await expect(start(port)).resolves.toBeTruthy();
		await expect(start(port)).resolves.toBeTruthy();
	});

	it("still fails when the port is held by a socket that never answers", async () => {
		const silent = createTcpServer();
		const sockets = new Set<Socket>();
		silent.on("connection", (socket) => {
			sockets.add(socket);
			socket.on("close", () => sockets.delete(socket));
		});
		const port = await reserveTcpPort();
		const ready = Promise.withResolvers<void>();
		silent.listen(port, "localhost", () => ready.resolve());
		await ready.promise;
		cleanups.push(() => {
			for (const socket of sockets) socket.destroy();
			const closed = Promise.withResolvers<void>();
			silent.close(() => closed.resolve());
			return closed.promise;
		});

		// The health probe must time out rather than hang the caller.
		await expect(start(port)).rejects.toMatchObject({ code: "EADDRINUSE" });
	});

	it("still fails when another process answers 200 but is not a registry", async () => {
		const impostor = createHttpServer((_req, res) => {
			res.setHeader("content-type", "application/json");
			res.end(JSON.stringify({ status: "not-a-registry" }));
		});
		const port = await reserveTcpPort();
		const ready = Promise.withResolvers<void>();
		impostor.listen(port, "localhost", () => ready.resolve());
		await ready.promise;
		cleanups.push(() => {
			impostor.closeAllConnections();
			const closed = Promise.withResolvers<void>();
			impostor.close(() => closed.resolve());
			return closed.promise;
		});

		await expect(start(port)).rejects.toMatchObject({ code: "EADDRINUSE" });
	});
});
