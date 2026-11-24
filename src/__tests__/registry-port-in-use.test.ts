import { mkdtempSync, rmSync } from "node:fs";
import { createServer, type AddressInfo, type Server } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { RegistryServer } from "../registry/server.js";

const cleanups: Array<() => void | Promise<void>> = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

async function occupyPort(): Promise<number> {
	const blocker: Server = createServer();
	await new Promise<void>((resolve) => blocker.listen(0, "localhost", resolve));
	cleanups.push(() => new Promise<void>((resolve) => blocker.close(() => resolve())));
	return (blocker.address() as AddressInfo).port;
}

describe("RegistryServer on an occupied port", () => {
	it("rejects with EADDRINUSE and can still be stopped", async () => {
		const port = await occupyPort();
		const dir = mkdtempSync(join(tmpdir(), "oab-port-"));
		cleanups.push(() => rmSync(dir, { recursive: true, force: true }));

		const server = new RegistryServer(port, join(dir, "registry.sqlite"));
		await expect(server.start()).rejects.toMatchObject({ code: "EADDRINUSE" });
		await expect(server.stop()).resolves.toBeUndefined();
	}, 30_000);
});
