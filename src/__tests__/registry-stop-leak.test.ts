import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { RegistryServer } from "../registry/server.js";

/**
 * D-10 (real repro, recovery role): RegistryServer.stop() clears every timer
 * except the 15 s WebSocket ping interval, because that interval is cleared
 * only from the WSS "close" event and stop() never closes the WSS. A stopped
 * registry must leave no live timer behind.
 */

const cleanups: Array<() => void> = [];
afterEach(() => {
	vi.restoreAllMocks();
	for (const cleanup of cleanups.splice(0).reverse()) cleanup();
});

describe("RegistryServer shutdown", () => {
	it("clears the WebSocket ping interval when stopped", async () => {
		const dir = mkdtempSync(join(tmpdir(), "oab-stop-"));
		cleanups.push(() => rmSync(dir, { recursive: true, force: true }));

		const created: Array<{ handle: unknown; ms: number }> = [];
		const cleared = new Set<unknown>();
		const realSetInterval = globalThis.setInterval;
		const realClearInterval = globalThis.clearInterval;
		vi.spyOn(globalThis, "setInterval").mockImplementation(((
			callback: (...args: unknown[]) => void,
			ms?: number,
			...args: unknown[]
		) => {
			const handle = realSetInterval(callback, ms, ...args);
			created.push({ handle, ms: ms ?? 0 });
			return handle;
		}) as typeof setInterval);
		vi.spyOn(globalThis, "clearInterval").mockImplementation(((handle: unknown) => {
			cleared.add(handle);
			return realClearInterval(handle as Parameters<typeof clearInterval>[0]);
		}) as typeof clearInterval);

		const server = new RegistryServer(0, join(dir, "registry.sqlite"));
		await server.start();
		const pingIntervals = created.filter((entry) => entry.ms === 15_000);
		expect(pingIntervals.length).toBeGreaterThan(0);

		await server.stop();

		const live = pingIntervals.filter((entry) => !cleared.has(entry.handle));
		expect(live).toEqual([]);
	}, 30_000);
});
