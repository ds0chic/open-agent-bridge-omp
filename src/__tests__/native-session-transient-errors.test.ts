import { existsSync, mkdtempSync, readdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";

/**
 * R-NATIVE (L-B): the binding file is rewritten while another process may hold
 * it (Windows EPERM/EBUSY). The owner-guarded removal must never treat an
 * unreadable binding as an unowned one, and an atomic replace must ride out a
 * transient sharing violation instead of failing the publish.
 *
 * The error injection is at the `node:fs` boundary (the same functions the
 * module imports), which makes the Windows-only timing deterministic; the
 * `real-file smoke` describe block below runs the same operations against the
 * real filesystem without any injection.
 */

interface BoundaryHooks {
	read?: (path: string) => Error | undefined;
	rename?: (from: string, to: string) => Error | undefined;
}

const boundary: BoundaryHooks = {};

vi.mock("node:fs", async (importOriginal) => {
	const actual = await importOriginal<typeof import("node:fs")>();
	return {
		...actual,
		readFileSync: ((path: Parameters<typeof actual.readFileSync>[0], ...rest: unknown[]) => {
			const injected = boundary.read?.(String(path));
			if (injected) throw injected;
			return (actual.readFileSync as (...args: unknown[]) => unknown)(path, ...rest);
		}) as typeof actual.readFileSync,
		renameSync: ((from: Parameters<typeof actual.renameSync>[0], to: Parameters<typeof actual.renameSync>[1]) => {
			const injected = boundary.rename?.(String(from), String(to));
			if (injected) throw injected;
			(actual.renameSync as (...args: unknown[]) => void)(from, to);
		}) as typeof actual.renameSync,
	};
});

import {
	readSessionBinding,
	removeSessionBinding,
	writeSessionBinding,
} from "../client/native-session.js";

const dirs: string[] = [];

function tempDir(): string {
	const dir = mkdtempSync(join(tmpdir(), "oab-native-transient-"));
	dirs.push(dir);
	return dir;
}

function sharingViolation(): NodeJS.ErrnoException {
	const err = new Error("EPERM: operation not permitted, open 'binding'") as NodeJS.ErrnoException;
	err.code = "EPERM";
	return err;
}

afterEach(() => {
	boundary.read = undefined;
	boundary.rename = undefined;
	for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
	vi.restoreAllMocks();
});

describe("binding removal under a transient read error", () => {
	it("recovers the record after a transient read error", () => {
		const path = join(tempDir(), "omp-session-recovery.json");
		writeSessionBinding(path, {
			version: 1,
			client: "omp",
			sessionId: "live-session",
			owner: "live-owner",
			updatedAt: Date.now(),
		});

		let failures = 2;
		boundary.read = (candidate) => {
			if (candidate !== path || failures === 0) return undefined;
			failures--;
			return sharingViolation();
		};
		try {
			expect(readSessionBinding(path)?.sessionId).toBe("live-session");
		} finally {
			boundary.read = undefined;
		}
		expect(failures).toBe(0);
	});

	it("keeps a live binding when the owner cannot be verified", () => {
		const path = join(tempDir(), "omp-session-1.json");
		writeSessionBinding(path, {
			version: 1,
			client: "omp",
			sessionId: "live-session",
			owner: "live-owner",
			updatedAt: Date.now(),
		});

		boundary.read = (candidate) => (candidate === path ? sharingViolation() : undefined);
		try {
			// Surfacing the error is allowed; deleting the record is not.
			removeSessionBinding(path, "live-owner");
		} catch {
			// A bounded-retry implementation may surface the persistent EPERM.
		} finally {
			boundary.read = undefined;
		}

		// A read that failed transiently proves nothing about ownership: the
		// sidecar must survive so the live session stays addressable.
		expect(existsSync(path)).toBe(true);
		expect(readSessionBinding(path)?.sessionId).toBe("live-session");
	});
});

describe("binding publish under a transient rename error", () => {
	it("retries the atomic replace instead of failing the publish", () => {
		const path = join(tempDir(), "omp-session-2.json");
		let failures = 3;
		boundary.rename = (_from, to) => {
			if (to !== path) return undefined;
			if (failures > 0) {
				failures--;
				return sharingViolation();
			}
			return undefined;
		};

		try {
			writeSessionBinding(path, {
				version: 1,
				client: "omp",
				sessionId: "retried-session",
				owner: "owner",
				updatedAt: Date.now(),
			});
		} finally {
			boundary.rename = undefined;
		}

		expect(failures).toBe(0);
		expect(readSessionBinding(path)?.sessionId).toBe("retried-session");
	});

	it("surfaces a persistent failure while keeping the previous record", () => {
		const dir = tempDir();
		const path = join(dir, "omp-session-3.json");
		writeSessionBinding(path, {
			version: 1,
			client: "omp",
			sessionId: "old-session",
			owner: "owner",
			updatedAt: Date.now(),
		});

		boundary.rename = () => sharingViolation();
		try {
			expect(() =>
				writeSessionBinding(path, {
					version: 1,
					client: "omp",
					sessionId: "new-session",
					owner: "owner",
					updatedAt: Date.now(),
				}),
			).toThrow(/EPERM/);
		} finally {
			boundary.rename = undefined;
		}

		expect(readSessionBinding(path)?.sessionId).toBe("old-session");
		expect(readdirSync(dir).filter((name) => name.includes(".tmp"))).toEqual([]);
	});
});

describe("real-file smoke", () => {
	it("distinguishes a missing binding from a live one and enforces the owner guard", () => {
		const dir = tempDir();
		const path = join(dir, "omp-session-4.json");

		expect(readSessionBinding(path)).toBeNull();

		writeSessionBinding(path, {
			version: 1,
			client: "omp",
			sessionId: "session",
			owner: "owner-a",
			updatedAt: Date.now(),
		});
		expect(readSessionBinding(path)?.sessionId).toBe("session");

		removeSessionBinding(path, "owner-b");
		expect(readSessionBinding(path)?.sessionId).toBe("session");

		removeSessionBinding(path, "owner-a");
		expect(existsSync(path)).toBe(false);

		writeSessionBinding(path, {
			version: 1,
			client: "omp",
			sessionId: "session",
			updatedAt: Date.now(),
		});
		removeSessionBinding(path);
		expect(existsSync(path)).toBe(false);
		expect(existsSync(join(dir, `${basename(path)}.${process.pid}.tmp`))).toBe(false);
	});
});
