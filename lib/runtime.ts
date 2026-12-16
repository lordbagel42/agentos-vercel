import { createHash } from "node:crypto";
import { createReadStream, createWriteStream, existsSync, rmSync, statSync } from "node:fs";
import { chmod, mkdir, readdir, readFile, rename, rm, stat, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { pipeline } from "node:stream/promises";
import { DatabaseSync } from "node:sqlite";
import { createGunzip } from "node:zlib";
import { get, put } from "@vercel/blob";
import { AgentOs, type AgentOsOptions } from "@rivet-dev/agentos";
import { BlockStore } from "./block-store.js";
import { startS3Shim } from "./s3-shim.js";
import { acquire, type Head, type Lease, release, SNAPSHOT_FILES, snapshotPath, vmPrefix } from "./vm-store.js";

// Functions may only write under /tmp. agentOS caches its sidecar and
// software under $XDG_CACHE_HOME, so point that there too.
const ROOT = process.env.AGENTOS_STATE_DIR ?? "/tmp/agentos";
process.env.XDG_CACHE_HOME ??= join(ROOT, "cache");

// The sidecar is a 155 MiB binary. It ships gzipped in the function bundle to
// stay under Vercel's 250 MB limit and is unpacked into /tmp on cold start.
const SIDECAR_ARCHIVE = join(process.cwd(), "vendor", "agentos-sidecar.gz");
const SIDECAR_SHA256 = join(process.cwd(), "vendor", "agentos-sidecar.sha256");

let ready: Promise<{ endpoint: string; store: BlockStore }> | undefined;

export function boot(): Promise<{ endpoint: string; store: BlockStore }> {
	ready ??= (async () => {
		const started = Date.now();
		if (!process.env.AGENTOS_SIDECAR_BIN && existsSync(SIDECAR_ARCHIVE)) {
			process.env.AGENTOS_SIDECAR_BIN = await unpackSidecar();
		}
		const store = new BlockStore(join(ROOT, "blocks"));
		const { endpoint } = await startS3Shim(store);
		console.log(`[runtime] booted in ${Date.now() - started} ms`);
		return { endpoint, store };
	})().catch((error) => {
		ready = undefined;
		throw error;
	});
	return ready;
}

// Returns a wrapper that adds package cache flags the client does not expose:
// the default cache keeps a 512 MB free-disk reserve, more than /tmp has.
async function unpackSidecar(): Promise<string> {
	const dir = join(ROOT, "sidecar");
	const bin = join(dir, "agentos-sidecar");
	const wrapper = join(dir, "agentos-sidecar.sh");
	if (!existsSync(bin)) await unpackTo(bin);
	await writeFile(
		wrapper,
		`#!/bin/sh\nexec ${bin} "$@" --package-cache-dir ${join(ROOT, "packages")} --package-cache-min-free-bytes 0 --package-cache-max-bytes ${128 * 1024 * 1024}\n`,
		{ mode: 0o755 },
	);
	return wrapper;
}

async function unpackTo(bin: string): Promise<void> {
	const dir = join(ROOT, "sidecar");
	await mkdir(dir, { recursive: true });
	const tmp = `${bin}.${process.pid}.tmp`;
	const hash = createHash("sha256");
	const out = createWriteStream(tmp);
	await pipeline(createReadStream(SIDECAR_ARCHIVE), createGunzip(), async function* (source) {
		for await (const chunk of source) {
			hash.update(chunk as Buffer);
			yield chunk;
		}
	}, out);
	const expected = (await readFile(SIDECAR_SHA256, "utf8")).trim();
	const actual = hash.digest("hex");
	if (actual !== expected) throw new Error(`sidecar checksum mismatch: expected ${expected}, got ${actual}`);
	await chmod(tmp, 0o755);
	await rename(tmp, bin);
}

export interface VmRun<T> {
	result: T;
	head: Head;
	timings: { leaseMs: number; restoreMs: number; bootMs: number; runMs: number; persistMs: number };
}

// In-process queue per VM, so concurrent requests that land on the same
// instance wait for each other instead of fighting over the Blob lease.
const queues = new Map<string, Promise<unknown>>();

// Time a run needs after its operation to persist the VM and release the
// lease, kept free of the function's 800 s limit.
const PERSIST_RESERVE_MS = 60_000;
export const FUNCTION_LIMIT_MS = 800_000;
const MAX_LOCAL_VMS = 16;

export interface VmConfig {
	software?: string[];
}

// Run `fn` against VM `id`. `deadline` is when the function will be stopped;
// `fn` receives the time it may spend, and the run refuses to start when too
// little is left to finish and persist.
export function withVm<T>(
	id: string,
	deadline: number,
	fn: (vm: AgentOs, budgetMs: number) => Promise<T>,
	config: VmConfig = {},
): Promise<VmRun<T>> {
	const previous = queues.get(id) ?? Promise.resolve();
	const run = previous.catch(() => {}).then(() => runVm(id, deadline, fn, config));
	queues.set(id, run);
	run.finally(() => {
		if (queues.get(id) === run) queues.delete(id);
	}).catch(() => {});
	return run;
}

function remaining(deadline: number): number {
	const ms = deadline - Date.now() - PERSIST_RESERVE_MS;
	if (ms < 5_000) {
		throw Object.assign(new Error("not enough time left in this request to run the VM; retry"), { status: 503 });
	}
	return ms;
}

async function runVm<T>(
	id: string,
	deadline: number,
	fn: (vm: AgentOs, budgetMs: number) => Promise<T>,
	config: VmConfig,
): Promise<VmRun<T>> {
	const { endpoint, store } = await boot();
	remaining(deadline);
	let t = Date.now();
	const lease = await acquire(id);
	const leaseMs = Date.now() - t;
	const dir = join(ROOT, "vms", id);
	const blocks = store.open();
	let committed = false;
	try {
		t = Date.now();
		const before = await restore(lease, dir);
		const restoreMs = Date.now() - t;
		store
			.prefetch(blockKeys(id, join(dir, "fs.sqlite")))
			.catch((error) => console.error(`[runtime] prefetch ${id}:`, error));

		t = Date.now();
		const software = config.software ?? lease.head.software ?? [];
		const vm = await AgentOs.create(vmOptions(id, dir, endpoint, blocks.id, software));
		lease.head.software = software;
		const bootMs = Date.now() - t;

		t = Date.now();
		let result: T;
		try {
			result = await fn(vm, remaining(deadline));
		} finally {
			await vm.dispose();
		}
		const runMs = Date.now() - t;

		t = Date.now();
		const after = await hashFiles(dir);
		const changed = SNAPSHOT_FILES.some((f) => before[f] !== after[f]);
		let snapshot: string | null = null;
		if (changed) {
			// Blocks first, then the metadata that points at them. The snapshot
			// ID is this run's lease holder, so its files are written only once.
			await blocks.flush();
			snapshot = lease.holder;
			await Promise.all(
				SNAPSHOT_FILES.map(async (f) =>
					put(snapshotPath(id, snapshot as string, f), await readFile(join(dir, f)), {
						access: "private",
						addRandomSuffix: false,
						allowOverwrite: false,
						contentType: "application/vnd.sqlite3",
					}),
				),
			);
		}
		const head = await release(lease, snapshot);
		committed = true;
		await writeFile(join(dir, "snapshot"), String(head.snapshot));
		return { result, head, timings: { leaseMs, restoreMs, bootMs, runMs, persistMs: Date.now() - t } };
	} finally {
		store.close(blocks);
		if (!committed) {
			blocks.discard();
			// The local copy may be ahead of what was published. Drop it so the
			// next run restores the published snapshot, and hand back the lease.
			await rm(dir, { recursive: true, force: true });
			await release(lease, null).catch((error) => console.error(`[runtime] release ${id}:`, error));
		}
		await evictLocalVms(id);
	}
}

// Make the local SQLite files match the leased snapshot, downloading them
// unless this instance already has that exact snapshot from an earlier run.
async function restore(lease: Lease, dir: string): Promise<Record<string, string>> {
	const snapshot = lease.head.snapshot;
	const local = await readFile(join(dir, "snapshot"), "utf8").catch(() => null);
	if (local !== String(snapshot)) {
		await rm(dir, { recursive: true, force: true });
		await mkdir(dir, { recursive: true });
		if (snapshot) {
			await Promise.all(
				SNAPSHOT_FILES.map(async (f) => {
					const blob = await get(snapshotPath(lease.vmId, snapshot, f), { access: "private", useCache: false });
					if (!blob || blob.statusCode !== 200) throw new Error(`missing ${f} of snapshot ${snapshot} for VM ${lease.vmId}`);
					await writeFile(join(dir, f), Buffer.from(await new Response(blob.stream).arrayBuffer()));
				}),
			);
		}
		await writeFile(join(dir, "snapshot"), String(snapshot));
	}
	return hashFiles(dir);
}

// Keep the local copies of at most MAX_LOCAL_VMS idle VMs in /tmp.
async function evictLocalVms(current: string): Promise<void> {
	const root = join(ROOT, "vms");
	const entries = await readdir(root).catch(() => [] as string[]);
	if (entries.length <= MAX_LOCAL_VMS) return;
	const idle = await Promise.all(
		entries
			.filter((name) => name !== current && !queues.has(name))
			.map(async (name) => ({ name, mtime: (await stat(join(root, name))).mtimeMs })),
	);
	idle.sort((a, b) => a.mtime - b.mtime);
	for (const { name } of idle.slice(0, entries.length - MAX_LOCAL_VMS)) {
		await rm(join(root, name), { recursive: true, force: true });
	}
}

// Every block the root filesystem in `metadataPath` references, smallest
// inode first.
export function blockKeys(id: string, metadataPath: string): { key: string; size: number }[] {
	if (!existsSync(metadataPath)) return [];
	const db = new DatabaseSync(metadataPath, { readOnly: true });
	try {
		const rows = db
			.prepare("SELECT block_key, MAX(len) AS len FROM agentos_fs_chunks GROUP BY block_key ORDER BY MIN(ino), MIN(chunk_index)")
			.all();
		return rows.map((row) => ({ key: `${vmPrefix(id)}blocks/${row.block_key}`, size: Number(row.len) }));
	} finally {
		db.close();
		removeEmptyWal(metadataPath);
	}
}

// A read-only open of a WAL database can leave empty -wal and -shm files.
function removeEmptyWal(path: string): void {
	const wal = `${path}-wal`;
	if (existsSync(wal) && statSync(wal).size > 0) throw new Error(`${wal} holds uncommitted pages`);
	rmSync(wal, { force: true });
	rmSync(`${path}-shm`, { force: true });
}

async function hashFiles(dir: string): Promise<Record<string, string>> {
	const out: Record<string, string> = {};
	for (const f of SNAPSHOT_FILES) {
		for (const suffix of ["-wal", "-journal"]) {
			if (existsSync(join(dir, f + suffix))) throw new Error(`${f}${suffix} still exists after the VM closed`);
		}
		const data = await readFile(join(dir, f)).catch(() => null);
		out[f] = data ? createHash("sha256").update(data).digest("hex") : "";
	}
	return out;
}

function vmOptions(id: string, dir: string, endpoint: string, bucket: string, software: string[]): AgentOsOptions {
	return {
		software: software.map((name) => ({ registry: name })),
		database: { type: "sqlite_file", path: join(dir, "agentos.sqlite") },
		rootFilesystem: {
			type: "native",
			plugin: {
				id: "chunked_s3",
				config: {
					bucket,
					prefix: vmPrefix(id),
					endpoint,
					region: "us-east-1",
					metadataPath: join(dir, "fs.sqlite"),
					chunkSize: 256 * 1024,
					credentials: { accessKeyId: "loopback", secretAccessKey: "loopback" },
				},
			},
		},
		permissions: { network: "allow" },
	} as AgentOsOptions;
}
