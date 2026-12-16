import { createHash, randomUUID } from "node:crypto";
import { createReadStream, createWriteStream, existsSync, rmSync, statSync } from "node:fs";
import { mkdir, open, readFile, rename, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { pipeline } from "node:stream/promises";
import { createZstdDecompress } from "node:zlib";
import { get, put } from "@vercel/blob";
import { waitUntil } from "@vercel/functions";
import { AgentOs, type AgentOsOptions } from "@rivet-dev/agentos";
import { BlockStore, type Session } from "./block-store.js";
import { startS3Shim } from "./s3-shim.js";
import { acquire, commit, type Head, type Lease, reacquire, release, SNAPSHOT_FILES, snapshotPath, vmPrefix } from "./vm-store.js";

// Functions may only write under /tmp. agentOS caches its sidecar and
// software under $XDG_CACHE_HOME, so point that there too.
const ROOT = process.env.AGENTOS_STATE_DIR ?? "/tmp/agentos";
process.env.XDG_CACHE_HOME ??= join(ROOT, "cache");

// The sidecar is a 155 MiB binary. It ships in the function bundle as
// zstd-compressed parts that a new instance decompresses into /tmp in
// parallel. Running it straight from the bundle does not work: the bundle's
// files load lazily, and a cold sidecar there can take over 30 seconds to
// create a VM. The build verified its checksum.
const VENDOR = join(process.cwd(), "vendor");
const SIDECAR_MANIFEST = join(VENDOR, "agentos-sidecar.json");

let ready: Promise<{ endpoint: string; store: BlockStore }> | undefined;

export function boot(): Promise<{ endpoint: string; store: BlockStore }> {
	ready ??= (async () => {
		const started = Date.now();
		if (!process.env.AGENTOS_SIDECAR_BIN && existsSync(SIDECAR_MANIFEST)) {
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
	await mkdir(dir, { recursive: true });
	if (!existsSync(bin)) {
		const manifest = JSON.parse(await readFile(SIDECAR_MANIFEST, "utf8")) as {
			size: number;
			parts: { file: string; offset: number }[];
		};
		const tmp = `${bin}.${process.pid}.tmp`;
		const file = await open(tmp, "w", 0o755);
		try {
			await file.truncate(manifest.size);
			await Promise.all(
				manifest.parts.map((part) =>
					pipeline(
						createReadStream(join(VENDOR, part.file)),
						createZstdDecompress(),
						createWriteStream("", { fd: file.fd, start: part.offset, autoClose: false }),
					),
				),
			);
		} finally {
			await file.close();
		}
		await rename(tmp, bin);
	}
	const wrapper = join(dir, "agentos-sidecar.sh");
	await writeFile(
		wrapper,
		`#!/bin/sh\nexec ${bin} "$@" --package-cache-dir ${join(ROOT, "packages")} --package-cache-min-free-bytes 0 --package-cache-max-bytes ${128 * 1024 * 1024}\n`,
		{ mode: 0o755 },
	);
	return wrapper;
}

export interface VmRun<T> {
	result: T;
	// Resolves to the published head once the run's changes are in Blob.
	persisted: Promise<Head>;
	timings: { leaseMs: number; restoreMs: number; bootMs: number; runMs: number; snapshotMs: number; warm: boolean };
}

// A VM kept running on this instance between requests.
//
// Runs on one VM are serialized, but saves are not on the request path: at
// the end of a run its state is copied synchronously and handed to a save
// that uploads it in the background, while the next run already starts. Saves
// publish in order through `chain`. While a run is queued or running, a save
// renews the lease instead of releasing it, so back-to-back runs never wait
// for Blob. Once everything is saved and idle, the lease is released, and the
// next run takes it back with one conditional write that also proves the
// live VM is still current.
interface LiveVm {
	id: string;
	vm: AgentOs;
	blocks: Session;
	dir: string;
	// The head as this instance last wrote it, and its ETag.
	head: Head;
	etag: string;
	// This instance holds the lease (head.lease is ours).
	holding: boolean;
	// A save decided to release the lease and its write may still be in flight.
	releasing: boolean;
	// Saves not finished yet.
	saving: number;
	// The last save; later saves wait for it.
	chain: Promise<unknown>;
	// Hashes of the last snapshot handed to a save.
	hashes: Record<string, string>;
	software: string[];
	// A save failed; the live state is ahead of anything that can be
	// published, so later saves refuse to publish.
	poisoned: boolean;
}

const live = new Map<string, LiveVm>();
// Serializes runs per VM on this instance.
const queues = new Map<string, Promise<unknown>>();
const waiting = new Map<string, number>();

// Time a run needs after its operation to save the VM and release the lease,
// kept free of the function's 800 s limit.
const PERSIST_RESERVE_MS = 60_000;
export const FUNCTION_LIMIT_MS = 800_000;
const MAX_LIVE_VMS = Number(process.env.AGENTOS_MAX_LIVE_VMS ?? 16);
// Renew a held lease before starting a run when less than this is left.
const LEASE_MARGIN_MS = 10 * 60 * 1000;
const FLUSH_SENTINEL = "/.agentos-vercel-flush-5f0c2b7e";

export interface VmConfig {
	software?: string[];
	// Wait until the run's changes are durable in Blob before returning.
	durable?: boolean;
}

// Run `fn` against VM `id`. `deadline` is when the function will be stopped;
// `fn` receives the time it may spend, and the run refuses to start when too
// little is left to finish and save.
export async function withVm<T>(
	id: string,
	deadline: number,
	fn: (vm: AgentOs, budgetMs: number) => Promise<T>,
	config: VmConfig = {},
): Promise<VmRun<T>> {
	waiting.set(id, (waiting.get(id) ?? 0) + 1);
	// A run stops counting as waiting just before it hands off its save, so
	// the save does not keep the lease for the run that produced it.
	let counted = true;
	const done = () => {
		if (!counted) return;
		counted = false;
		const left = (waiting.get(id) ?? 1) - 1;
		if (left > 0) waiting.set(id, left);
		else waiting.delete(id);
	};
	const previous = queues.get(id) ?? Promise.resolve();
	const run = previous
		.catch(() => {})
		.then(() => runVm(id, deadline, fn, config, done))
		.finally(done);
	queues.set(id, run);
	run
		.catch(() => {})
		.finally(() => {
			if (queues.get(id) === run) queues.delete(id);
		});
	const result = await run;
	waitUntil(result.persisted.catch(() => {}));
	if (config.durable) await result.persisted;
	return result;
}

function remaining(deadline: number): number {
	const ms = deadline - Date.now() - PERSIST_RESERVE_MS;
	if (ms < 5_000) {
		throw Object.assign(new Error("not enough time left in this request to run the VM; retry"), { status: 503 });
	}
	return ms;
}

// Make sure this instance holds the lease on a live VM. Returns false when
// the VM changed elsewhere and the live copy must be dropped.
async function holdLease(entry: LiveVm): Promise<boolean> {
	if (entry.releasing) await entry.chain.catch(() => {});
	const until = entry.head.lease?.until ?? 0;
	if (entry.holding && until - Date.now() > LEASE_MARGIN_MS) return true;
	await entry.chain.catch(() => {});
	if (entry.poisoned) return false;
	if (entry.holding) {
		const { head, etag } = await commit(entry.id, entry.head, entry.etag, null, true);
		entry.head = head;
		entry.etag = etag;
		return true;
	}
	const lease = await reacquire(entry.id, entry.head, entry.etag);
	if (!lease) return false;
	entry.head = lease.head;
	entry.etag = lease.etag;
	entry.holding = true;
	return true;
}

async function runVm<T>(
	id: string,
	deadline: number,
	fn: (vm: AgentOs, budgetMs: number) => Promise<T>,
	config: VmConfig,
	done: () => void,
): Promise<VmRun<T>> {
	const { endpoint, store } = await boot();
	remaining(deadline);
	let t = Date.now();
	let leaseMs = 0;
	let entry = live.get(id);
	if (entry) {
		const softwareChanged = config.software && config.software.join() !== entry.software.join();
		const held = !entry.poisoned && !softwareChanged && (await holdLease(entry).catch((error) => {
			console.error(`[runtime] keep lease on ${id}:`, error);
			return false;
		}));
		if (!held) {
			await drop(entry);
			entry = undefined;
		}
		leaseMs = Date.now() - t;
	}
	const warm = !!entry;
	let restoreMs = 0;
	let bootMs = 0;
	if (!entry) {
		t = Date.now();
		const lease = await acquire(id);
		leaseMs = Date.now() - t;
		// A directory per live copy, so cleaning up a dropped copy never
		// touches a newer one of the same VM.
		const dir = join(ROOT, "vms", id, randomUUID());
		try {
			t = Date.now();
			await restore(lease, dir);
			restoreMs = Date.now() - t;
			store
				.prefetch(blockKeys(id, join(dir, "fs.sqlite")))
				.catch((error) => console.error(`[runtime] prefetch ${id}:`, error));

			t = Date.now();
			const software = config.software ?? lease.head.software ?? [];
			const blocks = store.open();
			const vm = await AgentOs.create(vmOptions(id, dir, endpoint, blocks.id, software)).catch((error) => {
				store.close(blocks);
				throw error;
			});
			// Compare later snapshots against the state as booted. The downloaded
			// files differ from a live copy in header bytes alone, which would
			// make the first run publish even when it changed nothing.
			const { hashes } = await snapshotFiles(dir).catch(async (error) => {
				await vm.dispose().catch((e) => console.error(`[runtime] dispose ${id}:`, e));
				store.close(blocks);
				throw error;
			});
			bootMs = Date.now() - t;
			entry = {
				id,
				vm,
				blocks,
				dir,
				head: { ...lease.head, software },
				etag: lease.etag,
				holding: true,
				releasing: false,
				saving: 0,
				chain: Promise.resolve(),
				hashes,
				software,
				poisoned: false,
			};
			live.set(id, entry);
		} catch (error) {
			await rm(dir, { recursive: true, force: true }).catch(() => {});
			await release(lease, null).catch((e) => console.error(`[runtime] release ${id}:`, e));
			throw error;
		}
		await evictLiveVms(id);
	} else {
		// Mark as most recently used.
		live.delete(id);
		live.set(id, entry);
	}

	try {
		t = Date.now();
		const result = await fn(entry.vm, remaining(deadline));
		const runMs = Date.now() - t;
		t = Date.now();
		const snap = await snapshot(entry);
		const snapshotMs = Date.now() - t;
		done();
		const persisted = persist(entry, snap);
		return { result, persisted, timings: { leaseMs, restoreMs, bootMs, runMs, snapshotMs, warm } };
	} catch (error) {
		// The VM is in an unknown state: stop using it, let earlier saves finish,
		// and fall back to the last published snapshot.
		done();
		await drop(entry);
		throw error;
	}
}

// Capture the VM's state at the end of a run: stop processes it left behind,
// commit the filesystem's batched writes, and copy the SQLite files.
async function snapshot(entry: LiveVm) {
	for (const process of await entry.vm.process.list()) {
		if (process.state !== "running") continue;
		await entry.vm.process
			.kill(process.pid)
			.then(() => entry.vm.process.wait(process.pid))
			.catch((error) => console.error(`[runtime] kill leftover process ${process.pid}:`, error));
	}
	// File content writes stay in an open SQLite transaction until a namespace
	// change commits it, and there is no API to flush it. Creating and removing
	// a file is such a change. Only do it when a write transaction is open: it
	// also touches the root directory's times, which would make every run look
	// like a change.
	if (writeTransactionOpen(join(entry.dir, "fs.sqlite"))) {
		await entry.vm.filesystem.writeFile(FLUSH_SENTINEL, "");
		await entry.vm.filesystem.remove(FLUSH_SENTINEL);
	}
	const files = await snapshotFiles(entry.dir);
	const uploadBlocks = entry.blocks.seal();
	return { ...files, uploadBlocks };
}

// Whether another connection holds a write transaction on the database.
function writeTransactionOpen(path: string): boolean {
	const db = new DatabaseSync(path, { timeout: 0 });
	try {
		db.exec("BEGIN IMMEDIATE");
		db.exec("ROLLBACK");
		return false;
	} catch (error) {
		if (/locked|busy/i.test((error as Error).message)) return true;
		throw error;
	} finally {
		db.close();
	}
}

// Publish one run's snapshot after the saves before it. While another run is
// queued or running, keep the lease; otherwise release it. A save that still
// fails after retries poisons the live VM: it is dropped once idle, and the
// VM falls back to the last published snapshot.
function persist(entry: LiveVm, snap: Awaited<ReturnType<typeof snapshot>>): Promise<Head> {
	const changed = SNAPSHOT_FILES.some((f) => snap.hashes[f] !== entry.hashes[f]);
	entry.hashes = snap.hashes;
	entry.saving++;
	const job = entry.chain
		.catch(() => {})
		.then(async () => {
			if (entry.poisoned) throw new Error(`an earlier save of VM ${entry.id} failed; this run's changes were not published`);
			let lastError: unknown;
			for (let attempt = 0; attempt < 3; attempt++) {
				try {
					// Blocks always upload, even when the snapshot is unchanged: the
					// session already counts them as stored, so later snapshots may
					// reference them without writing them again.
					let snapshotId: string | null = null;
					if (changed) snapshotId = randomUUID();
					const id = snapshotId;
					{
						// The snapshot's files may upload alongside its blocks: nothing
						// references either until the head names the snapshot.
						await Promise.all([
							snap.uploadBlocks(),
							...(id === null ? [] : SNAPSHOT_FILES).map((f) =>
								put(snapshotPath(entry.id, id as string, f), snap.data[f], {
									access: "private",
									addRandomSuffix: false,
									allowOverwrite: false,
									contentType: "application/vnd.sqlite3",
								}),
							),
						]);
					}
					// Keep the lease while runs or later saves still need it.
					const keep = (waiting.get(entry.id) ?? 0) > 0 || entry.saving > 1;
					entry.releasing = !keep;
					try {
						const { head, etag } = await commit(entry.id, entry.head, entry.etag, snapshotId, keep);
						entry.head = head;
						entry.etag = etag;
						entry.holding = keep;
					} finally {
						entry.releasing = false;
					}
					return entry.head;
				} catch (error) {
					lastError = error;
					console.error(`[runtime] save ${entry.id} attempt ${attempt + 1}:`, error);
					if (/lost the lease/.test(String((error as Error).message))) break;
					await new Promise((r) => setTimeout(r, 500 * 2 ** attempt));
				}
			}
			entry.poisoned = true;
			throw lastError;
		});
	entry.chain = job;
	job.finally(() => entry.saving--).catch(() => {});
	// Drop a poisoned VM before the save settles, so the release happens
	// inside the request's waitUntil instead of after it.
	const settled = job.catch(async (error) => {
		if ((waiting.get(entry.id) ?? 0) === 0) await drop(entry, false);
		throw error;
	});
	return settled;
}

// Consistent copies of the VM's SQLite files, read through SQLite while the
// VM keeps running. VACUUM INTO output is deterministic, so equal hashes mean
// nothing changed.
async function snapshotFiles(dir: string) {
	const data: Record<string, Buffer> = {};
	const hashes: Record<string, string> = {};
	for (const f of SNAPSHOT_FILES) {
		const out = join(dir, `${f}.snapshot`);
		await rm(out, { force: true });
		const db = new DatabaseSync(join(dir, f), { readOnly: true });
		try {
			db.exec(`VACUUM INTO '${out.replaceAll("'", "''")}'`);
		} finally {
			db.close();
		}
		data[f] = await readFile(out);
		await rm(out, { force: true });
		hashes[f] = createHash("sha256").update(data[f]).digest("hex");
	}
	return { data, hashes };
}

// Stop using a live VM: wait for its saves, release the lease if this
// instance still holds it, and dispose of the VM.
async function drop(entry: LiveVm, waitForSaves = true): Promise<void> {
	if (live.get(entry.id) !== entry) return;
	live.delete(entry.id);
	if (waitForSaves) await entry.chain.catch(() => {});
	if (entry.holding) {
		await commit(entry.id, entry.head, entry.etag, null, false).catch((error) =>
			console.error(`[runtime] release ${entry.id}:`, error),
		);
		entry.holding = false;
	}
	await entry.vm.dispose().catch((error) => console.error(`[runtime] dispose ${entry.id}:`, error));
	entry.blocks.discard();
	(await boot()).store.close(entry.blocks);
	await rm(entry.dir, { recursive: true, force: true });
}

// Keep at most MAX_LIVE_VMS VMs running; dispose the least recently used idle
// ones. Their state is published once their saves finish.
async function evictLiveVms(current: string): Promise<void> {
	for (const entry of [...live.values()]) {
		if (live.size <= MAX_LIVE_VMS) return;
		if (entry.id === current || waiting.has(entry.id)) continue;
		await drop(entry);
	}
}

// Download the leased snapshot into a fresh local directory.
async function restore(lease: Lease, dir: string): Promise<void> {
	const snapshot = lease.head.snapshot;
	await rm(dir, { recursive: true, force: true });
	await mkdir(dir, { recursive: true });
	if (!snapshot) return;
	await Promise.all(
		SNAPSHOT_FILES.map(async (f) => {
			const blob = await get(snapshotPath(lease.vmId, snapshot, f), { access: "private", useCache: false });
			if (!blob || blob.statusCode !== 200) throw new Error(`missing ${f} of snapshot ${snapshot} for VM ${lease.vmId}`);
			await writeFile(join(dir, f), Buffer.from(await new Response(blob.stream).arrayBuffer()));
		}),
	);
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
					// Files the API creates belong to the guest user, as on agentOS's
					// default root; the plugin otherwise makes them root's.
					uid: 1000,
					gid: 1000,
					credentials: { accessKeyId: "loopback", secretAccessKey: "loopback" },
				},
			},
		},
		permissions: { network: "allow" },
	} as AgentOsOptions;
}
