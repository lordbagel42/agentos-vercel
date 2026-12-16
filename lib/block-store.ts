import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { get, put } from "@vercel/blob";

const UPLOAD_CONCURRENCY = 16;
const PREFETCH_CONCURRENCY = 8;
// Functions get about 512 MB of /tmp, a third of which holds the sidecar.
const CACHE_LIMIT_BYTES = Number(process.env.AGENTOS_BLOCK_CACHE_BYTES ?? 128 * 1024 * 1024);
// The filesystem reads a block with many small ranged GETs, so keep the most
// recent blocks in memory as well.
const MEMORY_LIMIT_BYTES = 64 * 1024 * 1024;
// Upload early once a run holds this many bytes of new blocks in memory.
const PENDING_LIMIT_BYTES = 512 * 1024 * 1024;

// Content-addressed block storage in Vercel Blob.
//
// agentOS's chunked filesystem names every block by the BLAKE3 hash of its
// contents, so a block never changes once written. Blocks that are known to be
// in Blob are cached under `cache/` and shared by every VM on this instance.
//
// New blocks are written into a per-run Session instead of straight to Blob.
// The filesystem rewrites a whole block on every small write and frees the
// old one, so most new blocks are superseded within the same run. A session
// keeps them in memory, honors frees for blocks it created, and uploads only
// the survivors in `flush()`, before the metadata that references them is
// published.
export class BlockStore {
	private readonly sessions = new Map<string, Session>();
	private readonly inflight = new Map<string, Promise<Buffer | null>>();
	// Cached blocks in least-recently-used order, with their sizes.
	private readonly cached = new Map<string, number>();
	private cachedBytes = 0;
	private readonly hot = new Map<string, Buffer>();
	private hotBytes = 0;
	readonly cacheDir: string;

	constructor(private readonly root: string) {
		this.cacheDir = join(root, "cache");
	}

	open(): Session {
		const session = new Session(this, randomUUID());
		this.sessions.set(session.id, session);
		return session;
	}

	session(id: string): Session | undefined {
		return this.sessions.get(id);
	}

	close(session: Session): void {
		this.sessions.delete(session.id);
	}

	cachePath(key: string): string {
		return join(this.cacheDir, sha(key));
	}

	readPublished(key: string): Promise<Buffer | null> {
		const hot = this.hot.get(key);
		if (hot) {
			this.hot.delete(key);
			this.hot.set(key, hot);
			return Promise.resolve(hot);
		}
		let read = this.inflight.get(key);
		if (!read) {
			read = this.fetchPublished(key)
				.then((data) => {
					if (data) this.remember(key, data);
					return data;
				})
				.finally(() => this.inflight.delete(key));
			this.inflight.set(key, read);
		}
		return read;
	}

	private async fetchPublished(key: string): Promise<Buffer | null> {
		if (this.cached.has(key)) {
			try {
				const data = await readFile(this.cachePath(key));
				this.touch(key, data.length);
				return data;
			} catch (error) {
				if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
				this.forget(key);
			}
		}
		const result = await get(key, { access: "private", useCache: false });
		if (!result || result.statusCode !== 200) return null;
		const data = Buffer.from(await new Response(result.stream).arrayBuffer());
		await this.cache(key, data);
		return data;
	}

	// Best effort: a full /tmp must not fail a run whose upload succeeded.
	async cache(key: string, data: Buffer): Promise<void> {
		try {
			await writeAtomic(this.cacheDir, this.cachePath(key), data);
		} catch (error) {
			console.error(`[block-store] cache ${key}:`, (error as Error).message);
			return;
		}
		this.touch(key, data.length);
		for (const oldest of this.cached.keys()) {
			if (this.cachedBytes <= CACHE_LIMIT_BYTES) break;
			if (oldest === key) continue;
			this.forget(oldest);
			await rm(this.cachePath(oldest), { force: true });
		}
	}

	// Warm the cache with blocks a VM is likely to read, up to the cache size.
	async prefetch(keys: { key: string; size: number }[]): Promise<void> {
		let budget = CACHE_LIMIT_BYTES / 2;
		const wanted = keys.filter(({ key, size }) => {
			if (this.cached.has(key) || budget < size) return false;
			budget -= size;
			return true;
		});
		let next = 0;
		const worker = async () => {
			while (next < wanted.length) await this.readPublished(wanted[next++].key);
		};
		await Promise.all(Array.from({ length: PREFETCH_CONCURRENCY }, worker));
	}

	private remember(key: string, data: Buffer): void {
		if (this.hot.has(key)) return;
		this.hot.set(key, data);
		this.hotBytes += data.length;
		for (const [oldest, buffer] of this.hot) {
			if (this.hotBytes <= MEMORY_LIMIT_BYTES) break;
			this.hot.delete(oldest);
			this.hotBytes -= buffer.length;
		}
	}

	private touch(key: string, size: number): void {
		this.forget(key);
		this.cached.set(key, size);
		this.cachedBytes += size;
	}

	private forget(key: string): void {
		const size = this.cached.get(key);
		if (size === undefined) return;
		this.cached.delete(key);
		this.cachedBytes -= size;
	}
}

// New blocks of one live VM. A run's blocks collect in `pending`. At the end
// of the run `seal()` hands them to that run's save as a batch, and they stay
// readable from `uploading` until they are in Blob and the local cache, while
// the next run already writes into a fresh `pending`.
export class Session {
	private pending = new Map<string, Buffer>();
	private pendingBytes = 0;
	private readonly uploading = new Map<string, Buffer>();
	private early: { batch: Map<string, Buffer>; upload: Promise<void> }[] = [];

	constructor(
		private readonly store: BlockStore,
		readonly id: string,
	) {}

	async read(key: string): Promise<Buffer | null> {
		return this.pending.get(key) ?? this.uploading.get(key) ?? this.store.readPublished(key);
	}

	// Only blocks this VM wrote since it went live count as existing. Answering
	// from Blob would cost a round trip on every write, and answering from the
	// shared cache could resurrect a block that garbage collection deleted.
	async exists(key: string): Promise<boolean> {
		return this.pending.has(key) || this.uploading.has(key);
	}

	async write(key: string, data: Buffer): Promise<void> {
		if (this.pending.has(key)) return;
		this.pending.set(key, data);
		this.pendingBytes += data.length;
		// Upload in the background once a run holds too much in memory; the
		// sidecar's PUT must not wait for it. The run's save waits for it.
		if (this.pendingBytes > PENDING_LIMIT_BYTES) {
			const batch = this.take();
			const upload = this.upload(batch);
			// Failures surface when the save retries this batch.
			upload.catch(() => {});
			this.early.push({ batch, upload });
		}
	}

	// Free blocks the current run created. Blocks already handed to a save
	// stay: the snapshot being saved may reference them.
	async delete(keys: string[]): Promise<void> {
		for (const key of keys) {
			const data = this.pending.get(key);
			if (!data) continue;
			this.pending.delete(key);
			this.pendingBytes -= data.length;
		}
	}

	// End the current run: returns a promise that uploads its blocks, including
	// any it started uploading early.
	seal(): () => Promise<void> {
		const batch = this.take();
		const early = this.early;
		this.early = [];
		// Each call (one per save attempt) retries batches that failed.
		let current = this.upload(batch);
		current.catch(() => {});
		return async () => {
			current = current.catch(() => this.upload(batch));
			await Promise.all([...early.map((e) => (e.upload = e.upload.catch(() => this.upload(e.batch)))), current]);
		};
	}

	private take(): Map<string, Buffer> {
		const batch = this.pending;
		this.pending = new Map();
		this.pendingBytes = 0;
		for (const [key, data] of batch) this.uploading.set(key, data);
		return batch;
	}

	private async upload(batch: Map<string, Buffer>): Promise<void> {
		const keys = [...batch.keys()];
		let next = 0;
		const worker = async () => {
			while (next < keys.length) {
				const key = keys[next++];
				const data = batch.get(key) as Buffer;
				await put(key, data, {
					access: "private",
					addRandomSuffix: false,
					allowOverwrite: true,
					contentType: "application/octet-stream",
				});
				await this.store.cache(key, data);
				if (this.uploading.get(key) === data) this.uploading.delete(key);
			}
		};
		await Promise.all(Array.from({ length: UPLOAD_CONCURRENCY }, worker));
	}

	discard(): void {
		this.pending.clear();
		this.pendingBytes = 0;
		this.uploading.clear();
		this.early = [];
	}
}

async function writeAtomic(dir: string, path: string, data: Buffer): Promise<void> {
	await mkdir(dir, { recursive: true });
	const tmp = `${path}.${process.pid}.${randomUUID()}.tmp`;
	await writeFile(tmp, data);
	await rename(tmp, path);
}

function sha(value: string): string {
	return createHash("sha256").update(value).digest("hex");
}
