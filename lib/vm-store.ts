import { randomUUID } from "node:crypto";
import { BlobPreconditionFailedError, del, get, list, put } from "@vercel/blob";

// Everything a VM owns lives under `vms/<id>/`:
//
//   head.json                 current snapshot and the lease
//   snapshots/<snapshot>/     the two SQLite files of one published snapshot
//   blocks/<blake3>           content-addressed file blocks
//
// Every change to head.json is a compare-and-swap on its ETag, so exactly one
// run owns a VM at a time, and a crashed owner's lease expires on its own.
// Snapshot IDs are unique per publishing run and their files are written
// create-only, so a run that outlives its lease can never overwrite state
// another run published.

export const SNAPSHOT_FILES = ["agentos.sqlite", "fs.sqlite"] as const;
const LEASE_MS = 15 * 60 * 1000;

export interface Head {
	gen: number;
	// ID of the published snapshot, or null before the first one.
	snapshot: string | null;
	// Registry packages installed at every boot, such as "git" or "curl".
	software?: string[];
	lease: { holder: string; until: number } | null;
	// Unique per write, so a writer can recognize its own write after a retry.
	writer: string;
	createdAt: string;
	updatedAt: string;
}

export class VmBusyError extends Error {
	constructor(readonly vmId: string, readonly until: number) {
		super(`VM ${vmId} is leased by another request until ${new Date(until).toISOString()}`);
	}
}

export function validateVmId(id: string): string {
	if (!/^[a-z0-9][a-z0-9_-]{0,62}$/.test(id)) {
		throw Object.assign(new Error("VM IDs are 1 to 63 lowercase letters, digits, '-' or '_'"), { status: 400 });
	}
	return id;
}

export const vmPrefix = (id: string) => `vms/${id}/`;
const headPath = (id: string) => `vms/${id}/head.json`;
export const snapshotPath = (id: string, snapshot: string, file: string) => `vms/${id}/snapshots/${snapshot}/${file}`;

export async function readHead(id: string): Promise<{ head: Head; etag: string } | null> {
	const result = await get(headPath(id), { access: "private", useCache: false });
	if (!result || result.statusCode !== 200) return null;
	return { head: (await new Response(result.stream).json()) as Head, etag: result.blob.etag };
}

// Compare-and-swap head.json. Returns the new ETag, or null when another
// writer got there first. @vercel/blob retries failed requests, so a write
// that landed but lost its response comes back as a conflict; reading the
// head back and finding our own `writer` turns that into a success.
async function swapHead(id: string, head: Omit<Head, "writer">, etag: string | null): Promise<string | null> {
	const writer = randomUUID();
	try {
		const result = await put(headPath(id), JSON.stringify({ ...head, writer }), {
			access: "private",
			addRandomSuffix: false,
			contentType: "application/json",
			cacheControlMaxAge: 60,
			...(etag ? { ifMatch: etag } : { allowOverwrite: false }),
		});
		return result.etag;
	} catch (error) {
		if (!isConflict(error)) throw error;
		const current = await readHead(id);
		return current?.head.writer === writer ? current.etag : null;
	}
}

export interface Lease {
	vmId: string;
	holder: string;
	head: Head;
	etag: string;
	created: boolean;
}

// Take the VM's lease, creating the VM on first use. Retries while another
// run holds it, until `waitMs` passes, then fails with VmBusyError.
export async function acquire(id: string, waitMs = 10_000): Promise<Lease> {
	const holder = randomUUID();
	const deadline = Date.now() + waitMs;
	for (let attempt = 0; ; attempt++) {
		const now = Date.now();
		const current = await readHead(id);
		const lease = { holder, until: now + LEASE_MS };
		const stamp = new Date(now).toISOString();
		if (!current) {
			const head = { gen: 0, snapshot: null, lease, createdAt: stamp, updatedAt: stamp };
			const etag = await swapHead(id, head, null);
			if (etag) return { vmId: id, holder, head: { ...head, writer: "" }, etag, created: true };
		} else if (!current.head.lease || current.head.lease.until <= now) {
			const head = { ...current.head, lease, updatedAt: stamp };
			const etag = await swapHead(id, head, current.etag);
			if (etag) return { vmId: id, holder, head, etag, created: false };
		}
		if (Date.now() >= deadline) throw new VmBusyError(id, current?.head.lease?.until ?? now);
		await new Promise((r) => setTimeout(r, Math.min(2000, 100 * 2 ** attempt)));
	}
}

// Take the lease again from the head this instance last wrote. One
// conditional write proves nobody changed the VM since, so a VM kept alive in
// memory is current. Returns null when the head moved on.
export async function reacquire(id: string, head: Head, etag: string): Promise<Lease | null> {
	const holder = randomUUID();
	const now = Date.now();
	const next = { ...head, lease: { holder, until: now + LEASE_MS }, updatedAt: new Date(now).toISOString() };
	const newEtag = await swapHead(id, next, etag);
	return newEtag ? { vmId: id, holder, head: { ...next, writer: "" }, etag: newEtag, created: false } : null;
}

// Write the head that `etag` names, as its current lease holder: publish
// `snapshot` as the next generation when it is set, and either renew the
// lease (`keep`) or release it. Throws when the lease was lost, in which case
// nothing becomes visible.
export async function commit(
	id: string,
	base: Head,
	etag: string,
	snapshot: string | null,
	keep: boolean,
): Promise<{ head: Head; etag: string }> {
	const now = Date.now();
	const head = {
		...base,
		gen: snapshot ? base.gen + 1 : base.gen,
		snapshot: snapshot ?? base.snapshot,
		lease: keep && base.lease ? { holder: base.lease.holder, until: now + LEASE_MS } : null,
		updatedAt: new Date(now).toISOString(),
	};
	const newEtag = await swapHead(id, head, etag);
	if (!newEtag) throw new Error(`lost the lease on VM ${id}; this run's changes were not published`);
	if (snapshot && base.snapshot) {
		// The old snapshot is unreferenced now; GC removes it if this fails.
		const old = SNAPSHOT_FILES.map((f) => snapshotPath(id, base.snapshot as string, f));
		del(old).catch((error: Error) => console.error(`[vm-store] delete old snapshot of ${id}:`, error));
	}
	return { head: { ...head, writer: "" }, etag: newEtag };
}

// Release the lease, publishing `snapshot` when it is set.
export async function release(lease: Lease, snapshot: string | null): Promise<{ head: Head; etag: string }> {
	return commit(lease.vmId, lease.head, lease.etag, snapshot, false);
}

// Delete everything the VM owns, while holding its lease. The head goes last,
// so a VM is never left without a head while its files remain.
export async function destroy(id: string): Promise<boolean> {
	const lease = await acquire(id, 0);
	const paths: string[] = [];
	for await (const blob of listAll(vmPrefix(id))) {
		if (blob.pathname !== headPath(id)) paths.push(blob.pathname);
	}
	for (let i = 0; i < paths.length; i += 500) await del(paths.slice(i, i + 500));
	await del(headPath(id));
	return !lease.created;
}

export async function* listAll(prefix: string) {
	let cursor: string | undefined;
	do {
		const page = await list({ prefix, cursor, limit: 1000 });
		yield* page.blobs;
		cursor = page.hasMore ? page.cursor : undefined;
	} while (cursor);
}

function isConflict(error: unknown): boolean {
	if (error instanceof BlobPreconditionFailedError) return true;
	// Creating head.json with allowOverwrite: false fails when it exists.
	return error instanceof Error && /already exists/i.test(error.message);
}
