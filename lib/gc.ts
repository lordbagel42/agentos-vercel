import { rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { del, get, list } from "@vercel/blob";
import { blockKeys } from "./runtime.js";
import { acquire, listAll, release, SNAPSHOT_FILES, snapshotPath, VmBusyError, vmPrefix } from "./vm-store.js";

export interface GcReport {
	vms: number;
	skippedBusy: string[];
	deleted: number;
	deletedBytes: number;
}

// Mark and sweep, one VM at a time. Blocks and snapshots are private to their
// VM, and GC holds the VM's lease while it sweeps, so no run can upload or
// publish anything for that VM in the meantime. Anything under the VM's
// prefix that its current snapshot does not reference is garbage: blocks
// superseded by later snapshots, old snapshots whose deletion failed, and
// uploads from runs that crashed or lost their lease. A prefix without a head
// is a VM whose deletion was interrupted.
export async function collectGarbage(dryRun = false): Promise<GcReport> {
	const report: GcReport = { vms: 0, skippedBusy: [], deleted: 0, deletedBytes: 0 };
	for (const folder of await listVmFolders()) {
		const id = folder.slice("vms/".length, -1);
		let lease: Awaited<ReturnType<typeof acquire>>;
		try {
			lease = await acquire(id, 0);
		} catch (error) {
			if (error instanceof VmBusyError) {
				report.skippedBusy.push(id);
				continue;
			}
			throw error;
		}
		report.vms++;
		try {
			const keep = new Set<string>([`${folder}head.json`]);
			const snapshot = lease.created ? null : lease.head.snapshot;
			if (snapshot) {
				for (const f of SNAPSHOT_FILES) keep.add(snapshotPath(id, snapshot, f));
				for (const { key } of await referencedBlocks(id, snapshot)) keep.add(key);
			}
			const doomed: string[] = [];
			for await (const blob of listAll(folder)) {
				if (keep.has(blob.pathname)) continue;
				doomed.push(blob.pathname);
				report.deletedBytes += blob.size;
			}
			report.deleted += doomed.length;
			if (!dryRun) for (let i = 0; i < doomed.length; i += 500) await del(doomed.slice(i, i + 500));
		} finally {
			// The lease created a head for a prefix that had none; remove it again.
			if (lease.created) await del(`${folder}head.json`);
			else await release(lease, null);
		}
	}
	return report;
}

async function referencedBlocks(id: string, snapshot: string) {
	const meta = await get(snapshotPath(id, snapshot, "fs.sqlite"), { access: "private", useCache: false });
	if (!meta || meta.statusCode !== 200) throw new Error(`VM ${id} has no fs.sqlite in snapshot ${snapshot}; not sweeping it`);
	const path = join(tmpdir(), `gc-${id}-${snapshot}.sqlite`);
	await writeFile(path, Buffer.from(await new Response(meta.stream).arrayBuffer()));
	try {
		return blockKeys(id, path);
	} finally {
		await rm(path, { force: true });
	}
}

async function listVmFolders(): Promise<string[]> {
	const folders: string[] = [];
	let cursor: string | undefined;
	do {
		const page = await list({ prefix: "vms/", mode: "folded", cursor, limit: 1000 });
		folders.push(...page.folders);
		cursor = page.hasMore ? page.cursor : undefined;
	} while (cursor);
	return folders.filter((f) => vmPrefix(f.slice(4, -1)) === f);
}
