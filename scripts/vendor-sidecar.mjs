// Fetch the agentOS sidecar for linux x64 at the exact version of the
// installed @rivet-dev/agentos, verify it against the checksums that package
// ships, and store it zstd-compressed in vendor/ for the function bundle.
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { constants, zstdCompressSync } from "node:zlib";

const TARGET = "x86_64-unknown-linux-gnu";
const pkgDir = join(process.cwd(), "node_modules", "@rivet-dev", "agentos");
const { version, assets } = JSON.parse(await readFile(join(pkgDir, "sidecar-checksums.json"), "utf8"));
const asset = assets[TARGET];
if (!asset) throw new Error(`no ${TARGET} sidecar in @rivet-dev/agentos ${version}`);

const vendor = join(process.cwd(), "vendor");
const shaFile = join(vendor, "agentos-sidecar.sha256");
if (existsSync(shaFile) && (await readFile(shaFile, "utf8")).trim() === asset.sha256) {
	console.log(`[vendor-sidecar] ${version} already vendored`);
	process.exit(0);
}

const cached = join(process.env.XDG_CACHE_HOME ?? join(process.env.HOME ?? "/tmp", ".cache"), "agentos", version, TARGET, "agentos-sidecar");
let binary;
if (existsSync(cached)) {
	binary = await readFile(cached);
} else {
	const url = `https://releases.rivet.dev/agent-os/${version}/sidecar/agentos-sidecar-${TARGET}`;
	console.log(`[vendor-sidecar] downloading ${url}`);
	const response = await fetch(url);
	if (!response.ok) throw new Error(`download ${url}: ${response.status}`);
	binary = Buffer.from(await response.arrayBuffer());
}
const sha256 = createHash("sha256").update(binary).digest("hex");
if (sha256 !== asset.sha256 || binary.length !== asset.size) {
	throw new Error(`sidecar ${version} checksum mismatch: expected ${asset.sha256}, got ${sha256}`);
}
await rm(vendor, { recursive: true, force: true });
await mkdir(vendor, { recursive: true });
// Independently compressed parts, so a new instance can decompress them in
// parallel on every core.
const PARTS = 8;
const partSize = Math.ceil(binary.length / PARTS);
const parts = [];
for (let i = 0; i < PARTS; i++) {
	const data = binary.subarray(i * partSize, (i + 1) * partSize);
	const file = `agentos-sidecar.${i}.zst`;
	await writeFile(join(vendor, file), zstdCompressSync(data, { params: { [constants.ZSTD_c_compressionLevel]: 19 } }));
	parts.push({ file, offset: i * partSize, size: data.length });
}
await writeFile(join(vendor, "agentos-sidecar.json"), JSON.stringify({ size: binary.length, parts }));
await writeFile(shaFile, `${sha256}\n`);
console.log(`[vendor-sidecar] vendored sidecar ${version} (${binary.length} bytes)`);
