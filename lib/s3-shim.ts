import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import type { BlockStore } from "./block-store.js";

// A loopback S3 endpoint for the sidecar's `chunked_s3` filesystem plugin.
// It implements the object calls that plugin makes (GetObject with ranges,
// PutObject, HeadObject, CopyObject, DeleteObject(s)) on top of a BlockStore
// backed by Vercel Blob. Each VM run mounts its own bucket name, which is the
// ID of its block Session. Signatures are not checked: the server only
// listens on 127.0.0.1 inside the function.
export async function startS3Shim(store: BlockStore): Promise<{ endpoint: string; server: Server }> {
	const server = createServer((req, res) => {
		handle(store, req, res).catch((error: Error) => {
			console.error("[s3-shim]", req.method, req.url, error);
			if (!res.headersSent) sendError(res, 500, "InternalError", error.message);
			else res.destroy(error);
		});
	});
	await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
	server.unref();
	const { port } = server.address() as AddressInfo;
	return { endpoint: `http://127.0.0.1:${port}`, server };
}

async function handle(store: BlockStore, req: IncomingMessage, res: ServerResponse): Promise<void> {
	const url = new URL(req.url ?? "/", "http://localhost");
	// Path style: /<bucket>/<key...>
	const [, bucket, ...rest] = url.pathname.split("/");
	const key = decodeURIComponent(rest.join("/"));
	const session = store.session(bucket ?? "");
	if (process.env.SHIM_DEBUG) console.error("[s3-shim]", req.method, key, req.headers["content-length"] ?? "");
	if (!session) return sendError(res, 404, "NoSuchBucket", String(bucket));

	if (req.method === "POST" && url.searchParams.has("delete")) {
		const xml = (await readBody(req)).toString("utf8");
		const keys = [...xml.matchAll(/<Key>([^<]*)<\/Key>/g)].map((m) => unescapeXml(m[1]));
		await session.delete(keys);
		res.writeHead(200, { "content-type": "application/xml" });
		res.end('<?xml version="1.0" encoding="UTF-8"?><DeleteResult></DeleteResult>');
		return;
	}
	if (!key) return sendError(res, 400, "InvalidRequest", "missing bucket or key");

	switch (req.method) {
		case "HEAD": {
			if (!(await session.exists(key))) return sendError(res, 404, "NoSuchKey", key, true);
			res.writeHead(200, { "content-length": 0 });
			res.end();
			return;
		}
		case "GET": {
			const data = await session.read(key);
			if (!data) return sendError(res, 404, "NoSuchKey", key);
			const range = parseRange(req.headers.range, data.length);
			if (range === "invalid") return sendError(res, 416, "InvalidRange", String(req.headers.range));
			const body = range ? data.subarray(range.start, range.end + 1) : data;
			res.writeHead(range ? 206 : 200, {
				"content-type": "application/octet-stream",
				"content-length": body.length,
				etag: `"${key.split("/").pop()}"`,
				...(range ? { "content-range": `bytes ${range.start}-${range.end}/${data.length}` } : {}),
			});
			res.end(body);
			return;
		}
		case "PUT": {
			const source = req.headers["x-amz-copy-source"];
			if (typeof source === "string") {
				const sourceKey = decodeURIComponent(source.replace(/^\/?[^/]+\//, ""));
				const data = await session.read(sourceKey);
				if (!data) return sendError(res, 404, "NoSuchKey", sourceKey);
				await session.write(key, data);
				res.writeHead(200, { "content-type": "application/xml" });
				res.end(
					`<?xml version="1.0" encoding="UTF-8"?><CopyObjectResult><ETag>"${key}"</ETag></CopyObjectResult>`,
				);
				return;
			}
			const raw = await readBody(req);
			const data = isAwsChunked(req) ? decodeAwsChunked(raw) : raw;
			await session.write(key, data);
			res.writeHead(200, { etag: `"${key.split("/").pop()}"`, "content-length": 0 });
			res.end();
			return;
		}
		case "DELETE":
			await session.delete([key]);
			res.writeHead(204);
			res.end();
			return;
		default:
			return sendError(res, 405, "MethodNotAllowed", String(req.method));
	}
}

function parseRange(header: string | undefined, size: number): { start: number; end: number } | null | "invalid" {
	if (!header) return null;
	const match = /^bytes=(\d*)-(\d*)$/.exec(header.trim());
	if (!match) return "invalid";
	let start: number;
	let end: number;
	if (match[1] === "") {
		const suffix = Number(match[2]);
		start = Math.max(0, size - suffix);
		end = size - 1;
	} else {
		start = Number(match[1]);
		end = match[2] === "" ? size - 1 : Math.min(Number(match[2]), size - 1);
	}
	if (start >= size && size > 0) return "invalid";
	if (size === 0) return null;
	return { start, end };
}

function isAwsChunked(req: IncomingMessage): boolean {
	const encoding = String(req.headers["content-encoding"] ?? "");
	const sha = String(req.headers["x-amz-content-sha256"] ?? "");
	return encoding.includes("aws-chunked") || sha.startsWith("STREAMING-");
}

// aws-chunked framing: "<hex len>[;ext]\r\n<data>\r\n" repeated, ending with
// a zero-length chunk followed by optional trailers.
function decodeAwsChunked(raw: Buffer): Buffer {
	const parts: Buffer[] = [];
	let offset = 0;
	for (;;) {
		const lineEnd = raw.indexOf("\r\n", offset);
		if (lineEnd < 0) throw new Error("malformed aws-chunked body");
		const size = Number.parseInt(raw.subarray(offset, lineEnd).toString("latin1").split(";")[0], 16);
		if (!Number.isFinite(size)) throw new Error("malformed aws-chunked size");
		offset = lineEnd + 2;
		if (size === 0) break;
		parts.push(raw.subarray(offset, offset + size));
		offset += size + 2;
	}
	return Buffer.concat(parts);
}

async function readBody(req: IncomingMessage): Promise<Buffer> {
	const chunks: Buffer[] = [];
	for await (const chunk of req) chunks.push(chunk as Buffer);
	return Buffer.concat(chunks);
}

function sendError(res: ServerResponse, status: number, code: string, message: string, noBody = false): void {
	const body = `<?xml version="1.0" encoding="UTF-8"?><Error><Code>${code}</Code><Message>${escapeXml(message)}</Message></Error>`;
	res.writeHead(status, { "content-type": "application/xml", "content-length": noBody ? 0 : Buffer.byteLength(body) });
	res.end(noBody ? undefined : body);
}

function unescapeXml(value: string): string {
	return value
		.replace(/&#(\d+);/g, (_, n) => String.fromCharCode(Number(n)))
		.replace(/&lt;/g, "<")
		.replace(/&gt;/g, ">")
		.replace(/&quot;/g, '"')
		.replace(/&apos;/g, "'")
		.replace(/&amp;/g, "&");
}

function escapeXml(value: string): string {
	return value.replace(/[<>&"']/g, (c) => `&#${c.charCodeAt(0)};`);
}
