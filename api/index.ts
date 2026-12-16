import { timingSafeEqual } from "node:crypto";
import type { AgentOs } from "@rivet-dev/agentos";
import { collectGarbage } from "../lib/gc.js";
import { boot, FUNCTION_LIMIT_MS, withVm } from "../lib/runtime.js";
import { destroy, readHead, validateVmId, VmBusyError } from "../lib/vm-store.js";

// HTTP API for durable agentOS VMs. Every VM request leases the VM, runs one
// operation in it, and saves it to Vercel Blob. VMs stay running on the
// instance between requests, so a warm request costs one Blob write.
//
//   GET    /vms/:id                  status
//   POST   /vms/:id/exec             {command, cwd?, env?, stdin?, timeoutMs?, stream?}
//   POST   /vms/:id/js               {source, timeoutMs?}
//   GET    /vms/:id/files/<path>     read a file
//   PUT    /vms/:id/files/<path>     write a file (request body)
//   GET    /vms/:id/ls/<path>        list a directory recursively
//   PUT    /vms/:id/software         {packages: ["git", "curl"]} installed at every boot
//   DELETE /vms/:id                  delete the VM's snapshots
//   GET    /gc[?dryRun=1]            delete blocks no VM references (daily cron)

async function handle(request: Request): Promise<Response> {
	const deadline = Date.now() + FUNCTION_LIMIT_MS;
	// By default a response returns as soon as the operation finishes, and the
	// VM is saved to Blob right after; ?durable=1 waits for the save.
	const durable = new URL(request.url).searchParams.get("durable") === "1";
	const url = new URL(request.url);
	const path = url.pathname.replace(/^\/api(?=\/|$)/, "") || "/";
	if (path === "/" || path === "/health") {
		return json({ ok: true, service: "agentos-vercel" });
	}
	if (!authorized(request, path)) return json({ error: "unauthorized" }, 401);

	if (path === "/gc") {
		return json(await collectGarbage(url.searchParams.get("dryRun") === "1"));
	}
	const match = /^\/vms\/([^/]+)(?:\/(exec|js|files|ls|software)(\/.*)?)?$/.exec(path);
	if (!match) return json({ error: "not found" }, 404);
	const id = validateVmId(decodeURIComponent(match[1]));
	const action = match[2];
	const guestPath = decodeURIComponent(match[3] ?? "/");

	if (!action) {
		if (request.method === "GET") {
			const current = await readHead(id);
			return current ? json({ id, ...current.head }) : json({ error: "VM not found" }, 404);
		}
		if (request.method === "DELETE") return json({ id, deleted: await destroy(id) });
		return json({ error: "method not allowed" }, 405);
	}

	if (action === "exec" && request.method === "POST") {
		const body = (await request.json()) as ExecBody;
		if (typeof body.command !== "string") return json({ error: "command must be a string" }, 400);
		if (body.stream) return streamExec(id, body, deadline, durable, request.signal);
		const run = await withVm(id, deadline, (vm, budget) => exec(vm, body, budget, request.signal), { durable });
		return json({ id, ...(await saved(run, durable)), timings: run.timings, ...run.result });
	}
	if (action === "js" && request.method === "POST") {
		const body = (await request.json()) as { source?: string; timeoutMs?: number };
		if (typeof body.source !== "string") return json({ error: "source must be a string" }, 400);
		const run = await withVm(id, deadline, (vm, budget) =>
			vm.javascript.execute(body.source as string, {
				timeoutMs: Math.min(body.timeoutMs ?? budget, budget),
				signal: request.signal,
				output: { capture: "all" },
			}),
			{ durable },
		);
		return json({ id, ...(await saved(run, durable)), timings: run.timings, ...run.result });
	}
	if (action === "files" && request.method === "GET") {
		const run = await withVm(id, deadline, async (vm) => {
			try {
				return await vm.filesystem.readFile(guestPath);
			} catch (error) {
				return error as Error;
			}
		}, { durable });
		if (run.result instanceof Error) return json({ error: run.result.message }, 404);
		return new Response(run.result as Uint8Array<ArrayBuffer>, { headers: { "content-type": "application/octet-stream" } });
	}
	if (action === "files" && request.method === "PUT") {
		const data = new Uint8Array(await request.arrayBuffer());
		const run = await withVm(id, deadline, async (vm) => {
			const parent = guestPath.slice(0, guestPath.lastIndexOf("/")) || "/";
			await vm.filesystem.mkdir(parent, { recursive: true });
			await vm.filesystem.writeFile(guestPath, data);
		}, { durable });
		return json({ id, ...(await saved(run, durable)), path: guestPath, bytes: data.length, timings: run.timings });
	}
	if (action === "software" && request.method === "PUT") {
		const body = (await request.json()) as { packages?: unknown };
		const packages = body.packages;
		if (!Array.isArray(packages) || !packages.every((p) => typeof p === "string" && /^[a-z0-9][a-z0-9._-]*$/.test(p))) {
			return json({ error: "packages must be an array of registry package names" }, 400);
		}
		const run = await withVm(id, deadline, async (vm) => (await vm.software.list()).map((s) => s.packageName), { software: packages, durable });
		return json({ id, ...(await saved(run, durable)), software: packages, installed: run.result });
	}
	if (action === "ls" && request.method === "GET") {
		const run = await withVm(id, deadline, (vm) => vm.filesystem.readdirRecursive(guestPath), { durable });
		return json({ id, ...(await saved(run, durable)), entries: run.result });
	}
	return json({ error: "method not allowed" }, 405);
}

interface ExecBody {
	command: string;
	cwd?: string;
	env?: Record<string, string>;
	stdin?: string;
	timeoutMs?: number;
	stream?: boolean;
}

// `budget` is the time left before the run must persist the VM, so commands
// stop in time for the run to save its work and release the lease.
function exec(
	vm: AgentOs,
	body: ExecBody,
	budget: number,
	// Stops the command when the client disconnects.
	signal: AbortSignal,
	onStdout?: (c: Uint8Array) => void,
	onStderr?: (c: Uint8Array) => void,
) {
	return vm.process.exec(body.command, {
		cwd: body.cwd,
		env: body.env,
		stdin: body.stdin,
		timeoutMs: Math.min(body.timeoutMs ?? budget, budget),
		signal,
		onStdout,
		onStderr,
		output: { capture: onStdout ? "none" : "all" },
	});
}

// Newline-delimited JSON: {"stdout": "..."} and {"stderr": "..."} lines as
// output arrives, then one {"exit": {...}} or {"error": "..."} line.
function streamExec(id: string, body: ExecBody, deadline: number, durable: boolean, signal: AbortSignal): Response {
	const encoder = new TextEncoder();
	const decoder = { stdout: new TextDecoder(), stderr: new TextDecoder() };
	const stream = new ReadableStream<Uint8Array>({
		async start(controller) {
			const send = (value: unknown) => controller.enqueue(encoder.encode(`${JSON.stringify(value)}\n`));
			try {
				const run = await withVm(id, deadline, (vm, budget) =>
					exec(
						vm,
						body,
						budget,
						signal,
						(c) => send({ stdout: decoder.stdout.decode(c, { stream: true }) }),
						(c) => send({ stderr: decoder.stderr.decode(c, { stream: true }) }),
					),
					{ durable },
				);
				const { exitCode, outcome, error } = run.result;
				send({ exit: { exitCode, outcome, error, ...(await saved(run, durable)), timings: run.timings } });
			} catch (error) {
				send({ error: (error as Error).message });
			}
			controller.close();
		},
	});
	return new Response(stream, { headers: { "content-type": "application/x-ndjson" } });
}

// The API token opens everything; Vercel Cron's CRON_SECRET opens only /gc.
// The generation a durable request saved; omitted when the save is still running.
async function saved(run: { persisted: Promise<{ gen: number }> }, durable: boolean) {
	return durable ? { gen: (await run.persisted).gen } : {};
}

function authorized(request: Request, path: string): boolean {
	const given = Buffer.from(request.headers.get("authorization")?.replace(/^Bearer\s+/i, "") ?? "");
	const matches = (expected: string | undefined) =>
		!!expected && given.length === Buffer.byteLength(expected) && timingSafeEqual(given, Buffer.from(expected));
	return matches(process.env.AGENTOS_API_TOKEN) || (path === "/gc" && matches(process.env.CRON_SECRET));
}

function json(value: unknown, status = 200): Response {
	return Response.json(value, { status });
}

async function route(request: Request): Promise<Response> {
	try {
		return await handle(request);
	} catch (error) {
		if (error instanceof VmBusyError) return json({ error: error.message }, 409);
		const status = (error as { status?: number }).status;
		if (status && status < 500) return json({ error: (error as Error).message }, status);
		console.error("[api]", request.method, request.url, error);
		return json({ error: (error as Error).message }, 500);
	}
}

// Start unpacking the sidecar while the instance takes its first request.
boot().catch((error) => console.error("[api] boot failed:", error));

export { route as DELETE, route as GET, route as POST, route as PUT };
