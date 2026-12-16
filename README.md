# agentOS on Vercel

Durable [Rivet agentOS](https://rivet.dev/agentos) VMs that run inside Vercel Functions and keep their filesystem in Vercel Blob. A VM stays running on the function instance that last used it, so a warm request costs 20 to 200 ms from inside the same region, and any other instance can still take the VM over from Blob.

## How it works

agentOS runs VMs in a Rust sidecar process that hosts V8 isolates and a WebAssembly POSIX userland. This project embeds it with `@rivet-dev/agentos` and replaces the two pieces Rivet normally provides, the control plane and its S3-backed storage:

- **Sidecar.** The 155 MiB Linux sidecar ships in the function bundle as eight zstd-compressed parts, which a new instance unpacks into `/tmp` in parallel in about 1.5 to 2 seconds. Running it straight from the bundle doesn't work: bundle files load lazily, and a cold sidecar there can take over 30 seconds to create a VM. A wrapper script passes package-cache flags the client does not expose, because the default cache demands 512 MB of free disk.
- **Live VMs.** After a request, the VM keeps running in the instance's memory, up to 16 per instance. Vercel's Fluid compute sends most requests for a VM back to the same instance, which runs them with no restore and no boot.
- **Saves after the response.** At the end of a request the run copies the VM's state (about 5 ms) and returns. A background save then uploads it and publishes it, in order, while the next request can already run. Add `?durable=1` to wait for the save. Without it, a crashed instance loses up to the last few seconds of changes, and the VM reopens from its last saved state.
- **Filesystem.** The VM's root filesystem uses agentOS's own `chunked_s3` plugin. Its S3 endpoint is a loopback server inside the function that stores content-addressed blocks in Blob under `vms/<id>/blocks/<blake3>`. File metadata lives in a SQLite file next to the VM's core SQLite database.
- **Write path.** The chunked filesystem rewrites a whole block on every small write and frees the old one. New blocks therefore stay in memory for the length of a run, freed ones are dropped, and only the survivors are uploaded before the run publishes its metadata.
- **Durability and ownership.** Each save that changes a VM publishes its two SQLite files as a new snapshot under `vms/<id>/snapshots/<uuid>/`, written create-only. `vms/<id>/head.json` names the current snapshot and holds a 15-minute lease. Every change to it is a compare-and-swap on its ETag, so one instance owns a VM at a time, a crashed owner's lease expires on its own, and an instance that lost its lease can't publish or overwrite anything. An instance keeps the lease while requests are queued and releases it once the VM is idle and saved. The next request on that instance takes it back with one compare-and-swap, which also proves no other instance changed the VM meanwhile; if one did, the live copy is dropped and the VM reloads from Blob. Requests for a VM leased by another instance retry for 10 seconds and then get `409`. A run will not start unless it has time to finish and save before the function's limit.
- **Garbage collection.** A daily cron (`/gc`) takes each VM's lease in turn and deletes whatever under its prefix the current snapshot doesn't reference: superseded blocks, old snapshots, and uploads from runs that crashed. Holding the lease means no run can upload or publish for that VM while it sweeps.

Rivet's control plane cannot run on Functions: it is a long-running service that replicates writes across disks in three zones before offloading to object storage. This project keeps agentOS's VM runtime and storage format and drops the control plane.

## API

Every route except `/health` needs `Authorization: Bearer $AGENTOS_API_TOKEN`.

| Route | Does |
| --- | --- |
| `POST /vms/:id/exec` | Run a shell command. Body: `{command, cwd?, env?, stdin?, timeoutMs?, stream?}`. With `stream: true` the response is NDJSON `{stdout}`/`{stderr}` lines, then `{exit}`. |
| `POST /vms/:id/js` | Run JavaScript in the VM's Node-compatible runtime. Body: `{source, timeoutMs?}`. |
| `PUT /vms/:id/software` | Set registry packages installed at every boot, such as `{"packages": ["git", "curl"]}`. |
| `GET` / `PUT /vms/:id/files/<path>` | Read or write a file. |
| `GET /vms/:id/ls/<path>` | List a directory recursively. |
| `GET` / `DELETE /vms/:id` | Show or delete a VM. |
| `GET /gc?dryRun=1` | Report or delete unreferenced blocks. |

A VM is created on first use. Disconnecting stops the request's command. A command agentOS refuses to start, such as one over its 1 MiB argument limit, returns `outcome: "failed"` with the reason in `error.message` and no `exitCode`. Known upstream agentOS bugs: process substitution (`< <(...)`) and `stdin` over 64 KiB fail with EAGAIN after 30 seconds. Responses include the saved generation `gen` only with `?durable=1`, since otherwise the save is still running. A command's timeout is capped at the time left in the request minus 60 seconds, so the run can persist before the function's 800-second limit. Streaming exec reports failures as an `{"error"}` line after a `200`, because the response has already started.

```bash
curl -X POST https://agentos-vercel.vercel.app/vms/demo/exec \
  -H "authorization: Bearer $AGENTOS_API_TOKEN" -H 'content-type: application/json' \
  -d '{"command": "echo hello >> /home/agentos/log.txt && cat /home/agentos/log.txt"}'
```

## Deploy

1. Create a private Blob store and connect it to the project, which sets `BLOB_READ_WRITE_TOKEN`.
2. Set `AGENTOS_API_TOKEN` and `CRON_SECRET` to random values.
3. `vercel deploy --prod`. The build runs `scripts/vendor-sidecar.mjs`, which downloads the sidecar matching the installed `@rivet-dev/agentos` and checks it against the checksums that package ships.

`scripts/e2e.sh <url>` runs the end-to-end checks against a deployment. `scripts/local-api.mts` drives the handler in-process against real Blob.

## Performance on Vercel (Pro, 3 GB, iad1)

Measured from a function in the same region, which is where a caller such as an agent on Vercel would be:

| Request | Typical |
| --- | --- |
| Warm: file write or read | 20 to 30 ms |
| Warm: JavaScript | 40 to 100 ms (the first JavaScript run on an instance takes about 700 ms) |
| Warm: shell command with two or three processes | 100 to 150 ms |
| Warm, after the VM went idle and released its lease | add about 70 ms |
| VM not live on this instance | about 400 ms |
| New function instance | about 2.5 s |

Whole-file writes and a shallow `git clone` of a small repository take seconds; `npm install lodash` takes about 11 seconds. Streaming many small writes into one large file is slow: writing 20 MB with `head -c` in 8 KiB writes takes about 30 seconds, because every write rewrites a 256 KiB block through the loopback S3 endpoint. Processes, terminals, and servers do not survive between requests: a run stops any it left behind, so its saved state is what the next request sees.
