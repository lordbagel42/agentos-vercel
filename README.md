# agentOS on Vercel

Durable [Rivet agentOS](https://rivet.dev/agentos) VMs that run inside a Vercel Function and keep their filesystem in Vercel Blob. Each request wakes a VM by ID, runs one operation, and puts it back to sleep in Blob, so any function instance can serve any VM.

## How it works

agentOS runs VMs in a Rust sidecar process that hosts V8 isolates and a WebAssembly POSIX userland. This project embeds it with `@rivet-dev/agentos` and replaces the two pieces Rivet normally provides, the control plane and its S3-backed storage:

- **Sidecar.** The 155 MiB Linux sidecar ships gzipped in the function bundle (Vercel caps bundles at 250 MB) and is unpacked into `/tmp` once per instance, in about 3 seconds. A wrapper script passes package-cache flags the client does not expose, because the default cache demands 512 MB of free disk.
- **Filesystem.** The VM's root filesystem uses agentOS's own `chunked_s3` plugin. Its S3 endpoint is a loopback server inside the function that stores content-addressed blocks in Blob under `vms/<id>/blocks/<blake3>`. File metadata lives in a SQLite file next to the VM's core SQLite database.
- **Write path.** The chunked filesystem rewrites a whole block on every small write and frees the old one. New blocks therefore stay in memory for the length of a run, freed ones are dropped, and only the survivors are uploaded before the run publishes its metadata.
- **Durability and ownership.** Each run that changes a VM publishes its two SQLite files as a new snapshot under `vms/<id>/snapshots/<run id>/`, written create-only. `vms/<id>/head.json` names the current snapshot and holds a 15-minute lease. Every change to it is a compare-and-swap on its ETag, so one run owns a VM at a time, a crashed owner's lease expires on its own, and a run that lost its lease can't publish or overwrite anything. Requests for the same VM on one instance queue in memory; requests on other instances retry for 10 seconds and then get `409`. A run will not start unless it has time to finish and persist before the function's limit.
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

A VM is created on first use. A command's timeout is capped at the time left in the request minus 60 seconds, so the run can persist before the function's 800-second limit. Streaming exec reports failures as an `{"error"}` line after a `200`, because the response has already started.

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

## Performance on Vercel (Pro, 3 GB, pdx1)

| Step | Typical |
| --- | --- |
| New instance: unpack sidecar | 2.5 to 3 s, once per instance |
| Take lease | 100 to 200 ms |
| Restore on a different instance | about 50 ms, plus block reads on demand |
| Boot VM | 30 to 250 ms |
| Persist after a change | 200 to 450 ms |

Whole-file writes and a shallow `git clone` of a small repository take seconds; `npm install lodash` takes about 11 seconds, against 3 seconds on agentOS's in-memory root. Streaming many small writes into one large file is slow: writing 20 MB with `head -c` in 8 KiB writes takes about 30 seconds, because every write rewrites a 256 KiB block through the loopback S3 endpoint. Processes, terminals, and servers do not survive between requests, the same as a Rivet actor going to sleep.
