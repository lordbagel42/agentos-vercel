// Drive the API handler in-process against real Vercel Blob.
import { POST, GET, PUT } from "../api/index.ts";
const auth = { authorization: `Bearer ${process.env.AGENTOS_API_TOKEN}` };
const base = "http://local/api/vms/" + (process.argv[2] ?? "local-test");
const show = async (label: string, r: Response) => console.log(label, r.status, (await r.text()).slice(0, 600));
await show("exec1", await POST(new Request(base + "/exec", { method: "POST", headers: auth, body: JSON.stringify({ command: "echo hi > /home/agentos/a.txt; date >> /home/agentos/log.txt; cat /home/agentos/log.txt" }) })));
await show("put", await PUT(new Request(base + "/files/home/agentos/proj/x.js", { method: "PUT", headers: auth, body: "console.log('from file', 6*7)" })));
await show("exec2", await POST(new Request(base + "/exec", { method: "POST", headers: auth, body: JSON.stringify({ command: "node /home/agentos/proj/x.js && cat /home/agentos/a.txt" }) })));
await show("get", await GET(new Request(base + "/files/home/agentos/a.txt", { headers: auth })));
await show("status", await GET(new Request(base, { headers: auth })));
// Live VMs keep the process running; exit once the saves are done.
await new Promise((r) => setTimeout(r, 3000));
process.exit(0);
