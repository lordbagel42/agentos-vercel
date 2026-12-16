// Run garbage collection from a shell: npx tsx scripts/gc.mts [--dry-run]
import { collectGarbage } from "../lib/gc.ts";
console.log(await collectGarbage(process.argv.includes("--dry-run")));
