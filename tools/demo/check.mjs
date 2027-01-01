// Runs every R block of site/demo.Rmd on the built disk, in order, under Node,
// in two fresh sessions. Fails if a block errors, if the two runs differ, or if
// an error ends the session. Writes OUT/recorded.json (what the page shows
// where it cannot run live) and records which disk pieces are read, so the page
// can fetch them ahead. Usage: node check.mjs UNKERNEL_NODE_ENTRY OUT
import { readFileSync, statSync, writeFileSync } from "node:fs";
import { pathToFileURL } from "node:url";
import { gunzipSync } from "node:zlib";

const [entry, out] = process.argv.slice(2);
const { createKernel } = await import(pathToFileURL(entry));
const src = readFileSync(new URL("../../site/demo/session.js", import.meta.url));
const { pieceDisk, startSession } = await import(`data:text/javascript;base64,${src.toString("base64")}`);
const page = readFileSync(new URL("../../site/demo.Rmd", import.meta.url), "utf8");
const blocks = [...page.matchAll(/^```r\n([\s\S]*?)^```$/gm)].map((m) => m[1].replace(/\n$/, ""));
if (!blocks.length) throw new Error("no R blocks found in site/demo.Rmd");

const file = `${out}/disk/manifest.json`;
const manifest = JSON.parse(readFileSync(file, "utf8"));
const seconds = (t) => ((Date.now() - t) / 1000).toFixed(1);
let failed = false;
const fail = (...why) => { console.log("FAILED:", ...why); failed = true; };

async function session() {
  const disk = pieceDisk(manifest, async (n) => new Uint8Array(gunzipSync(readFileSync(`${out}/disk/${n}.bin`))));
  let text = "";
  const t = Date.now();
  const s = await startSession({ createKernel, disk, onOutput: (x) => { text += x; } });
  console.log(`R ready after ${seconds(t)} s`);
  const run = async (code) => {
    text = "";
    const status = await s.run(code);
    return { code, output: text.trimEnd(), status };
  };
  return { disk, run };
}

async function runPage(run) {
  const records = [];
  for (const b of blocks) {
    const t = Date.now(), r = await run(b);
    console.log(`--- ${r.status}, ${seconds(t)} s\n${b}\n>>>\n${r.output}`);
    if (r.status !== "ok") fail("a block of the page did not run");
    records.push(r);
  }
  return records;
}

const first = await session();
const recorded = await runPage(first.run);
const pieces = [...first.disk.touched];

const search = recorded.find((r) => r.code.includes("lancedb_search("));
if (!search || !/^5\s/m.test(search.output) || /^6\s/m.test(search.output)) fail("the search block should print 5 rows");

// An error must be reported and must not end the session; text must be UTF-8.
const bad = await first.run("lancedb_count_rows(no_such_table)");
const good = await first.run("cat(nchar('D\u00fan Laoghaire'))");
if (bad.status !== "error" || !bad.output.includes("no_such_table") || good.status !== "ok" || good.output !== "13") {
  fail("session check:", JSON.stringify([bad, good]));
}

const second = await runPage((await session()).run);
if (JSON.stringify(second) !== JSON.stringify(recorded)) fail("two runs gave different output");

writeFileSync(`${out}/recorded.json`, JSON.stringify(recorded, null, 1) + "\n");
manifest.preload = pieces;
const bytes = pieces.reduce((n, i) => n + statSync(`${out}/disk/${manifest.chunks[i]}.bin`).size, 0)
  + statSync(`${out}/unkernel/unkernel.wasm`).size;
manifest.downloadMB = Math.ceil(bytes / 5e6) * 5;
writeFileSync(file, JSON.stringify(manifest));
console.log(`${pieces.length} pieces used, about ${manifest.downloadMB} MB with the kernel`);
process.exit(failed ? 1 : 0);
