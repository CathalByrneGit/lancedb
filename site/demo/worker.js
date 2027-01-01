// Runs the guest off the page's thread, so the page stays responsive.
import { pieceDisk, startSession } from "./session.js";

const post = (type, data) => self.postMessage({ type, ...data });
let session;

// A failed piece is reported at once: the guest would only see a disk error,
// and could wait on it for ever.
async function download(name, read) {
  try {
    const res = await fetch(new URL(name, import.meta.url));
    if (!res.ok) throw new Error(res.status);
    return await read(res);
  } catch (e) {
    const err = new Error(`download failed (${e.message})`);
    post("fatal", { message: err.message });
    throw err;
  }
}

const fetchPiece = (name) => download(`disk/${name}.bin`, async (res) => {
  const plain = res.body.pipeThrough(new DecompressionStream("gzip"));
  return new Uint8Array(await new Response(plain).arrayBuffer());
});

async function start() {
  const { createKernel } = await import("./unkernel/web.mjs");
  const manifest = await download("disk/manifest.json", (res) => res.json());
  const disk = pieceDisk(manifest, fetchPiece);

  // Fetch what starting R is known to read, a few at a time, while it boots.
  const todo = [...(manifest.preload ?? [])], total = todo.length;
  let got = 0;
  const lane = async () => {
    for (let i; (i = todo.shift()) !== undefined;) {
      await disk.piece(i);
      post("progress", { got: ++got, total });
    }
  };
  const preload = Promise.all(Array.from({ length: 6 }, lane));
  preload.catch(() => {});

  session = await startSession({ createKernel, disk, onOutput: (text) => post("output", { text }) });
  post("ready");
}

self.onmessage = async ({ data }) => {
  try {
    if (data.type === "start") await start();
    if (data.type === "run") post("done", { status: await session.run(data.code) });
  } catch (e) {
    post("fatal", { message: e?.message ?? String(e) });
  }
};
