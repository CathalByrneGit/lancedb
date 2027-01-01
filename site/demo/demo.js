// Shows what each R block of the page prints (recorded when the site was built)
// and, where the browser can run it, turns the blocks into editable cells that
// share one live R session.
// litedown copies this file into the page as a classic script, so it finds the
// other files from the page's address and keeps its names to itself.
(() => {
const LIVE = true; // false: publish recorded output only
const base = new URL("demo/", document.baseURI);
const bar = document.getElementById("demo-bar");
const supported = LIVE && typeof WebAssembly?.Suspending === "function" && typeof DecompressionStream === "function";
const el = (tag, props = {}, ...kids) => {
  const n = Object.assign(document.createElement(tag), props);
  n.append(...kids);
  return n;
};

let worker, state = "off", current = null, queue = [];
const status = el("span", { className: "demo-status", role: "status" });
const startBtn = el("button", { type: "button", className: "demo-primary", textContent: "Start R" });
const allBtn = el("button", { type: "button", textContent: "Run all" });
const meter = el("progress", { max: 1, value: 0, hidden: true, ariaLabel: "Download" });

const cells = [...document.querySelectorAll("pre > code.language-r")].map((code, i) => {
  const text = code.textContent.replace(/\n$/, "");
  const label = el("p", { className: "demo-label", textContent: "Recorded output", hidden: true });
  const out = el("pre", { className: "demo-out", hidden: true, tabIndex: 0, ariaLabel: `Output, block ${i + 1}` });
  const cell = { label, out, code: text, recorded: null, box: el("div", { className: "demo-cell" }) };
  const pre = code.parentElement;
  if (!supported) {
    pre.replaceWith(cell.box);
    cell.box.append(pre, label, out);
  } else {
    const edit = el("textarea", { value: text, spellcheck: false, autocapitalize: "off", autocomplete: "off", ariaLabel: `R code, block ${i + 1}` });
    const fit = () => { edit.rows = edit.value.split("\n").length; };
    const run = el("button", { type: "button", textContent: "Run" });
    Object.assign(cell, { edit, run });
    edit.setAttribute("autocorrect", "off");
    fit();
    edit.addEventListener("input", () => {
      fit();
      // Recorded output belongs to the code as published, not to an edit of it.
      if (cell !== current && cell.box.dataset.source !== "live") showRecorded(cell);
    });
    edit.addEventListener("keydown", (e) => {
      if (e.key === "Enter" && (e.ctrlKey || e.metaKey)) { e.preventDefault(); enqueue([cell]); }
    });
    run.addEventListener("click", () => enqueue([cell]));
    pre.replaceWith(cell.box);
    cell.box.append(edit, el("div", { className: "demo-row" }, run), label, out);
  }
  return { text, cell };
});

// Shows the recorded output of a block, or nothing if there is none for it.
function showRecorded(cell) {
  const output = !cell.edit || cell.edit.value === cell.code ? cell.recorded : null;
  delete cell.box.dataset.source;
  cell.out.classList.remove("demo-error");
  cell.out.textContent = output ?? "";
  cell.out.hidden = cell.label.hidden = !output;
  if (output) cell.box.dataset.source = "recorded";
}

fetch(new URL("recorded.json", base)).then((r) => r.json()).then((recorded) => {
  cells.forEach(({ text, cell }, i) => {
    if (recorded[i]?.code !== text) return;
    cell.recorded = recorded[i].output;
    // Not over a live run that has already started.
    if (cell !== current && cell.box.dataset.source !== "live") showRecorded(cell);
  });
}).catch(() => {});

function paint() {
  const busy = state === "starting" || state === "busy";
  startBtn.textContent = { off: "Start R", failed: "Try again" }[state] ?? "Restart";
  startBtn.className = state === "off" || state === "failed" ? "demo-primary" : "";
  allBtn.disabled = busy;
  for (const { cell } of cells) {
    cell.run.disabled = cell === current || queue.includes(cell);
    cell.run.textContent = cell === current ? "Running…" : queue.includes(cell) ? "Waiting…" : "Run";
  }
}

function enqueue(list) {
  for (const c of list) if (c !== current && !queue.includes(c)) queue.push(c);
  if (state === "off" || state === "failed") start(); else next();
  paint();
}

function next() {
  if (state !== "ready" || !queue.length) return;
  current = queue.shift();
  state = "busy";
  current.out.textContent = "";
  current.out.hidden = false;
  current.label.hidden = true;
  delete current.box.dataset.source;
  current.out.classList.remove("demo-error");
  worker.postMessage({ type: "run", code: current.edit.value });
  paint();
}

function stop() {
  worker?.terminate();
  worker = null;
  current = null;
}

function fail(message) {
  const what = state === "starting" ? "Could not start R" : "R stopped";
  if (current && !current.out.textContent.trim()) showRecorded(current);
  stop();
  queue = [];
  state = "failed";
  meter.hidden = true;
  status.textContent = `${what}: ${message}`;
  paint();
}

function start() {
  stop();
  state = "starting";
  meter.hidden = false;
  meter.value = 0;
  status.textContent = "Downloading R…";
  worker = new Worker(new URL("worker.js", base), { type: "module" });
  worker.onerror = (e) => fail(e.message || "the demo's files could not be loaded");
  worker.onmessage = ({ data }) => {
    if (data.type === "progress") {
      meter.max = data.total;
      meter.value = data.got;
      if (state === "starting" && data.got === data.total) status.textContent = "Starting R…";
    } else if (data.type === "output" && current) {
      current.out.textContent = (current.out.textContent + data.text).slice(-100000);
    } else if (data.type === "ready") {
      state = "ready";
      meter.hidden = true;
      status.textContent = "R is ready.";
      next();
    } else if (data.type === "done") {
      const c = current;
      c.out.textContent = c.out.textContent.trimEnd() || "Done. No output.";
      if (data.status === "error") { c.out.classList.add("demo-error"); queue = []; }
      c.box.dataset.source = "live";
      current = null;
      state = "ready";
      next();
    } else if (data.type === "fatal") {
      fail(data.message);
      return;
    }
    paint();
  };
  worker.postMessage({ type: "start" });
  paint();
}

if (!supported) {
  bar.append(el("p", { className: "demo-note", textContent:
    "You are seeing recorded output: this browser can't run R on the page. Live mode needs Chrome or Edge 137, Firefox 153, Safari 27 or iOS 27, or newer. On an iPhone or iPad the iOS version decides, whichever browser you use." }));
} else {
  document.body.classList.add("live");
  startBtn.addEventListener("click", () => {
    queue = [];
    for (const { cell } of cells) showRecorded(cell);
    start();
  });
  allBtn.addEventListener("click", () => enqueue(cells.map((c) => c.cell)));
  bar.append(startBtn, allBtn, meter, status);
  fetch(new URL("disk/manifest.json", base)).then((r) => r.json()).then((m) => {
    if (state === "off" && m.downloadMB) status.textContent = `Downloads about ${m.downloadMB} MB, only when you press Start or Run.`;
  }).catch(() => {});
  paint();
}
})();
