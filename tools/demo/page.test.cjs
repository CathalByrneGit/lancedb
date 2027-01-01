// Browser tests for the Playground page. Usage: node page.test.cjs SITE
// SITE is the built site with demo/disk, demo/unkernel and demo/recorded.json.
// Served from /lancedb/ with no special headers, as GitHub Pages does.
const { chromium } = require('playwright');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const http = require('node:http');
const path = require('node:path');

const site = path.resolve(process.argv[2] || 'site');
const recorded = JSON.parse(fs.readFileSync(path.join(site, 'demo/recorded.json')));
const types = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.mjs': 'text/javascript',
  '.css': 'text/css', '.json': 'application/json', '.wasm': 'application/wasm' };

let binsLeft = Infinity;      // disk pieces served before answering 503
let recordedBody = null;      // overrides demo/recorded.json
const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x').pathname;
  if (!url.startsWith('/lancedb/')) { res.writeHead(404); return res.end(); }
  const rel = decodeURIComponent(url.slice('/lancedb/'.length)) || 'index.html';
  if (rel.endsWith('.bin') && binsLeft-- <= 0) { res.writeHead(503); return res.end(); }
  if (rel === 'demo/recorded.json' && recordedBody) { res.writeHead(200, { 'content-type': types['.json'] }); return res.end(recordedBody); }
  fs.readFile(path.join(site, rel), (err, data) => {
    if (err) { res.writeHead(404); return res.end(); }
    res.writeHead(200, { 'content-type': types[path.extname(rel)] || 'application/octet-stream' });
    res.end(data);
  });
});

const SLOW = { timeout: 180000 };
let browser, origin;

async function open({ width = 1300, live = true, colorScheme = 'light' } = {}) {
  const context = await browser.newContext({ viewport: { width, height: 900 }, colorScheme });
  if (!live) await context.addInitScript(() => { delete WebAssembly.Suspending; });
  const page = await context.newPage();
  const errors = [], heavy = [];
  page.on('pageerror', (e) => errors.push(e.message));
  context.on('request', (r) => { if (/\.(bin|wasm)$/.test(r.url())) heavy.push(r.url()); });
  await page.goto(`${origin}/lancedb/demo.html`, { waitUntil: 'networkidle' });
  return { context, page, errors, heavy };
}

const outputs = (page) => page.$$eval('.demo-cell', (cells) => cells.map((c) => {
  const out = c.querySelector('.demo-out'), label = c.querySelector('.demo-label');
  return {
    text: out && !out.hidden ? out.textContent : null,
    label: label && !label.hidden ? label.textContent : null,
    source: c.dataset.source || null,
  };
}));

async function allLive(page) {
  await page.waitForFunction((n) => document.querySelectorAll('.demo-cell[data-source="live"]').length === n, recorded.length, SLOW);
}

async function checkPage({ page, errors }) {
  assert.deepEqual(errors, [], 'uncaught errors');
  const wide = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);
  assert.ok(wide <= 0, `page scrolls sideways by ${wide}px`);
}

const tests = {};
for (const width of [1300, 390]) {
  tests[`live at ${width}px`] = async () => {
    const t = await open({ width });
    assert.equal(t.heavy.length, 0, 'large files requested before a click');
    assert.match(await t.page.textContent('#demo-bar'), /Downloads about \d+ MB/);
    const before = await outputs(t.page);
    assert.deepEqual(before.map((o) => o.text), recorded.map((r) => r.output));
    assert.ok(before.every((o) => o.label === 'Recorded output'), 'recorded output is labelled');
    await t.page.click('#demo-bar button:has-text("Run all")');
    await allLive(t.page);
    const after = await outputs(t.page);
    assert.deepEqual(after.map((o) => o.text), recorded.map((r) => r.output));
    assert.ok(after.every((o) => o.label === null), 'live output is not labelled recorded');
    assert.ok(t.heavy.length > 0);
    await checkPage(t);
    await t.context.close();
  };
}

tests['no live support shows recorded output only'] = async () => {
  for (const width of [1300, 390]) {
    const t = await open({ live: false, width });
    const seen = await outputs(t.page);
    assert.deepEqual(seen.map((o) => o.text), recorded.map((r) => r.output));
    assert.ok(seen.every((o) => o.label === 'Recorded output'));
    assert.equal(await t.page.locator('button:has-text("Run"):visible, button:has-text("Start"):visible').count(), 0);
    const words = await t.page.evaluate(() => document.body.innerText);
    assert.doesNotMatch(words, /press Start|edit any|Run the blocks/i);
    assert.match(words, /iOS 27/);
    assert.match(words, /whichever browser/);
    assert.equal(t.heavy.length, 0);
    await checkPage(t);
    await t.context.close();
  }
};

tests['a changed block shows no recorded output'] = async () => {
  recordedBody = JSON.stringify(recorded.map((r, i) => (i === 1 ? { ...r, code: r.code + '\n# old' } : r)));
  try {
    const t = await open({ live: false });
    const seen = await outputs(t.page);
    assert.equal(seen[1].text, null);
    assert.equal(seen[0].text, recorded[0].output);
    assert.equal(seen[2].text, recorded[2].output);
    await checkPage(t);
    await t.context.close();
  } finally { recordedBody = null; }
};

for (const [name, served] of [['download fails', 0], ['connection drops part-way', 40]]) {
  tests[`${name}, then Try again works`] = async () => {
    binsLeft = served;
    try {
      const t = await open();
      await t.page.click('#demo-bar button:has-text("Run all")');
      await t.page.waitForFunction(() => /download failed/.test(document.querySelector('#demo-bar').textContent), null, SLOW);
      binsLeft = Infinity;
      await t.page.click('#demo-bar button:has-text("Try again")');
      await t.page.waitForFunction(() => /R is ready/.test(document.querySelector('#demo-bar').textContent), null, SLOW);
      await t.page.click('#demo-bar button:has-text("Run all")');
      await allLive(t.page);
      await checkPage(t);
      await t.context.close();
    } finally { binsLeft = Infinity; }
  };
}

tests['when R stops the page says so and restarts'] = async () => {
  const t = await open();
  const cell = t.page.locator('.demo-cell').first();
  await cell.locator('textarea').fill('quit()');
  await cell.locator('button:has-text("Run")').click();
  await t.page.waitForFunction(() => /R stopped/.test(document.querySelector('#demo-bar').textContent), null, SLOW);
  await t.page.click('#demo-bar button:has-text("Try again")');
  await t.page.waitForFunction(() => /R is ready/.test(document.querySelector('#demo-bar').textContent), null, SLOW);
  await cell.locator('textarea').fill('1 + 1');
  await cell.locator('button:has-text("Run")').click();
  await t.page.waitForFunction(() => document.querySelector('.demo-cell .demo-out').textContent === '[1] 2', null, SLOW);
  await checkPage(t);
  await t.context.close();
};

tests['an edited block shows no recorded output'] = async () => {
  const t = await open();
  const cell = t.page.locator('.demo-cell').first();
  const code = await cell.locator('textarea').inputValue();
  const shown = async () => (await outputs(t.page))[0].text;
  await cell.locator('textarea').fill('1 + 1');
  assert.equal(await shown(), null, 'recorded output stays under edited code');
  await cell.locator('textarea').fill(code);
  assert.equal(await shown(), recorded[0].output);
  // ...and it does not come back when R is restarted.
  await cell.locator('textarea').fill('1 + 1');
  await t.page.click('#demo-bar button:has-text("Start R")');
  await t.page.waitForFunction(() => /R is ready/.test(document.querySelector('#demo-bar').textContent), null, SLOW);
  await t.page.click('#demo-bar button:has-text("Restart")');
  assert.equal(await shown(), null);
  await checkPage(t);
  await t.context.close();
};

tests['errors are shown and the session carries on'] = async () => {
  const t = await open();
  const nth = (i) => t.page.locator('.demo-cell').nth(i);
  const run = async (i) => {
    await nth(i).locator('button:has-text("Run")').click();
    await t.page.waitForFunction((k) => document.querySelectorAll('.demo-cell')[k].dataset.source === 'live', i, SLOW);
    return nth(i).locator('.demo-out').textContent();
  };
  assert.match(await run(1), /Error/, 'a block run before the ones it needs');
  await nth(2).locator('textarea').fill('library(lancedb)\nlancedb_connect("s3://bucket/path")');
  assert.match(await run(2), /without cloud storage/);
  assert.equal(await run(0), recorded[0].output);
  await checkPage(t);
  await t.context.close();
};

tests['running out of memory is reported and the page recovers'] = async () => {
  const t = await open();
  const cell = t.page.locator('.demo-cell').first();
  await cell.locator('textarea').fill('x <- list(); repeat x[[length(x) + 1]] <- runif(1e7)');
  await cell.locator('button:has-text("Run")').click();
  await t.page.waitForFunction(() => /R stopped/.test(document.querySelector('#demo-bar').textContent)
    || /cannot allocate/i.test(document.querySelector('.demo-cell .demo-out').textContent), null, SLOW);
  console.log('     memory:', (await t.page.textContent('.demo-status')).slice(0, 200),
    '|', (await t.page.locator('.demo-cell .demo-out').first().textContent()).slice(0, 120));
  if (await t.page.locator('#demo-bar button:has-text("Try again")').count()) {
    await t.page.click('#demo-bar button:has-text("Try again")');
    await t.page.waitForFunction(() => /R is ready/.test(document.querySelector('#demo-bar').textContent), null, SLOW);
  } else {
    await cell.locator('textarea').fill('rm(x)');
    await cell.locator('button:has-text("Run")').click();
    await t.page.waitForFunction(() => !!document.querySelector('.demo-cell[data-source="live"]'), null, SLOW);
  }
  await checkPage(t);
  await t.context.close();
};

(async () => {
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  origin = `http://127.0.0.1:${server.address().port}`;
  browser = await chromium.launch();
  let failed = 0;
  for (const [name, run] of Object.entries(tests)) {
    if (process.env.ONLY && !name.includes(process.env.ONLY)) continue;
    const t0 = Date.now();
    try { await run(); console.log(`ok   ${name} (${((Date.now() - t0) / 1000).toFixed(0)} s)`); }
    catch (e) { failed++; console.log(`FAIL ${name}: ${e.message.split('\n').slice(0, 4).join(' | ')}`); }
  }
  await browser.close();
  server.close();
  process.exit(failed ? 1 : 0);
})();
