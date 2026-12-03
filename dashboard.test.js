// Tests for the dashboard logic in dashboard.js, run by node:
//
//     node dashboard.test.js
//
// No test framework and no DOM: dashboard.js is loaded as a plain script and
// its functions are exercised directly, the same code the browser runs. DOM
// wiring (render, renderBody, tick) lives in dashboard.html's boot block and
// is verified against the served page by the Go handler tests.
'use strict';
const fs = require('fs');
const path = require('path');
const vm = require('vm');

const src = fs.readFileSync(path.join(__dirname, 'dashboard.js'), 'utf8');
// A minimal global surface: the logic must not touch the document, so anything
// missing here is a bug in the split, not a missing stub.
const sandbox = {
  console,
  Date,
  Math,
  JSON,
  Set,
  Map,
  isNaN,
  Number,
  String,
  Object,
  Array,
  RegExp,
};
sandbox.globalThis = sandbox;
vm.createContext(sandbox);
vm.runInContext(src, sandbox, { filename: 'dashboard.js' });

let pass = 0;
const failures = [];
function eq(name, got, want) {
  const g = JSON.stringify(got), w = JSON.stringify(want);
  if (g === w) { pass++; return; }
  failures.push(`${name}: got ${g}, want ${w}`);
}
function ok(name, cond, why) {
  if (cond) { pass++; return; }
  failures.push(`${name}: ${why || 'false'}`);
}
function near(name, got, want, tol) {
  if (typeof got === 'number' && Math.abs(got - want) <= tol) { pass++; return; }
  failures.push(`${name}: got ${got}, want ~${want}`);
}
const F = (expr, ...args) => sandbox[expr](...args);

/* ---------- formatting: what a human reads ---------- */
eq('fmtNum integer', F('fmtNum', 42), '42');
eq('fmtNum thousands', F('fmtNum', 2530), '2.5k');
eq('fmtNum millions', F('fmtNum', 4.2e6), '4.20M');
eq('fmtNum tiny', F('fmtNum', 0.0042), '0.0042');
eq('fmtNum null', F('fmtNum', null), '–');
eq('fmtBytes', F('fmtBytes', 2 * 1024 ** 3), '2.0 GiB');
eq('fmtBytes small', F('fmtBytes', 512), '512 B');
eq('fmtMs sub-second', F('fmtMs', 340), '340 ms');
eq('fmtMs seconds', F('fmtMs', 6100), '6.10 s');
eq('fmtMs minutes', F('fmtMs', 90000), '1.5 min');
// rates are per second whatever the window: switching 1h -> 7d must not
// change the unit of the number you were reading
eq('rate per second', F('fmtRate', 4.5, 'x_total'), '4.50/s');
eq('rate integer', F('fmtRate', 42, 'x_total'), '42/s');
eq('rate small keeps digits', F('fmtRate', 0.0042, 'x_total'), '0.00420/s');

/* ---------- unit inference: a counter is a rate, never a total ---------- */
function fmtFor(name, kind) {
  return (v) => F('makeFormatter', name, kind)(v);
}
eq('counter renders as rate', fmtFor('tensorfold_generation_tokens_total')(2.5), '2.50/s');
eq('duration renders seconds', fmtFor('tensorfold_ttft_seconds_sum', 'duration')(2.0), '2.00 s');
eq('count with no requests', fmtFor('x_requests_count')(0), 'no reqs');
eq('ratio as percent', fmtFor('tensorfold_kv_cache_usage_ratio')(0.034), '3.4 %');
eq('perc fraction value', fmtFor('tensorfold_kv_cache_usage_perc')(0.34), '34.0 %');
eq('perc absolute value', fmtFor('ollama_context_perc')(34), '34.0 %');
eq('_rate metric', fmtFor('x_error_rate')(0.025), '2.5 %');
eq('bytes', fmtFor('ollama_model_vram_bytes')(3.5 * 1024 ** 3), '3.5 GiB');
eq('usd', fmtFor('ob_cost_usd_total')(5.166), '$5.17');
eq('magnitude stays raw', fmtFor('disk_free_bytes', 'magnitude')(123456789012), '123.46G');
eq('p95 ms', fmtFor('ob_latency_p95_ms')(48200), '48.20 s');

/* ---------- grouping and labels: no duplicate lines ---------- */
eq('base name strips quantile', F('baseName', 'x_latency_ms{quantile=0.95}'), 'x_latency_ms');
eq('label drops duplicated provider',
  F('seriesLabel', { name: 'ob_model_requests_total', labels: { model: 'qwen3.8-flash-next', provider: 'qwen3.8-flash-next' } }),
  'model=qwen3.8-flash-next');
eq('label keeps a distinct provider',
  F('seriesLabel', { name: 'x_total', labels: { model: 'd1:3b', provider: 'ollama-local' } }),
  'model=d1:3b provider=ollama-local');
eq('label without tags', F('seriesLabel', { name: 'ob_up', labels: null }), 'value');
eq('quantile label', F('seriesLabel', { name: 'x{quantile=0.5}', labels: {} }), 'p50');
eq('long label truncated', F('shortVal', 'a b c d e'), 'a b c +2');

/* ---------- zero lines are hidden, one nonzero point saves the line ---------- */
ok('allZero true', F('allZero', { values: [0, 0, 0] }), 'flat zero should hide');
ok('allZero false on traffic', !F('allZero', { values: [0, 2, 0] }), 'one point should show');
ok('allZero false on NaN-free data', !F('allZero', { values: [] }), 'empty never hides (no claim)');

/* ---------- escaping: labels are attacker-controlled text ---------- */
eq('esc html', F('esc', '<img src=x onerror=alert(1)>'), '&lt;img src=x onerror=alert(1)&gt;');
eq('esc quotes', F('esc', 'a"b'), 'a&quot;b');

/* ---------- axis stability: the window start must not slide ---------- */
{
  // windowStart() is a pure function of Date.now(); pin the clock and check
  // two instants inside one tick give the SAME start (the anti-creep rule).
  const real = sandbox.Date;
  const fixed = (ms) => {
    sandbox.Date = class extends real { constructor(...a) { return a.length ? new real(...a) : new real(ms); } static now() { return ms; } };
  };
  sandbox.rangeMs = 24 * 3600e3;
  fixed(1_800_000_000_000);
  const a = F('windowStart');
  fixed(1_800_000_000_000 + 5_000);   // one refresh later
  const b = F('windowStart');
  sandbox.Date = real;
  eq('window start stable across refresh', a, b);
  ok('window start is a tick boundary', a % F('tickMs') === 0, 'start not on a tick');
}

/* ---------- chart: one point per pixel column, keeping the peak ---------- */
{
  // ten points on two pixel columns: the max (smallest y) survives per column
  const pts = [
    { x: 10, y: 50, v: 1 }, { x: 10.2, y: 20, v: 9 }, { x: 10.4, y: 70, v: 0 },
    { x: 30, y: 40, v: 4 }, { x: 30.3, y: 60, v: 2 },
  ];
  const bucketed = F('bucketPts', pts, 100);
  eq('bucket count', bucketed.length, 2);
  eq('bucket keeps peak', bucketed[0].v, 9);
  eq('second bucket peak', bucketed[1].v, 4);
}

/* ---------- the logic file must stay DOM-free ---------- */
ok('logic does not touch document', !/\bdocument\b/.test(src.replace(/\/\/.*$/gm, '')),
   'dashboard.js must not read the DOM; that belongs in the page boot block');
ok('logic does not touch window', !/\bwindow\./.test(src), 'window wiring belongs in the page');
ok('refresh interval exposed', vm.runInContext('REFRESH_MS', sandbox) > 0, 'REFRESH_MS should be set');

/* ---------- report ---------- */
if (failures.length) {
  console.error(`FAIL ${failures.length}/${pass + failures.length}`);
  for (const f of failures) console.error('  ' + f);
  process.exit(1);
}
console.log(`ok ${pass} dashboard tests`);
