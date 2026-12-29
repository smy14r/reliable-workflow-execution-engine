import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { parseArgs, workload, distribution, summarize, recoverySummary, evaluateTargets, metric, loopback, command, request, waitFor, runBenchmark, ready } from './benchmark.mjs';

const instant = (ms) => new Date(ms).toISOString();
const sample = {
  workflow: { state: 'succeeded', createdAt: instant(1000), tasks: [{ id: 'a', state: 'succeeded' }] },
  attempts: [{ taskId: 'a', number: 1, startedAt: instant(1100), finishedAt: instant(1300), state: 'succeeded' }],
};

test('arguments choose bounded pilot/full workloads and reject unsupported input', () => {
  assert.equal(parseArgs(['--pilot', '--output', 'benchmarks/pilot.json']).count, 6);
  assert.equal(parseArgs([]).count, 30);
  assert.equal(parseArgs([]).effectMetric, 'workflow_effects');
  assert.equal(parseArgs(['--reuse-images']).reuseImages, true);
  assert.throws(() => parseArgs(['--count', '999']), /Unknown/);
  assert.throws(() => parseArgs(['--output']), /value/);
  assert.throws(() => parseArgs(['--effect-metric', 'bad name']), /metric/);
});
test('fixed DAG has four branches, explicit delays and a deterministic join', () => {
  const { tasks } = workload();
  assert.equal(tasks.length, 7);
  assert.equal(tasks.filter((t) => t.type === 'delay' && t.parameters.millis === 50).length, 6);
  assert.deepEqual(tasks.find((t) => t.id === 'join').dependencies, ['branch0', 'branch1', 'branch2', 'branch3']);
  assert.deepEqual(tasks.at(-1).dependencies, ['join']);
});
test('median and nearest-rank p95 are measured, not invented', () => {
  assert.deepEqual(distribution([4, 1, 3, 2]), { count: 4, medianMillis: 2.5, p95Millis: 4 });
  assert.throws(() => distribution([]), /empty/);
  assert.throws(() => distribution([NaN]), /finite/);
});
test('summary distinguishes workflow completion, queue wait and execution', () => {
  const result = summarize([sample], 2000);
  assert.equal(result.throughputWorkflowsPerSecond, 0.5);
  assert.deepEqual(result.completion, { count: 1, medianMillis: 300, p95Millis: 300 });
  assert.equal(result.queueWait.medianMillis, 100);
  assert.equal(result.execution.medianMillis, 200);
  assert.equal(result.duplicateAttempts, 0);
  assert.throws(() => summarize([{ ...sample, attempts: [] }], 100), /attempt/);
  assert.throws(() => summarize([{ ...sample, workflow: { ...sample.workflow, state: 'failed' } }], 100), /succeeded/);
  assert.throws(() => summarize([sample], 0), /elapsed/);
});
test('recovery separates duplicate attempts from duplicate durable effects', () => {
  const attempts = [...sample.attempts, { ...sample.attempts[0], number: 2 }];
  assert.deepEqual(recoverySummary(attempts, 1, 900), {
    recoveryMillis: 900, attempts: 2, duplicateAttempts: 1, effects: 1, duplicateEffects: 0,
  });
  assert.throws(() => recoverySummary(attempts, 2, 900), /effect/);
  assert.throws(() => recoverySummary(sample.attempts, 1, 900), /retry/);
});
test('targets use declared measured paths and thresholds, rejecting unknown paths', () => {
  const data = { runs: [{ throughputWorkflowsPerSecond: 2, completion: { p95Millis: 40 } }] };
  const thresholds = { 'runs.0.throughputWorkflowsPerSecond': { min: 1 }, 'runs.0.completion.p95Millis': { max: 30 } };
  const result = evaluateTargets(data, thresholds);
  assert.equal(result.passed, false);
  assert.deepEqual(result.checks.map((c) => c.passed), [true, false]);
  assert.equal(evaluateTargets(data, { 'runs.0.completion.p95Millis': { max: 40 } }).passed, true);
  assert.throws(() => evaluateTargets(data, { missing: { max: 1 } }), /measured/);
  assert.throws(() => evaluateTargets(data, { 'runs.0.completion.p95Millis': {} }), /threshold/);
  assert.throws(() => evaluateTargets(data, {}), /empty/);
});
test('metrics aggregate labeled durable gauges; ports must be automatic loopback publications', () => {
  assert.equal(metric('# HELP x\nworkflow_effects_total{kind="a"} 1\nworkflow_effects_total{kind="b"} 2', 'workflow_effects_total'), 3);
  assert.throws(() => metric('other 1', 'workflow_effects_total'), /not exposed/);
  assert.throws(() => metric('workflow_effects_total NaN', 'workflow_effects_total'), /finite/);
  assert.equal(loopback('127.0.0.1:49152\n'), 'http://127.0.0.1:49152');
  assert.throws(() => loopback('0.0.0.0:49152'), /loopback/);
});
test('child failures and deadlines are explicit and commands never use a shell', async () => {
  assert.equal((await command(process.execPath, ['-e', 'process.stdout.write("ok")'])).trim(), 'ok');
  assert.equal(await command(process.execPath, ['-e', 'process.stdin.pipe(process.stdout)'], { input: 'overlay' }), 'overlay');
  await assert.rejects(command(process.execPath, ['-e', 'process.stderr.write("broken");process.exit(7)']), /broken/);
  await assert.rejects(command(process.execPath, ['-e', 'console.log("build", "diagnostic");process.exit(7)']), /build diagnostic/);
  await assert.rejects(command(process.execPath, ['-e', 'setTimeout(()=>{},1000)'], { timeout: 20 }), /Command failed/);
});
test('HTTP status, malformed JSON, network errors and polling timeout are explicit', async (t) => {
  const server = createServer((req, res) => { res.statusCode = req.url === '/bad' ? 503 : 200; res.end(req.url === '/json' ? '{"ok":true}' : 'invalid'); });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const base = `http://127.0.0.1:${server.address().port}`;
  assert.deepEqual(await request(`${base}/json`), { ok: true });
  await assert.rejects(request(`${base}/bad`), /HTTP 503/);
  await assert.rejects(request(`${base}/invalid`), /Invalid JSON/);
  await assert.rejects(request('http://127.0.0.1:0'), /HTTP request failed/);
  await assert.rejects(waitFor('never', async () => false, 20, 2), /Timed out.*never/);
  let probes = 0;
  assert.equal(await waitFor('eventual', async () => ++probes === 2 && 'ready', 100, 2), 'ready');
});

test('simulated external boundaries validate full result shape, isolated cleanup and exact recovery kill', async () => {
  let workers = 1, project, effects = 0, restarted = false, saved;
  const calls = [], workflows = new Map(), victim = 'a'.repeat(64);
  const execute = async (_file, args, options) => {
    calls.push(args);
    assert.equal(options.env.WORKFLOW_WORKER_PORT, '0');
    if (args[0] === 'context') return '"unix:///var/run/docker.sock"';
    if (args[0] === 'image') return '"sha256:test"';
    if (args[0] === 'inspect') return JSON.stringify({ 'com.docker.compose.project': project, 'com.docker.compose.service': 'worker' });
    if (args[0] === 'restart') restarted = true;
    if (args[0] !== 'compose') return '{}';
    project = args[args.indexOf('-p') + 1];
    if (args.includes('--scale')) workers = Number(args[args.indexOf('--scale') + 1].split('=')[1]);
    if (args.includes('version')) return '2.39';
    if (args.includes('ps')) return Array.from({ length: workers }, (_, i) => i ? String(i).repeat(64) : victim).join('\n');
    if (args.includes('port')) return '127.0.0.1:49152';
    return '';
  };
  const http = async (url, options = {}) => {
    if (options.body) {
      const id = `${'0'.repeat(35)}${workflows.size.toString(16)}`.slice(-36);
      const recovery = options.body.tasks[0].type === 'db_write';
      workflows.set(id, { id, recovery, state: 'succeeded', createdAt: instant(1000),
        tasks: options.body.tasks.map((t) => ({ ...t, state: 'succeeded', result: { sum: 6 } })) });
      if (recovery) effects++;
      return { id };
    }
    if (!url.includes('/workflows/')) return `workflow_effects ${effects}`;
    const view = workflows.get(url.split('/workflows/')[1].split('/')[0]);
    if (url.endsWith('/attempts')) return view.tasks.flatMap((t) => [1, ...(view.recovery ? [2] : [])].map((number) =>
      ({ ...sample.attempts[0], taskId: t.id, number, state: view.recovery && number === 1 ? 'failed' : 'succeeded' })));
    return view.recovery && !restarted ? { ...view, state: 'running', tasks: [{ ...view.tasks[0], state: 'running' }] } : view;
  };
  const result = await runBenchmark(parseArgs(['--pilot', '--reuse-images']), { execute, http, save: async (_path, data) => { saved = structuredClone(data); } });
  assert.equal(saved.schemaVersion, 1);
  assert.equal(Object.hasOwn(saved.environment.host, 'hostname'), false);
  assert.equal(result.status, 'measured');
  assert.deepEqual(result.runs.map((r) => [r.workers, r.workflows, r.snapshots.length]), [[1, 6, 3], [2, 6, 3], [4, 6, 3]]);
  assert.equal(result.recovery.duplicateAttempts, 1);
  assert.equal(result.recovery.duplicateEffects, 0);
  assert.equal(result.recovery.effectsBefore, 0);
  assert.equal(result.recovery.effectsAtKill, 1);
  assert.equal(result.recovery.effectsAfter, 1);
  assert.equal(typeof result.runs[0].snapshots[1].activeWorkflowsAtStart, 'number');
  assert.deepEqual(calls.find((a) => a[0] === 'kill'), ['kill', victim]);
  assert.equal(calls.at(-1)[calls.at(-1).indexOf('-p') + 1], result.project);
  assert.equal(calls.at(-1).includes('--volumes'), true);
  assert.equal(calls.some((a) => a.includes('prune')), false);
});
test('simulated child failure still cleans only the owned project and saves explicit failure', async () => {
  let cleaned, saved;
  const execute = async (_file, args) => {
    if (args[0] === 'context') return '"unix:///var/run/docker.sock"';
    if (args.includes('down')) { cleaned = args; return ''; }
    throw new Error('explicit child failure');
  };
  await assert.rejects(runBenchmark(parseArgs([]), { execute, save: async (_path, data) => { saved = data; } }), /explicit child failure/);
  assert.equal(cleaned[cleaned.indexOf('-p') + 1], saved.project);
  assert.equal(saved.status, 'failed'); assert.equal(saved.cleanup, 'succeeded');
});
test('readiness retries a startup socket disconnect but preserves unexpected HTTP failures', async (t) => {
  let calls = 0;
  const server = createServer((req, res) => { if (++calls === 1) req.socket.destroy(); else res.end('UP'); });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  assert.equal(await ready(`http://127.0.0.1:${server.address().port}`), 'UP');
  assert.equal(calls, 2);
  await assert.rejects(ready('unused', async () => { throw new Error('HTTP 401: unauthorized'); }), /HTTP 401/);
});
