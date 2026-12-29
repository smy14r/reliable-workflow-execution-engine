import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdir, writeFile } from 'node:fs/promises';
import os from 'node:os';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { setTimeout as sleep } from 'node:timers/promises';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const policy = { maxAttempts: 3, timeoutMillis: 30000, retryDelayMillis: 100 };
const terminal = new Set(['succeeded', 'failed', 'cancelled']);
function requireValue(condition, message) { if (!condition) throw new Error(message); }

export function parseArgs(args) {
  const options = { pilot: false, reuseImages: false, effectMetric: 'workflow_effects' };
  for (let i = 0; i < args.length; i++) {
    const flag = args[i];
    if (flag === '--pilot') options.pilot = true;
    else if (flag === '--reuse-images') options.reuseImages = true;
    else {
      requireValue(['--output', '--targets', '--effect-metric'].includes(flag), `Unknown argument: ${flag}`);
      requireValue(args[i + 1] && !args[i + 1].startsWith('--'), `${flag} requires a value`);
      const value = args[++i];
      if (flag === '--targets') options.targets = JSON.parse(value);
      else options[flag === '--output' ? 'output' : 'effectMetric'] = value;
    }
  }
  requireValue(/^[a-zA-Z_:][a-zA-Z0-9_:]*$/.test(options.effectMetric), 'Invalid effect metric name');
  options.count = options.pilot ? 6 : 30;
  options.output ??= `benchmarks/${options.pilot ? 'pilot' : 'benchmark'}.json`;
  requireValue(options.output.endsWith('.json'), 'Output must be a .json path');
  return options;
}

export function workload() {
  const task = (id, type, parameters, dependencies = []) => ({ id, type, parameters, dependencies });
  const branches = Array.from({ length: 4 }, (_, i) => `branch${i}`);
  return { tasks: [
    task('root', 'delay', { millis: 50 }),
    ...branches.map((id) => task(id, 'delay', { millis: 50 }, ['root'])),
    task('join', 'sum', { numbers: [1, 2, 3] }, branches),
    task('tail', 'delay', { millis: 50 }, ['join']),
  ] };
}

export function distribution(values) {
  requireValue(values.length > 0, 'Cannot summarize an empty sample');
  requireValue(values.every((n) => Number.isFinite(n) && n >= 0), 'Samples must be finite nonnegative milliseconds');
  const sorted = [...values].sort((a, b) => a - b), middle = Math.floor(sorted.length / 2);
  return { count: sorted.length, medianMillis: sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2,
    p95Millis: sorted[Math.ceil(sorted.length * 0.95) - 1] };
}

function duplicateAttempts(attempts) {
  return attempts.length - new Set(attempts.map((a) => a.taskId)).size;
}

export function summarize(samples, elapsedMillis) {
  requireValue(Number.isFinite(elapsedMillis) && elapsedMillis > 0, 'Invalid elapsed time');
  const completion = [], queue = [], execution = [];
  let duplicates = 0;
  for (const { workflow, attempts } of samples) {
    requireValue(workflow.state === 'succeeded' && workflow.tasks.length > 0
      && workflow.tasks.every((t) => t.state === 'succeeded'), 'Every workflow/task must have succeeded');
    requireValue(attempts.length > 0 && attempts.length < 500
      && workflow.tasks.every((t) => attempts.some((a) => a.taskId === t.id && a.state === 'succeeded')), 'Missing/truncated successful attempt history');
    const created = Date.parse(workflow.createdAt), finished = [];
    for (const a of attempts) {
      const start = Date.parse(a.startedAt), end = Date.parse(a.finishedAt);
      requireValue(end >= start, 'Invalid attempt timestamps');
      queue.push(start - created); execution.push(end - start); finished.push(end);
    }
    completion.push(Math.max(...finished) - created);
    duplicates += duplicateAttempts(attempts);
  }
  return { workflows: samples.length, elapsedMillis, throughputWorkflowsPerSecond: samples.length * 1000 / elapsedMillis,
    completion: distribution(completion), queueWait: distribution(queue), execution: distribution(execution), duplicateAttempts: duplicates };
}

export function recoverySummary(attempts, effects, recoveryMillis) {
  requireValue(attempts.length >= 2 && attempts.some((a) => a.number >= 2 && a.state === 'succeeded'), 'Recovery must retry and succeed');
  requireValue(effects === 1, `Expected exactly one durable effect, observed ${effects}`);
  requireValue(Number.isFinite(recoveryMillis) && recoveryMillis >= 0, 'Invalid recovery duration');
  return { recoveryMillis, attempts: attempts.length, duplicateAttempts: duplicateAttempts(attempts), effects, duplicateEffects: Math.max(0, effects - 1) };
}

export function evaluateTargets(data, targets) {
  requireValue(targets && typeof targets === 'object' && !Array.isArray(targets) && Object.keys(targets).length, 'Targets must be a nonempty object');
  const checks = Object.entries(targets).map(([path, bounds]) => {
    requireValue(bounds && Object.keys(bounds).length > 0 && Object.entries(bounds).every(([k, v]) =>
      ['min', 'max'].includes(k) && Number.isFinite(v)) && !(bounds.min > bounds.max), `Invalid threshold: ${path}`);
    const measured = path.split('.').reduce((value, key) => value && Object.hasOwn(value, key) ? value[key] : undefined, data);
    requireValue(Number.isFinite(measured), `No numeric measured field: ${path}`);
    return { path, measured, ...bounds, passed: (bounds.min === undefined || measured >= bounds.min) && (bounds.max === undefined || measured <= bounds.max) };
  });
  return { passed: checks.every((c) => c.passed), checks };
}

export function metric(text, name) {
  const values = text.split('\n').filter((line) => line.split(/[{\s]/)[0] === name).map((line) => Number(line.match(/^(?:[^{\s]+)(?:\{.*\})?\s+([^\s]+)/)?.[1]));
  requireValue(values.length, `Required durable metric ${name} not exposed`);
  requireValue(values.every(Number.isFinite), `Metric ${name} must be finite`);
  return values.reduce((sum, n) => sum + n, 0);
}

export function loopback(publication) {
  const match = /^127\.0\.0\.1:(\d+)$/.exec(publication.trim());
  requireValue(match && Number(match[1]) > 0 && Number(match[1]) <= 65535, `Expected one loopback port, got ${publication}`);
  return `http://${publication.trim()}`;
}

export function command(file, args, { timeout = 60000, env = process.env, input } = {}) {
  return new Promise((accept, reject) => {
    const child = execFile(file, args, { cwd: root, env, timeout, killSignal: 'SIGKILL', maxBuffer: 4 * 1024 * 1024 }, (error, stdout, stderr) => {
      if (error) reject(new Error(`Command failed: ${file} ${args.join(' ')}: ${error.message}\nstdout:\n${stdout.slice(-12000)}\nstderr:\n${stderr.slice(-4000)}`));
      else accept(stdout);
    });
    child.stdin.on('error', (error) => reject(new Error(`Command stdin failed: ${error.message}`)));
    child.stdin.end(input);
  });
}

export async function request(url, { method = 'GET', body, text = false } = {}) {
  let response, payload;
  try {
    response = await fetch(url, { method, signal: AbortSignal.timeout(5000),
      headers: body ? { 'Content-Type': 'application/json', 'Idempotency-Key': `bench-${randomUUID()}` } : {},
      body: body ? JSON.stringify(body) : undefined });
    payload = await response.text();
  } catch (error) { throw new Error(`HTTP request failed: ${url}: ${error.message}; ${error.cause?.code ?? error.code ?? error.name}: ${error.cause?.message ?? ''}`, { cause: error }); }
  requireValue(response.ok, `HTTP ${response.status}: ${url}: ${payload.slice(0, 500)}`);
  requireValue(payload.length <= 1024 * 1024, `HTTP response too large: ${url}`);
  if (text) return payload;
  try { return JSON.parse(payload); }
  catch (error) { throw new Error(`Invalid JSON: ${url}: ${error.message}`); }
}

export async function waitFor(label, probe, timeout = 120000, interval = 200) {
  const end = performance.now() + timeout;
  while (performance.now() < end) {
    const value = await probe();
    if (value) return value;
    await sleep(Math.min(interval, Math.max(0, end - performance.now())));
  }
  throw new Error(`Timed out waiting for ${label} after ${timeout}ms`);
}

export async function ready(url, http = request) {
  return waitFor(`readiness ${url}`, async () => {
    try { return await http(url, { text: true }); }
    catch (error) {
      const code = error.cause?.cause?.code;
      if (['ECONNREFUSED', 'ECONNRESET', 'UND_ERR_SOCKET'].includes(code) || error.message.startsWith('HTTP 503:')) {
        console.error(`Readiness retry: ${error.message}`); return false;
      }
      throw error;
    }
  }, 90000, 1000);
}

async function persist(output, data) {
  await mkdir(dirname(output), { recursive: true });
  await writeFile(output, `${JSON.stringify(data, null, 2)}\n`);
}
export async function runBenchmark(options, { execute = command, http = request, save = persist } = {}) {
  requireValue(Number(process.versions.node.split('.')[0]) >= 22, 'Node 22+ required');
  const project = `wf-bench-${randomUUID()}`, started = performance.now(), deadline = started + 30 * 60 * 1000;
  const request = (url, options) => { requireValue(performance.now() < deadline, 'Benchmark exceeded its 30 minute deadline'); return http(url, options); };
  const env = { ...process.env, WORKFLOW_DB_PORT: '0', WORKFLOW_API_PORT: '0', WORKFLOW_WORKER_PORT: '0' };
  const overlay = 'services:\n  api:\n    image: workflow-benchmark-local:latest\n  worker:\n    image: workflow-benchmark-local:latest\n';
  const docker = (args, timeout = 60000) => {
    requireValue(performance.now() < deadline, 'Benchmark exceeded its 30 minute deadline');
    return execute('docker', args, { env, input: args[0] === 'compose' ? overlay : undefined, timeout: Math.max(1, Math.floor(Math.min(timeout, deadline - performance.now()))) });
  };
  const composeArgs = ['compose', '--project-directory', root, '-f', resolve(root, 'compose.yaml'), '-f', '-', '-p', project];
  const compose = (args, timeout) => docker([...composeArgs, ...args], timeout);
  const ids = async (service) => (await compose(['ps', '-q', ...(service ? [service] : [])])).trim().split(/\s+/).filter(Boolean);
  const port = async (service, number, index) => loopback(await compose(['port', ...(index ? ['--index', String(index)] : []), service, String(number)]));
  const result = { schemaVersion: 1, mode: options.pilot ? 'pilot' : 'benchmark', project, startedAt: new Date().toISOString(),
    workload: { shape: 'root -> four parallel branches -> sum join -> tail', tasks: 7, delayTasks: 6, taskDurationMillis: 50,
      workflowsPerRun: options.count, warmupWorkflowsPerRun: 1, workers: [1, 2, 4] }, runs: [] };
  let failure, localDocker = false;
  try {
    requireValue(!env.DOCKER_HOST || env.DOCKER_HOST.startsWith('unix://'), 'Refusing a nonlocal DOCKER_HOST');
    const endpoint = JSON.parse(await docker(['context', 'inspect', '--format', '{{json .Endpoints.docker.Host}}']));
    requireValue(typeof endpoint === 'string' && endpoint.startsWith('unix://'), 'Refusing a nonlocal Docker context');
    localDocker = true;
    result.environment = { host: { platform: os.platform(), release: os.release(), arch: os.arch(),
      cpuModel: os.cpus()[0]?.model, logicalCpus: os.cpus().length, memoryBytes: os.totalmem(), node: process.version },
      dockerVersion: JSON.parse(await docker(['version', '--format', '{{json .}}'])),
      dockerInfo: JSON.parse(await docker(['info', '--format', '{"cpus":{{.NCPU}},"memoryBytes":{{.MemTotal}},"os":{{json .OperatingSystem}},"arch":{{json .Architecture}},"driver":{{json .Driver}}}'])),
      composeVersion: (await compose(['version', '--short'])).trim(), imageMode: options.reuseImages ? 'reuse' : 'build' };
    if (!options.reuseImages) await compose(['build', 'api'], 600000);
    result.environment.image = JSON.parse(await docker(['image', 'inspect', '--format', '{{json .Id}}', 'workflow-benchmark-local:latest']));
    let api, workers;
    const connect = async (count) => {
      await compose(['up', '-d', '--no-build', '--scale', `worker=${count}`, '--wait', '--wait-timeout', '90'], 120000);
      api = await port('api', 8080);
      result.ports = { api, postgres: await port('postgres', 5432) };
      await ready(`${api}/health/ready`, request);
      workers = await ids('worker');
      requireValue(workers.length === count, `Expected ${count} workers, found ${workers.length}`);
      const urls = await Promise.all(workers.map((_, i) => port('worker', 9091, i + 1)));
      await Promise.all(urls.map((url) => ready(`${url}/metrics`, request)));
      result.ports.workers = urls;
    };
    const submit = async (body) => {
      const response = await request(`${api}/workflows`, { method: 'POST', body });
      requireValue(typeof response.id === 'string' && /^[a-f0-9-]{36}$/i.test(response.id), 'Submission missing workflow UUID');
      return response.id;
    };
    const completed = async (workflowIds) => {
      const workflows = await waitFor('terminal workflows', async () => {
        const views = await Promise.all(workflowIds.map((id) => request(`${api}/workflows/${id}`)));
        return views.every((view) => terminal.has(view.state)) && views;
      });
      const observedAt = performance.now();
      const samples = await Promise.all(workflows.map(async (workflow) => ({ workflow,
        attempts: await request(`${api}/workflows/${workflow.id}/attempts`) })));
      return { samples, observedAt };
    };
    const snapshot = async (phase, workflowIds = []) => {
      const containers = await ids();
      requireValue(containers.length > 0, 'No project containers for docker stats');
      const activeWorkflows = async () => (await Promise.all(workflowIds.map((id) => request(`${api}/workflows/${id}`)))).filter((view) => !terminal.has(view.state)).length;
      const activeWorkflowsAtStart = await activeWorkflows();
      const [stats, apiMetrics, workerMetrics] = await Promise.all([
        docker(['stats', '--no-stream', '--format', '{{json .}}', ...containers]),
        request(`${api}/actuator/prometheus`, { text: true }),
        Promise.all(result.ports.workers.map((url) => request(`${url}/metrics`, { text: true }))),
      ]);
      const activeWorkflowsAtEnd = await activeWorkflows();
      const pools = apiMetrics.split('\n').filter((line) => /^(hikaricp_|jdbc_)/.test(line));
      return { phase, at: new Date().toISOString(), activeWorkflowsAtStart, activeWorkflowsAtEnd, dockerStats: stats.trim().split('\n').map((line) => JSON.parse(line)),
        apiMetrics, workerMetrics, dbPool: { status: pools.length ? 'exposed' : 'not-exposed', samples: pools } };
    };
    for (const count of [1, 2, 4]) {
      await connect(count);
      const warmupStarted = performance.now(), warmup = await completed([await submit(workload())]);
      summarize(warmup.samples, warmup.observedAt - warmupStarted);
      const snapshots = [await snapshot('before')], begin = performance.now(), workflowIds = [];
      for (let i = 0; i < options.count; i++) workflowIds.push(await submit(workload()));
      const [done, during] = await Promise.all([completed(workflowIds), snapshot('during', workflowIds)]);
      requireValue(done.samples.every(({ workflow }) => workflow.tasks.find((t) => t.id === 'join')?.result?.sum === 6), 'Incorrect sum result');
      snapshots.push(during, await snapshot('after'));
      result.runs.push({ workers: count, ports: structuredClone(result.ports), ...summarize(done.samples, done.observedAt - begin), snapshots, samples: done.samples });
    }
    await connect(1);
    const effectCount = async () => metric(await request(`${api}/actuator/prometheus`, { text: true }), options.effectMetric);
    const before = await effectCount(), victim = workers[0];
    requireValue(/^[a-f0-9]{12,64}$/.test(victim), 'Invalid worker container ID');
    const labels = JSON.parse(await docker(['inspect', '--format', '{{json .Config.Labels}}', victim]));
    requireValue(labels['com.docker.compose.project'] === project && labels['com.docker.compose.service'] === 'worker', 'Refusing to kill a foreign container');
    const recoveryId = await submit({ tasks: [{ id: 'effect', type: 'db_write', parameters: { value: 7, afterEffectMillis: 3000 }, dependencies: [], policy }] });
    const effectsAtKill = await waitFor('effect committed while task is running', async () => {
      const view = await request(`${api}/workflows/${recoveryId}`);
      requireValue(view.state !== 'failed' && view.state !== 'succeeded', 'Recovery task finished before kill window');
      if (!view.tasks.some((t) => t.state === 'running')) return false;
      const observed = await effectCount();
      return observed === before + 1 && observed;
    }, 30000, 50);
    const killedAt = performance.now();
    await docker(['kill', victim]);
    await docker(['restart', victim]);
    api = await port('api', 8080); result.ports.api = api;
    await ready(`${api}/health/ready`, request);
    result.ports.workers = [await port('worker', 9091, 1)];
    await ready(`${result.ports.workers[0]}/metrics`, request);
    const recovered = await completed([recoveryId]);
    summarize(recovered.samples, recovered.observedAt - killedAt);
    const effectsAfter = await effectCount(), effects = effectsAfter - before;
    result.recovery = { killedContainer: victim, effectMetric: options.effectMetric, effectsBefore: before, effectsAtKill, effectsAfter, effects, duplicateEffects: Math.max(0, effects - 1),
      attempts: recovered.samples[0].attempts.length, duplicateAttempts: duplicateAttempts(recovered.samples[0].attempts),
      snapshots: [await snapshot('recovered')], samples: recovered.samples };
    Object.assign(result.recovery, recoverySummary(recovered.samples[0].attempts, effects, recovered.observedAt - killedAt));
    result.targets = options.targets ? evaluateTargets(result, options.targets) : { status: 'not-evaluated', reason: 'Supply pilot-derived targets explicitly' };
    result.status = result.targets.passed === false ? 'failed-targets' : 'measured';
  } catch (error) { failure = error; result.status = 'failed'; result.error = error.message; console.error(error.message); }
  finally {
    try {
      if (localDocker) await execute('docker', [...composeArgs, 'down', '--volumes', '--remove-orphans', '--timeout', '10'], { env, input: overlay, timeout: 60000 });
      result.cleanup = localDocker ? 'succeeded' : 'not-started';
    }
    catch (error) { console.error(`Project cleanup failed: ${error.message}`); result.cleanup = 'failed'; result.cleanupError = error.message; failure ??= error; result.status = 'failed'; }
    result.durationMillis = performance.now() - started;
    result.finishedAt = new Date().toISOString();
    const output = resolve(options.output);
    await save(output, result);
    if (save === persist) console.log(`Benchmark result: ${output} (${result.status})`);
  }
  if (failure) throw failure;
  return result;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  try { const result = await runBenchmark(parseArgs(process.argv.slice(2))); if (result.status === 'failed-targets') process.exitCode = 1; }
  catch (error) { console.error(`Benchmark failed: ${error.message}`); process.exitCode = 1; }
}
