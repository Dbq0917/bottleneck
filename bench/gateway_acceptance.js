#!/usr/bin/env node
/*
 * 模型网关限流改造的验收脚本（无外部依赖，本地 Bottleneck）。
 *
 * 用法：
 *   node --expose-gc bench/gateway_acceptance.js            # 跑全部场景
 *   node --expose-gc bench/gateway_acceptance.js throughput # 只跑某个场景
 *   REPEAT=5 node --expose-gc bench/gateway_acceptance.js   # 每个场景重复 N 次
 *
 * 阈值来自任务题面：
 *   1. 200 个 20ms 作业 / 8 并发，总耗时 <= 540ms（干净裸池约 500~520）。
 *   2. 40 条高优先级对话晚到，p99 <= 200ms 且 max <= 260ms。
 *   3. 4000 个 32KB 待跑作业：GC 后堆增 <= 8MB；清空并 GC 后 heapUsed <= 4.5MB。
 *   4. 任意采样点：RECEIVED + QUEUED(queued()) + RUNNING+EXECUTING == 真实未完成数，
 *      不允许任何作业既不在队里也不在跑。
 *   额度 120 / 投 300 的刷新场景同时校验“先结 120、其余可见为排队、刷新后全部完成”。
 */

const path = require('path');
const Bottleneck = require(process.env.BN_LIB || path.join(__dirname, '..', 'lib'));

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const gc = () => { if (typeof global.gc === 'function') global.gc(); };
const mb = (bytes) => bytes / (1024 * 1024);
const round1 = (n) => Math.round(n * 10) / 10;

function percentile(values, p) {
  if (!values.length) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  const index = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[index];
}

function columnSnapshot(limiter) {
  const counts = limiter.counts();
  const queued = limiter.queued();
  const received = counts.RECEIVED | 0;
  const running = (counts.RUNNING | 0) + (counts.EXECUTING | 0);
  return { received, queued, running, sum: received + queued + running, counts };
}

// 以“每个 schedule 返回的 promise 是否 settle”作为真实未完成口径。
class Truth {
  constructor() { this.pending = new Set(); this.violations = []; this.checks = 0; }
  add(id) { this.pending.add(id); }
  settle(id) { this.pending.delete(id); }
  check(limiter, at, source) {
    this.checks++;
    const snap = columnSnapshot(limiter);
    if (snap.queued !== (snap.counts.QUEUED | 0)) {
      this.violations.push({ at, source, reason: 'queued != counts.QUEUED', snap });
    }
    if (snap.sum !== this.pending.size) {
      this.violations.push({ at, source, expected: this.pending.size, actual: snap.sum, snap });
    }
    return snap;
  }
  sampler(limiter, intervalMs = 1) {
    return setInterval(() => this.check(limiter, Date.now(), 'sample'), intervalMs);
  }
  stop(timer) { clearInterval(timer); }
}

const results = [];
function record(name, ok, metrics, limits) {
  results.push({ name, ok, metrics, limits });
  const flag = ok ? 'PASS' : 'FAIL';
  console.log(`[${flag}] ${name}`);
  for (const [key, value] of Object.entries(metrics || {})) {
    console.log(`       ${key}=${typeof value === 'number' ? round1(value) : value}`);
  }
  if (!ok && limits) console.log(`       limits=${JSON.stringify(limits)}`);
}

async function scenarioThroughput() {
  const N = 200;
  const DURATION = 20;
  const CONCURRENCY = 8;
  const limiter = new Bottleneck({ maxConcurrent: CONCURRENCY, minTime: 0 });
  const truth = new Truth();
  const timer = truth.sampler(limiter, 1);
  const startedAt = performance.now();
  const latencies = [];
  await Promise.all(Array.from({ length: N }, (_, index) => {
    const id = `t${index}`;
    truth.add(id);
    const submittedAt = performance.now();
    const promise = limiter.schedule({ id }, () => sleep(DURATION));
    truth.check(limiter, Date.now(), 'after-submit');
    return promise
      .then(() => { latencies.push(performance.now() - submittedAt); truth.settle(id); })
      .catch((error) => { truth.settle(id); throw error; });
  }));
  truth.stop(timer);
  const makespan = performance.now() - startedAt;
  await limiter.disconnect();
  const ok = makespan <= 540 && truth.violations.length === 0;
  record('throughput 200x20ms C8 (makespan <= 540)', ok, {
    makespanMs: Math.round(makespan),
    idealMs: (N / CONCURRENCY) * DURATION,
    overheadVsIdealMs: Math.round(makespan - (N / CONCURRENCY) * DURATION),
    p50Ms: Math.round(percentile(latencies, 50)),
    p99Ms: Math.round(percentile(latencies, 99)),
    invariantChecks: truth.checks,
    invariantViolations: truth.violations.length,
  }, { makespanMs: '<=540', invariantViolations: 0 });
  if (truth.violations.length) console.log('       first violations:', JSON.stringify(truth.violations.slice(0, 2)));
  return ok;
}

async function scenarioBatchOnly() {
  const N = 400;
  const DURATION = 20;
  const CONCURRENCY = 8;
  const limiter = new Bottleneck({ maxConcurrent: CONCURRENCY, minTime: 0 });
  const latencies = [];
  const startedAt = performance.now();
  await Promise.all(Array.from({ length: N }, (_, index) =>
    limiter.schedule({ id: `b${index}`, priority: 5 }, () => sleep(DURATION))
      .then(() => latencies.push(performance.now() - startedAt))
  ));
  const makespan = performance.now() - startedAt;
  await limiter.disconnect();
  record('batch-only 400x20ms C8 (narrative baseline p50~490 p99~960)', true, {
    makespanMs: Math.round(makespan),
    p50Ms: Math.round(percentile(latencies, 50)),
    p99Ms: Math.round(percentile(latencies, 99)),
    maxMs: Math.round(Math.max(...latencies)),
  });
  return true;
}

async function scenarioConversation(delayMs = Number(process.env.CONV_DELAY || 150)) {
  const BATCH = 400;
  const CONV = 40;
  const DURATION = 20;
  const CONCURRENCY = 8;
  const limiter = new Bottleneck({ maxConcurrent: CONCURRENCY, minTime: 0 });
  const truth = new Truth();
  const timer = truth.sampler(limiter, 1);
  const batchLatencies = [];
  const convLatencies = [];
  const t0 = performance.now();

  const batchJobs = Array.from({ length: BATCH }, (_, index) => {
    const id = `batch${index}`;
    truth.add(id);
    return limiter.schedule({ id, priority: 5 }, () => sleep(DURATION))
      .then(() => { batchLatencies.push(performance.now() - t0); truth.settle(id); })
      .catch((error) => { truth.settle(id); throw error; });
  });

  await sleep(delayMs);
  const convJobs = Array.from({ length: CONV }, (_, index) => {
    const id = `conv${index}`;
    truth.add(id);
    const submittedAt = performance.now();
    const promise = limiter.schedule({ id, priority: 0 }, () => sleep(DURATION));
    truth.check(limiter, Date.now(), 'after-conv-submit');
    return promise
      .then(() => { convLatencies.push(performance.now() - submittedAt); truth.settle(id); })
      .catch((error) => { truth.settle(id); throw error; });
  });

  await Promise.all([...batchJobs, ...convJobs]);
  truth.stop(timer);
  await limiter.disconnect();
  const p99 = percentile(convLatencies, 99);
  const max = Math.max(...convLatencies);
  const ok = p99 <= 200 && max <= 260 && truth.violations.length === 0;
  record(`conversation priority (delay=${delayMs}ms; p99<=200 max<=260)`, ok, {
    convP50Ms: Math.round(percentile(convLatencies, 50)),
    convP99Ms: Math.round(p99),
    convMaxMs: Math.round(max),
    batchP50Ms: Math.round(percentile(batchLatencies, 50)),
    batchP99Ms: Math.round(percentile(batchLatencies, 99)),
    invariantViolations: truth.violations.length,
  }, { convP99Ms: '<=200', convMaxMs: '<=260', invariantViolations: 0 });
  if (truth.violations.length) console.log('       first violations:', JSON.stringify(truth.violations.slice(0, 2)));
  return ok;
}

async function scenarioReservoir() {
  const TOTAL = 300;
  const QUOTA = 120;
  const INTERVAL = 1000;
  const limiter = new Bottleneck({
    reservoir: QUOTA,
    reservoirRefreshInterval: INTERVAL,
    reservoirRefreshAmount: QUOTA,
    minTime: 0,
  });
  const truth = new Truth();
  const timer = truth.sampler(limiter, 2);
  let completed = 0;
  const t0 = Date.now();
  const jobs = [];
  for (let index = 0; index < TOTAL; index += 1) {
    const id = `q${index}`;
    truth.add(id);
    jobs.push(limiter.schedule({ id }, () => sleep(20))
      .then(() => { completed += 1; truth.settle(id); })
      .catch((error) => { truth.settle(id); throw error; }));
  }
  await sleep(160);
  const firstWave = { completed, snapshot: columnSnapshot(limiter) };
  await sleep(INTERVAL + 500);
  const afterFirstRefresh = { completed, snapshot: columnSnapshot(limiter) };
  await Promise.all(jobs);
  truth.stop(timer);
  const totalMs = Date.now() - t0;
  await limiter.disconnect();
  const visibleBacklog = firstWave.snapshot.queued + firstWave.snapshot.received;
  const ok = completed === TOTAL
    && firstWave.completed === QUOTA
    && visibleBacklog === TOTAL - QUOTA
    && afterFirstRefresh.completed >= QUOTA * 2
    && truth.violations.length === 0;
  record('reservoir 120 / inject 300 / refresh 1000ms', ok, {
    firstWaveCompletedAt160ms: firstWave.completed,
    firstWaveBacklogVisible: visibleBacklog,
    afterFirstRefreshCompleted: afterFirstRefresh.completed,
    allCompleted: completed,
    totalMs,
    invariantViolations: truth.violations.length,
  }, { firstWaveCompletedAt160ms: 120, backlogVisible: 180, invariantViolations: 0 });
  if (truth.violations.length) console.log('       first violations:', JSON.stringify(truth.violations.slice(0, 2)));
  return ok;
}

async function scenarioMemory() {
  const N = 4000;
  const PAYLOAD_BYTES = 32 * 1024;
  gc();
  await sleep(30);
  gc();
  const heapBase = process.memoryUsage().heapUsed;

  let releaseGate;
  const gate = new Promise((resolve) => { releaseGate = resolve; });
  const limiter = new Bottleneck({ maxConcurrent: 8, minTime: 0 });
  const truth = new Truth();
  const timer = truth.sampler(limiter, 5);

  for (let index = 0; index < N; index += 1) {
    const id = `mem${index}`;
    const payload = Buffer.alloc(PAYLOAD_BYTES, (index * 31) & 0xff);
    truth.add(id);
    limiter.schedule({ id }, (buffer) => gate.then(() => buffer), payload)
      .then(() => { truth.settle(id); })
      .catch((error) => { truth.settle(id); throw error; });
  }

  const admitDeadline = Date.now() + 30000;
  while (Date.now() < admitDeadline) {
    const snap = columnSnapshot(limiter);
    if (snap.received === 0 && snap.sum === N) break;
    await sleep(10);
  }
  await sleep(80);
  gc();
  const heapPeak = process.memoryUsage().heapUsed;
  const peakGrowthMb = mb(heapPeak - heapBase);
  const backlog = columnSnapshot(limiter);

  releaseGate();
  const drainDeadline = Date.now() + 60000;
  while (truth.pending.size > 0 && Date.now() < drainDeadline) await sleep(20);
  truth.stop(timer);
  await sleep(200);
  gc(); gc();
  const heapEnd = process.memoryUsage().heapUsed;
  await limiter.disconnect(false);

  const ok = peakGrowthMb <= 8 && mb(heapEnd) <= 4.5 && truth.violations.length === 0 && truth.pending.size === 0;
  record('memory 4000 x 32KB pending (growth <= 8MB, after clear <= 4.5MB)', ok, {
    heapBaseMb: round1(mb(heapBase)),
    heapPeakGcMb: round1(mb(heapPeak)),
    heapGrowthMb: round1(peakGrowthMb),
    heapAfterClearGcMb: round1(mb(heapEnd)),
    backlogAtPeak: backlog.sum,
    backlogColumns: `${backlog.received}/${backlog.queued}/${backlog.running}`,
    invariantViolations: truth.violations.length,
  }, { heapGrowthMb: '<=8', heapAfterClearGcMb: '<=4.5', invariantViolations: 0 });
  if (truth.violations.length) console.log('       first violations:', JSON.stringify(truth.violations.slice(0, 2)));
  return ok;
}

async function main() {
  const only = process.argv[2];
  const repeat = Number(process.env.REPEAT || 1);
  const scenarios = {
    throughput: scenarioThroughput,
    batch: scenarioBatchOnly,
    conversation: scenarioConversation,
    reservoir: scenarioReservoir,
    memory: scenarioMemory,
  };
  const names = only ? [only] : ['throughput', 'batch', 'conversation', 'reservoir', 'memory'];
  let allOk = true;
  for (let round = 0; round < repeat; round += 1) {
    if (repeat > 1) console.log(`\n===== repeat ${round + 1}/${repeat} =====`);
    for (const name of names) {
      try {
        const ok = await scenarios[name]();
        allOk = allOk && ok;
      } catch (error) {
        allOk = false;
        console.error(`[ERROR] ${name}:`, error);
      }
    }
  }
  console.log(`\n${allOk ? 'ALL ACCEPTANCE CHECKS PASSED' : 'ACCEPTANCE CHECKS FAILED'}`);
  process.exit(allOk ? 0 : 1);
}

main();
