import { test } from 'node:test';
import assert from 'node:assert/strict';
import { dedupeEvents, projectNaiveEventRefresh } from '../src/index.js';
import { simulateScenario, runSimulation } from '../src/index.js';

const jitterTimestamps = [
  2000, 2120, 2260, 2450, 2700, 3050, 3500, 4100, 4900, 5900, 7100, 8600,
  10400, 12600, 15200, 18400, 22200, 26600, 31700, 37500, 44000, 51200, 59000,
];

function stormScenario(duplicateTimestamps = jitterTimestamps, now = 60_000) {
  const events = [
    {
      id: 'evt-ready',
      type: 'node-update',
      node: 'node-2',
      at: 1000,
      key: 'node-update:node-2:rv-20',
      resourceVersion: 'rv-20',
      reason: 'NodeReady',
      ready: true,
    },
    ...duplicateTimestamps.map((at, index) => ({
      id: `evt-dup-${index + 1}`,
      type: 'node-update',
      node: 'node-2',
      at,
      key: 'node-update:node-2:rv-20',
      resourceVersion: 'rv-20',
      reason: 'NodeReady',
      ready: true,
    })),
  ];
  return {
    now,
    backoff: { baseMs: 10_000, maxMs: 300_000 },
    dedupe: { enabled: true, windowMs: 1_000 },
    starvation: { minDuplicateRequeues: 3 },
    nodes: [
      {
        name: 'node-2',
        ready: false,
        labels: { 'node-pool': 'edge' },
        capacity: { cpu: 2, memory: 8 },
      },
    ],
    pods: [
      {
        id: 'web-dup',
        requests: { cpu: 1, memory: 2 },
        nodeSelector: { 'node-pool': 'edge' },
      },
    ],
    queue: {
      entries: [{ pod: 'web-dup', queue: 'unschedulableQ', enqueuedAt: 0, attempts: 0 }],
    },
    events,
    retries: [
      { pod: 'web-dup', at: 0, result: 'unschedulable', reason: 'NodeNotReady', node: 'node-2', attempts: 1 },
    ],
  };
}

test('强身份事件的时间抖动副本全部归并为一组，抖动跨度被统计', () => {
  const events = [
    { id: 'a', type: 'node-update', node: 'n1', at: 1000, key: 'k1', resourceVersion: 'rv1', ready: true },
    { id: 'b', type: 'node-update', node: 'n1', at: 1012, key: 'k1', resourceVersion: 'rv1', ready: true },
    { id: 'c', type: 'node-update', node: 'n1', at: 998, key: 'k1', resourceVersion: 'rv1', ready: true },
    { id: 'd', type: 'node-update', node: 'n1', at: 1045, key: 'k1', resourceVersion: 'rv1', ready: true },
    { id: 'e', type: 'node-update', node: 'n1', at: 1003, key: 'k1', resourceVersion: 'rv1', ready: true },
    { id: 'f', type: 'node-update', node: 'n1', at: 1090, key: 'k1', resourceVersion: 'rv1', ready: true },
    { id: 'g', type: 'node-update', node: 'n1', at: 5000, key: 'k2', resourceVersion: 'rv2', ready: true },
  ];
  const result = dedupeEvents(events);
  assert.equal(result.groups.length, 2);
  const jitterGroup = result.groups.find((group) => group.identity === 'key:k1');
  assert.equal(jitterGroup.members.length, 6);
  assert.equal(jitterGroup.duplicateCount, 5);
  assert.equal(jitterGroup.firstAt, 998);
  assert.equal(jitterGroup.lastAt, 1090);
  assert.equal(jitterGroup.spanMs, 92);
  assert.equal(result.duplicateCount, 5);

  const again = dedupeEvents(events);
  assert.deepEqual(
    again.groups.map((group) => group.identity),
    result.groups.map((group) => group.identity),
  );
});

test('无身份键事件在滑动窗口内合并，窗口外视为新的合法事件', () => {
  const events = [
    { id: 'a', type: 'node-update', node: 'n1', at: 0, reason: 'Ready' },
    { id: 'b', type: 'node-update', node: 'n1', at: 600, reason: 'Ready' },
    { id: 'c', type: 'node-update', node: 'n1', at: 2000, reason: 'Ready' },
  ];
  const result = dedupeEvents(events, { windowMs: 1000 });
  assert.equal(result.groups.length, 2);
  assert.equal(result.groups[0].kind, 'window');
  assert.equal(result.groups[0].duplicateCount, 1);
  assert.equal(result.groups[1].duplicateCount, 0);
});

test('抖动重复事件反复刷新 backoff 窗口，Pod 被判定为饥饿', () => {
  const report = simulateScenario(stormScenario());
  assert.equal(report.starvedPods.length, 1);
  const starved = report.starvedPods[0];
  assert.equal(starved.podId, 'web-dup');
  assert.equal(starved.kind, 'duplicate-event-requeue-storm');
  assert.equal(starved.duplicateEventCount, jitterTimestamps.length);
  assert.equal(starved.rawEventCount, jitterTimestamps.length + 1);
  // 每个事件都在旧窗口到期前到达，24 个事件全部抢占了尚未完成的 backoff 窗口。
  assert.equal(starved.preemptedBackoffWindows, jitterTimestamps.length + 1);
  // 最后一份抖动副本在 59000 重新武装 10s backoff -> 69000，超过评估时刻 60000。
  assert.equal(starved.projectedSchedulableAt, 69_000);
  // 去重后的规范时间线：t=1000 节点就绪，原 backoff 到 10000 到期。
  assert.equal(starved.faithfulSchedulableAt, 10_000);
  assert.equal(starved.recommendedSchedulableAt, 1_000);

  const actions = report.recoveryOrder.map((step) => step.action);
  assert.ok(actions.includes('deduplicate-event-stream'));
  const suppress = report.recoveryOrder.find((step) => step.action === 'suppress-duplicate-wake-refresh');
  assert.equal(suppress.target, 'web-dup');
  assert.equal(suppress.naiveSchedulableAt, 69_000);
  assert.equal(suppress.dedupedSchedulableAt, 10_000);
});

test('同一风暴用原始事件直接投影时，刷新截止时间单调后移', () => {
  const sim = runSimulation(stormScenario());
  const runtime = sim.pods.find((pod) => pod.pod.id === 'web-dup');
  const group = sim.dedupe.groups.find((candidate) => candidate.identity === 'key:node-update:node-2:rv-20');
  const projection = projectNaiveEventRefresh(runtime, group.members, sim.policy);
  assert.equal(projection.refreshes.length, jitterTimestamps.length + 1);
  assert.ok(projection.projectedSchedulableAt > 60_000);
  const untils = projection.refreshes.map((refresh) => refresh.until);
  for (let index = 1; index < untils.length; index += 1) {
    assert.ok(untils[index] > untils[index - 1]);
  }
});

test('只有首个唯一就绪事件、没有重复抖动时，Pod 不被饥饿并按就绪时间恢复', () => {
  const report = simulateScenario(stormScenario([]));
  assert.equal(report.starvedPods.length, 0);
  const recovery = report.podRecoveryOrder[0];
  assert.equal(recovery.podId, 'web-dup');
  assert.equal(recovery.recoveryAt, 1_000);
  assert.equal(recovery.nextEligibleAt, 10_000);
});
