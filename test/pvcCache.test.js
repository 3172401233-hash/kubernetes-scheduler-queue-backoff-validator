import { test } from 'node:test';
import assert from 'node:assert/strict';
import { ErrorCache, errorCacheKey, simulateScenario } from '../src/index.js';

test('ErrorCache 记录未调度原因：未命中、命中、TTL 过期与主动失效', () => {
  const cache = new ErrorCache({ ttlMs: 30_000 });
  const first = cache.record('pod-a', 'PVCNotBound', { at: 0 });
  assert.equal(first.hit, false);
  assert.equal(first.key, errorCacheKey('pod-a', 'PVCNotBound'));

  const second = cache.record('pod-a', 'PVCNotBound', { at: 10_000 });
  assert.equal(second.hit, true);
  assert.equal(second.entry.hits, 1);

  assert.equal(cache.get(errorCacheKey('pod-a', 'PVCNotBound'), 29_999) !== null, true);
  assert.equal(cache.get(errorCacheKey('pod-a', 'PVCNotBound'), 30_000), null);

  const refreshed = cache.record('pod-a', 'PVCNotBound', { at: 31_000 });
  assert.equal(refreshed.hit, false);
  assert.equal(cache.stats.refreshes, 1);

  const removed = cache.invalidate((entry) => entry.pod === 'pod-a');
  assert.deepEqual(removed, [errorCacheKey('pod-a', 'PVCNotBound')]);
  assert.equal(cache.stats.invalidations, 1);
});

const pvcScenario = {
  now: 30_000,
  backoff: { baseMs: 10_000, maxMs: 300_000 },
  errorCache: { ttlMs: 60_000 },
  nodes: [
    { name: 'node-1', ready: true, capacity: { cpu: 8, memory: 32 }, used: { cpu: 6, memory: 24 } },
  ],
  pods: [
    {
      id: 'web-pvc',
      requests: { cpu: 1, memory: 2 },
      pvc: { name: 'data-pvc', bound: false },
    },
  ],
  queue: {
    entries: [{ pod: 'web-pvc', queue: 'unschedulableQ', enqueuedAt: 0, attempts: 0 }],
  },
  events: [
    { id: 'pvc-bind', type: 'pvc-bind', pvc: 'data-pvc', at: 20_000, key: 'pvc-bind:data-pvc:rv-3', bound: true },
  ],
  retries: [
    { pod: 'web-pvc', at: 0, result: 'unschedulable', reason: 'PVCNotBound', attempts: 1 },
    { pod: 'web-pvc', at: 10_000, result: 'unschedulable', reason: 'PVCNotBound', attempts: 2 },
    { pod: 'web-pvc', at: 30_000, result: 'scheduled', node: 'node-1' },
  ],
};

test('PVC 未绑定时等待，绑定事件后旧 backoff 仍挡到 30000', () => {
  const report = simulateScenario(pvcScenario);
  const pod = report.pods[0];
  assert.equal(pod.pvc.name, 'data-pvc');
  assert.deepEqual(pod.segments.map((segment) => segment.backoffUntil), [10_000, 30_000]);
  assert.equal(pod.segments[1].resolvedAt, 20_000);
  assert.equal(pod.segments[1].staleBlocking, true);
  assert.equal(pod.segments[1].overrunMs, 10_000);
  assert.equal(pod.scheduledAt, 30_000);

  const releaseStep = report.recoveryOrder.find((step) => step.action === 'release-pvc-waiting-pod');
  assert.ok(releaseStep);
  assert.equal(releaseStep.target, 'web-pvc');
  assert.equal(releaseStep.conditionReadyAt, 20_000);
  assert.equal(releaseStep.recommendedSchedulableAt, 20_000);
});

test('重复的 PVCNotBound 命中错误缓存，绑定事件主动失效缓存键', () => {
  const report = simulateScenario(pvcScenario);
  assert.deepEqual(report.errorCache.traces.map((trace) => trace.hit), [false, true]);
  assert.equal(report.errorCache.stats.hits, 1);
  assert.equal(report.errorCache.stats.misses, 1);
  const invalidation = report.errorCache.invalidations[0];
  assert.equal(invalidation.at, 20_000);
  assert.equal(invalidation.pod, 'web-pvc');
  assert.equal(invalidation.reason, 'PVCNotBound');
  assert.deepEqual(invalidation.keys, ['web-pvc::PVCNotBound']);
});

test('错误缓存 TTL 过期后相同原因重新缓存（miss/refresh 轨迹）', () => {
  const scenario = {
    now: 5_000,
    backoff: { baseMs: 10_000, maxMs: 300_000 },
    errorCache: { ttlMs: 2_000 },
    nodes: [{ name: 'node-1', ready: true, capacity: { cpu: 1, memory: 1 }, used: { cpu: 0, memory: 0 } }],
    pods: [{ id: 'web-cache', requests: { cpu: 10, memory: 10 } }],
    events: [],
    retries: [
      { pod: 'web-cache', at: 0, result: 'unschedulable', reason: 'Insufficient resources', attempts: 1 },
      { pod: 'web-cache', at: 1_000, result: 'unschedulable', reason: 'Insufficient resources', attempts: 2 },
      { pod: 'web-cache', at: 4_000, result: 'unschedulable', reason: 'Insufficient resources', attempts: 3 },
    ],
  };
  const report = simulateScenario(scenario);
  assert.deepEqual(report.errorCache.traces.map((trace) => trace.hit), [false, true, false]);
  assert.equal(report.errorCache.stats.misses, 1);
  assert.equal(report.errorCache.stats.hits, 1);
  assert.equal(report.errorCache.stats.refreshes, 1);
});
