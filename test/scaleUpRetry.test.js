import { test } from 'node:test';
import assert from 'node:assert/strict';
import { simulateScenario, runSimulation, ResourceBoard } from '../src/index.js';

// 场景：web-scale 因 CPU 不足连续失败 4 次，退避 10/20/40/80s；
// t=100000 节点扩容（node-1 CPU 8 -> 16）使资源就绪，
// 但 t=70000 那次失败的旧 backoff 持续到 150000，仍阻止调度；
// Pod 在 150000 backoff 到期后重试成功。
const scaleScenario = {
  now: 160_000,
  backoff: { baseMs: 10_000, maxMs: 300_000 },
  nodes: [
    { name: 'node-1', ready: true, capacity: { cpu: 8, memory: 32 }, used: { cpu: 6, memory: 24 } },
  ],
  pods: [
    { id: 'web-scale', name: 'web-scale', requests: { cpu: 4, memory: 4 } },
  ],
  queue: {
    entries: [{ pod: 'web-scale', queue: 'unschedulableQ', enqueuedAt: 0, attempts: 0 }],
  },
  events: [
    {
      id: 'evt-scale',
      type: 'node-scale',
      node: 'node-1',
      at: 100_000,
      key: 'node-scale:node-1:rv-7',
      resourceVersion: 'rv-7',
      capacity: { cpu: 16, memory: 32 },
    },
  ],
  retries: [
    { pod: 'web-scale', at: 0, result: 'unschedulable', reason: 'Insufficient cpu', attempts: 1 },
    { pod: 'web-scale', at: 10_000, result: 'unschedulable', reason: 'Insufficient cpu', attempts: 2 },
    { pod: 'web-scale', at: 30_000, result: 'unschedulable', reason: 'Insufficient cpu', attempts: 3 },
    { pod: 'web-scale', at: 70_000, result: 'unschedulable', reason: 'Insufficient cpu', attempts: 4 },
    { pod: 'web-scale', at: 150_000, result: 'scheduled', node: 'node-1' },
  ],
};

test('扩容前资源不足、扩容后可容纳（资源变化时间线）', () => {
  const board = new ResourceBoard([
    { name: 'node-1', ready: true, capacity: { cpu: 8, memory: 32 }, used: { cpu: 6, memory: 24 } },
  ]);
  board.addEvent(scaleScenario.events[0]);
  const pod = scaleScenario.pods[0];
  assert.equal(board.canFit(pod, 99_999).ok, false);
  assert.equal(board.canFit(pod, 99_999).reason, 'Insufficient cpu');
  const after = board.canFit(pod, 100_000);
  assert.equal(after.ok, true);
  assert.equal(after.node, 'node-1');
  assert.equal(board.findResolvedAt(pod, 70_000, [100_000]), 100_000);
});

test('计算每次失败入队的 backoff 与可调度时间（10/20/40/80s）', () => {
  const report = simulateScenario(scaleScenario);
  const pod = report.pods[0];
  assert.deepEqual(pod.segments.map((segment) => segment.backoffMs), [10_000, 20_000, 40_000, 80_000]);
  assert.deepEqual(pod.segments.map((segment) => segment.backoffUntil), [10_000, 30_000, 70_000, 150_000]);
  const failures = pod.enqueues.filter((entry) => entry.trigger === 'schedule-failure');
  assert.deepEqual(failures.map((entry) => entry.availableAt), [10_000, 30_000, 70_000, 150_000]);
  assert.deepEqual(failures.map((entry) => entry.queue), ['backoffQ', 'backoffQ', 'backoffQ', 'backoffQ']);
});

test('扩容事件在 100000 唤醒但旧 backoff 仍把可调度时间挡在 150000', () => {
  const report = simulateScenario(scaleScenario);
  const wake = report.eventWakes.find((item) => item.eventId === 'evt-scale');
  assert.ok(wake, 'scale event should produce a canonical wake');
  assert.equal(wake.at, 100_000);
  assert.equal(wake.queue, 'backoffQ');
  assert.equal(wake.availableAt, 150_000);

  const last = report.pods[0].segments[3];
  assert.equal(last.resolvedAt, 100_000);
  assert.equal(last.staleBlocking, true);
  assert.equal(last.overrunMs, 50_000);
  assert.equal(last.hintedAvailableAt, 100_000);

  assert.equal(report.staleBackoffs.length, 1);
  assert.equal(report.staleBackoffs[0].podId, 'web-scale');
  assert.equal(report.staleBackoffs[0].overrunMs, 50_000);
  assert.equal(report.expiredBackoffs.length, 4);
  assert.equal(report.reasonMismatches.length, 0);
});

test('扩容后的重试在 backoff 到期的 150000 成功并完成分配', () => {
  const sim = runSimulation(scaleScenario);
  const pod = sim.pods.find((runtime) => runtime.pod.id === 'web-scale');
  assert.equal(pod.scheduledAt, 150_000);
  const node = sim.board.stateAt(150_000).get('node-1');
  assert.equal(node.used.cpu, 10);
  assert.equal(node.used.memory, 28);

  const report = simulateScenario(scaleScenario);
  const recovery = report.podRecoveryOrder[0];
  assert.equal(recovery.podId, 'web-scale');
  assert.equal(recovery.observedScheduledAt, 150_000);
  // 按“解析事件即重置过期 backoff / queueing hint 立即入 activeQ”的修复策略，
  // 建议恢复时间是扩容时刻 100000，而不是旧 backoff 截止的 150000。
  assert.equal(recovery.recoveryAt, 100_000);

  const resetStep = report.recoveryOrder.find((step) => step.action === 'reset-stale-backoff');
  assert.ok(resetStep);
  assert.equal(resetStep.target, 'web-scale');
  assert.equal(resetStep.conditionReadyAt, 100_000);
  assert.equal(resetStep.faithfulSchedulableAt, 150_000);
  assert.equal(resetStep.savedMs, 50_000);
  assert.deepEqual(
    report.recoveryOrder.find((step) => step.action === 'schedule-in-recovery-order').order,
    ['web-scale'],
  );
});

test('没有扩容事件时 Pod 持续不可调度，恢复顺序将其标记为容量阻塞', () => {
  const scenario = {
    ...scaleScenario,
    events: [],
    retries: scaleScenario.retries.filter((retry) => retry.result !== 'scheduled'),
    now: 160_000,
  };
  const report = simulateScenario(scenario);
  const pod = report.pods[0];
  assert.equal(pod.segments[3].resolvedAt, null);
  assert.equal(pod.segments[3].staleBlocking, false);
  const recovery = report.podRecoveryOrder[0];
  assert.equal(recovery.recoveryAt, null);
  assert.equal(recovery.blockingReason, 'Insufficient cpu');
  assert.ok(report.recoveryOrder.some((step) => step.action === 'expand-capacity-or-fix-constraint'));
});
