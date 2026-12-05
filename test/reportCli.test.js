import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
import { simulateScenario } from '../src/index.js';

const testDir = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(testDir, '..');
const examplePath = path.join(repoRoot, 'examples', 'scenario.json');
const cliPath = path.join(repoRoot, 'src', 'cli.js');
const scenario = JSON.parse(readFileSync(examplePath, 'utf8'));

test('示例场景输出三类核心结果：过期 backoff、饥饿 Pod、恢复顺序', () => {
  const report = simulateScenario(scenario);
  assert.equal(report.ok, true);
  assert.equal(report.schema, 'kubernetes-scheduler-queue-backoff-validator/report@1');

  assert.equal(report.summary.starvedPods, 1);
  const starved = report.starvedPods[0];
  assert.equal(starved.podId, 'web-dup');
  assert.equal(starved.duplicateEventCount, 33);
  assert.equal(starved.preemptedBackoffWindows, 34);
  assert.equal(starved.projectedSchedulableAt, 168_800);
  assert.equal(starved.faithfulSchedulableAt, 10_000);
  assert.equal(starved.recommendedSchedulableAt, 2_000);

  assert.equal(report.summary.expiredBackoffs, 11);
  assert.equal(report.summary.staleBackoffs, 3);
  const scaleStale = report.staleBackoffs.find(
    (record) => record.podId === 'web-scale' && record.index === 4,
  );
  assert.equal(scaleStale.backoffUntil, 150_000);
  assert.equal(scaleStale.resolvedAt, 100_000);
  assert.equal(scaleStale.overrunMs, 50_000);

  assert.deepEqual(
    report.podRecoveryOrder.map((entry) => entry.podId),
    ['web-dup', 'web-pvc', 'web-scale', 'web-cache'],
  );
  assert.equal(report.podRecoveryOrder[3].recoveryAt, null);
  assert.equal(report.podRecoveryOrder[3].blockingReason, 'Insufficient memory');

  const actions = report.recoveryOrder.map((step) => step.action);
  assert.deepEqual(actions, [
    'deduplicate-event-stream',
    'suppress-duplicate-wake-refresh',
    'invalidate-error-cache',
    'reset-stale-backoff',
    'release-pvc-waiting-pod',
    'reset-stale-backoff',
    'flush-backoffq-to-active',
    'schedule-in-recovery-order',
    'expand-capacity-or-fix-constraint',
  ]);

  const scheduleStep = report.recoveryOrder.find((step) => step.action === 'schedule-in-recovery-order');
  assert.deepEqual(scheduleStep.order, ['web-dup', 'web-pvc', 'web-scale']);
  assert.equal(report.summary.cacheHits, 5);
  assert.equal(report.summary.cacheMisses, 4);
  assert.equal(report.reasonMismatches.length, 0);
});

test('CLI 读取示例 JSON 并输出可解析的报告（不发起网络连接）', () => {
  const result = spawnSync(process.execPath, [cliPath, '--input', examplePath], {
    cwd: repoRoot,
    encoding: 'utf8',
  });
  assert.equal(result.status, 0, result.stderr);
  const report = JSON.parse(result.stdout);
  assert.equal(report.ok, true);
  assert.equal(report.starvedPods[0].podId, 'web-dup');
  assert.ok(Array.isArray(report.expiredBackoffs));
  assert.ok(Array.isArray(report.recoveryOrder));
});

test('CLI --help 声明本工具不连接调度器', () => {
  const result = spawnSync(process.execPath, [cliPath, '--help'], { cwd: repoRoot, encoding: 'utf8' });
  assert.equal(result.status, 0);
  assert.match(result.stdout, /不连接调度器/);
});

test('CLI 对不存在的输入返回非零退出码并给出错误信息', () => {
  const result = spawnSync(process.execPath, [cliPath, '--input', path.join(repoRoot, 'examples', 'missing.json')], {
    cwd: repoRoot,
    encoding: 'utf8',
  });
  assert.notEqual(result.status, 0);
  assert.match(result.stderr, /queue-backoff-validator:/);
});
