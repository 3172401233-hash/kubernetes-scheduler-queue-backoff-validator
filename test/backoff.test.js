import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  backoffDuration,
  backoffDeadline,
  backoffSequence,
  normalizeBackoff,
  DEFAULT_BACKOFF_BASE_MS,
  DEFAULT_BACKOFF_MAX_MS,
} from '../src/backoff.js';

test('attempts=0 不产生退避（与上游 Attempts==0 一致）', () => {
  assert.equal(backoffDuration(0), 0);
  assert.equal(backoffDuration(undefined), 0);
});

test('默认退避按 10s 基数指数增长并在 300s 封顶', () => {
  assert.deepEqual(
    backoffSequence(6).map((entry) => entry.backoffMs),
    [10_000, 20_000, 40_000, 80_000, 160_000, 300_000],
  );
  assert.equal(backoffDuration(6), DEFAULT_BACKOFF_MAX_MS);
  assert.equal(backoffDuration(100), DEFAULT_BACKOFF_MAX_MS);
  assert.equal(DEFAULT_BACKOFF_BASE_MS, 10_000);
});

test('自定义 base/max/factor 生效且 max 不小于 base', () => {
  const policy = { baseMs: 1_000, maxMs: 10_000, factor: 3 };
  assert.deepEqual(
    backoffSequence(4, policy).map((entry) => entry.backoffMs),
    [1_000, 3_000, 9_000, 10_000],
  );
  const normalized = normalizeBackoff({ baseMs: -5, maxMs: 100 });
  assert.equal(normalized.baseMs, DEFAULT_BACKOFF_BASE_MS);
  assert.equal(normalized.maxMs, DEFAULT_BACKOFF_BASE_MS);
  const clamped = normalizeBackoff({ baseMs: 1_000, maxMs: 100 });
  assert.equal(clamped.maxMs, 1_000);
  assert.equal(normalizeBackoff({}).maxMs, DEFAULT_BACKOFF_MAX_MS);
});

test('backoffDeadline 锚定入队时间，结果确定可复现', () => {
  assert.equal(backoffDeadline(70_000, 4), 150_000);
  assert.equal(backoffDeadline(0, 1, { baseMs: 5_000 }), 5_000);
  const first = backoffDuration(5);
  const second = backoffDuration(5);
  assert.equal(first, second);
});
