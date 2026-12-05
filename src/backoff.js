// 调度队列退避策略。公式与 kube-scheduler calculateBackoffDuration 一致：
// attempts 为已发生的调度失败次数，attempts=0 不退避；
// attempts=n 时退避 = min(base * factor^(n-1), max)，即 10s、20s、40s…… 封顶 max。
// 纯函数、无随机抖动，保证同一份输入每次计算结果确定。

export const DEFAULT_BACKOFF_BASE_MS = 10_000;
export const DEFAULT_BACKOFF_MAX_MS = 300_000;
export const DEFAULT_BACKOFF_FACTOR = 2;

function positiveFinite(value, fallback) {
  return typeof value === 'number' && Number.isFinite(value) && value > 0 ? value : fallback;
}

export function normalizeBackoff(options = {}) {
  const baseMs = positiveFinite(options.baseMs, DEFAULT_BACKOFF_BASE_MS);
  const maxMs = Math.max(positiveFinite(options.maxMs, DEFAULT_BACKOFF_MAX_MS), baseMs);
  const factor = typeof options.factor === 'number' && Number.isFinite(options.factor) && options.factor > 1
    ? options.factor
    : DEFAULT_BACKOFF_FACTOR;
  return { baseMs, maxMs, factor };
}

export function backoffDuration(attempts, options = {}) {
  const policy = normalizeBackoff(options);
  const count = Math.max(0, Math.floor(Number(attempts) || 0));
  if (count === 0) {
    return 0;
  }
  let duration = policy.baseMs;
  for (let index = 1; index < count; index += 1) {
    duration = Math.min(policy.maxMs, duration * policy.factor);
    if (duration >= policy.maxMs) {
      return policy.maxMs;
    }
  }
  return duration;
}

export function backoffDeadline(enqueuedAtMs, attempts, options = {}) {
  const at = typeof enqueuedAtMs === 'number' ? enqueuedAtMs : 0;
  return at + backoffDuration(attempts, options);
}

// 生成一次失败后的完整退避序列（用于测试与报告展示）。
export function backoffSequence(maxAttempts, options = {}) {
  return Array.from({ length: Math.max(0, maxAttempts) }, (_, index) => {
    const attempt = index + 1;
    return { attempt, backoffMs: backoffDuration(attempt, options) };
  });
}
