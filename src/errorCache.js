// 未调度原因错误缓存：按 pod+reason 缓存最近一次失败原因，
// 重复且未过期的相同错误记为命中；TTL 过期后重新缓存；
// 资源/PVC 等解析事件到达时主动失效，避免旧错误继续误导判定。

export function errorCacheKey(podId, reason) {
  return `${podId}::${String(reason ?? '')}`;
}

export class ErrorCache {
  constructor(options = {}) {
    this.defaultTtlMs = Number.isFinite(options.ttlMs) ? options.ttlMs : 30_000;
    this.entries = new Map();
    this.stats = { misses: 0, hits: 0, refreshes: 0, invalidations: 0 };
  }

  seed(entry, at = 0) {
    const key = entry.key ?? errorCacheKey(entry.pod, entry.reason);
    const cachedAt = entry.cachedAt ?? at;
    const ttlMs = entry.ttlMs ?? this.defaultTtlMs;
    this.entries.set(key, {
      key,
      pod: entry.pod,
      reason: entry.reason,
      detail: entry.detail ?? null,
      firstAt: cachedAt,
      lastAt: cachedAt,
      expiresAt: cachedAt + ttlMs,
      ttlMs,
      count: entry.hits ? entry.hits + 1 : 1,
      hits: entry.hits ?? 0,
      seeded: true,
    });
    return this;
  }

  get(key, at) {
    const entry = this.entries.get(key);
    if (!entry) {
      return null;
    }
    if (at >= entry.expiresAt) {
      return null;
    }
    return entry;
  }

  // 记录一次失败原因；返回 { hit, key, entry }。
  record(podId, reason, options = {}) {
    const at = options.at ?? 0;
    const ttlMs = options.ttlMs ?? this.defaultTtlMs;
    const key = options.key ?? errorCacheKey(podId, reason);
    const existing = this.get(key, at);

    if (existing) {
      existing.lastAt = at;
      existing.count += 1;
      existing.hits += 1;
      this.stats.hits += 1;
      return { hit: true, key, entry: existing };
    }

    if (this.entries.has(key)) {
      this.stats.refreshes += 1;
    } else {
      this.stats.misses += 1;
    }
    const entry = {
      key,
      pod: podId,
      reason,
      detail: options.detail ?? null,
      firstAt: at,
      lastAt: at,
      expiresAt: at + ttlMs,
      ttlMs,
      count: 1,
      hits: 0,
      seeded: false,
    };
    this.entries.set(key, entry);
    return { hit: false, key, entry };
  }

  invalidate(predicate) {
    const removed = [];
    for (const [key, entry] of this.entries) {
      if (typeof predicate === 'function' ? predicate(entry) : key === predicate) {
        this.entries.delete(key);
        removed.push(key);
      }
    }
    this.stats.invalidations += removed.length;
    return removed;
  }

  invalidatePod(podId) {
    return this.invalidate((entry) => entry.pod === podId);
  }

  snapshot(at) {
    return [...this.entries.values()].map((entry) => ({
      key: entry.key,
      pod: entry.pod,
      reason: entry.reason,
      firstAt: entry.firstAt,
      lastAt: entry.lastAt,
      expiresAt: entry.expiresAt,
      ttlMs: entry.ttlMs,
      count: entry.count,
      hits: entry.hits,
      fresh: at < entry.expiresAt,
    }));
  }
}
