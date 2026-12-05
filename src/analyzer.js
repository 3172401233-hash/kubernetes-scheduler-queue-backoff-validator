// 离线分析：把引擎时间线汇总为验证报告。
// 三个核心输出：expiredBackoffs（过期/失效 backoff）、
// starvedPods（重复事件风暴或重排死循环导致的饥饿 Pod）、
// recoveryOrder（有序恢复动作 + Pod 恢复顺序）。

function plainGroup(group) {
  return {
    identity: group.identity,
    kind: group.kind,
    key: group.key ?? null,
    representativeId: group.representativeId,
    eventType: group.representative.type ?? 'event',
    duplicateCount: group.duplicateCount,
    firstAt: group.firstAt,
    lastAt: group.lastAt,
    spanMs: group.spanMs,
    maxGapMs: group.maxGapMs,
    minGapMs: group.minGapMs,
    timestamps: group.members.map((member) => ({ id: member.id, at: member.at })),
  };
}

function backoffStatus(record) {
  if (record.staleBlocking) {
    return 'stale-blocking';
  }
  if (record.expired) {
    return 'expired';
  }
  return 'active-backoff';
}

export function buildPodRecoveryOrder(sim) {
  const { pods, board, now } = sim;
  const entries = pods.map((runtime) => {
    const fitNow = board.canFit(runtime.pod, now);
    return {
      podId: runtime.pod.id,
      name: runtime.pod.name ?? runtime.pod.id,
      namespace: runtime.pod.namespace ?? 'default',
      priority: runtime.pod.priority ?? 0,
      requests: runtime.pod.requests ?? null,
      observedScheduledAt: runtime.scheduledAt,
      recoveryAt: runtime.recoveryAt,
      nextEligibleAt: runtime.nextEligibleAt,
      lastReason: runtime.lastReason,
      blockingReason: runtime.scheduledAt === null && runtime.recoveryAt === null
        ? (fitNow.reason ?? runtime.lastReason ?? 'unschedulable')
        : null,
    };
  });
  entries.sort((a, b) => {
    const aTime = a.recoveryAt ?? Number.POSITIVE_INFINITY;
    const bTime = b.recoveryAt ?? Number.POSITIVE_INFINITY;
    if (aTime !== bTime) {
      return aTime - bTime;
    }
    if (b.priority !== a.priority) {
      return b.priority - a.priority;
    }
    return a.podId.localeCompare(b.podId);
  });
  return entries;
}

export function buildRecoveryOrder(report, sim) {
  const steps = [];
  const add = (action, payload = {}) => {
    steps.push({ order: steps.length + 1, action, ...payload });
  };

  const duplicateGroups = report.duplicateEvents.groups;
  if (duplicateGroups.length > 0) {
    add('deduplicate-event-stream', {
      severity: 'critical',
      reason: '重复投递的节点/PVC 事件必须按身份去重，只让首个事件触发唤醒扫描',
      duplicateGroupCount: duplicateGroups.length,
      duplicateEventCount: report.duplicateEvents.duplicateCount,
      groups: duplicateGroups.map((group) => ({
        key: group.key ?? group.identity,
        kind: group.kind,
        eventType: group.eventType,
        duplicateCount: group.duplicateCount,
        jitterSpanMs: group.spanMs,
      })),
    });
  }

  for (const starved of report.starvedPods.filter((pod) => pod.kind === 'duplicate-event-requeue-storm')) {
    add('suppress-duplicate-wake-refresh', {
      severity: 'critical',
      target: starved.podId,
      reason: '重复唤醒不得重新武装 backoff，已在 backoffQ/activeQ 中的 Pod 不得重复入队',
      duplicateEventCount: starved.duplicateEventCount,
      preemptedBackoffWindows: starved.preemptedBackoffWindows,
      naiveSchedulableAt: starved.projectedSchedulableAt,
      dedupedSchedulableAt: starved.faithfulSchedulableAt,
    });
  }

  const invalidationKeys = [...new Set(sim.cacheInvalidations.flatMap((item) => item.keys))];
  if (invalidationKeys.length > 0 || report.errorCache.stats.invalidations > 0) {
    add('invalidate-error-cache', {
      severity: 'high',
      reason: '资源扩容或 PVC 绑定后，清除按 pod+reason 缓存的旧 unschedulable 错误',
      keys: invalidationKeys,
      invalidationRecords: sim.cacheInvalidations,
    });
  }

  const resetTargets = report.pods
    .map((pod) => {
      const lastSegment = pod.segments[pod.segments.length - 1];
      return lastSegment && lastSegment.staleBlocking ? { pod, lastSegment } : null;
    })
    .filter(Boolean)
    .sort((a, b) => (a.lastSegment.resolvedAt ?? Number.POSITIVE_INFINITY)
      - (b.lastSegment.resolvedAt ?? Number.POSITIVE_INFINITY));

  for (const { pod, lastSegment } of resetTargets) {
    const action = lastSegment.reasonKind === 'pvc' ? 'release-pvc-waiting-pod' : 'reset-stale-backoff';
    add(action, {
      severity: 'high',
      target: pod.id,
      reason: `导致退避的原因「${lastSegment.reason}」已于 ${lastSegment.resolvedAt} 解除，但旧 backoff 仍持续到 ${lastSegment.backoffUntil}`,
      reasonKind: lastSegment.reasonKind,
      enqueuedAt: lastSegment.enqueuedAt,
      conditionReadyAt: lastSegment.resolvedAt,
      backoffUntil: lastSegment.backoffUntil,
      overrunMs: lastSegment.overrunMs,
      savedMs: lastSegment.overrunMs,
      recommendedSchedulableAt: lastSegment.resolvedAt,
      faithfulSchedulableAt: lastSegment.backoffUntil,
    });
  }

  const dueRecords = report.expiredBackoffs
    .filter((record) => record.backoffUntil <= report.horizonMs)
    .sort((a, b) => a.backoffUntil - b.backoffUntil || a.podId.localeCompare(b.podId));
  if (dueRecords.length > 0) {
    add('flush-backoffq-to-active', {
      severity: 'medium',
      reason: 'backoff 到期的记录按截止时间升序从 backoffQ 刷入 activeQ',
      deadlineOrder: dueRecords.map((record) => ({
        pod: record.podId,
        attempt: record.index,
        backoffUntil: record.backoffUntil,
      })),
    });
  }

  const recoverableOrder = report.podRecoveryOrder
    .filter((entry) => entry.recoveryAt !== null)
    .map((entry) => entry.podId);
  if (recoverableOrder.length > 0) {
    add('schedule-in-recovery-order', {
      severity: 'medium',
      reason: '按建议恢复时间、优先级与 Pod 名排序发起重试',
      order: recoverableOrder,
    });
  }

  for (const blocked of report.podRecoveryOrder.filter((entry) => entry.recoveryAt === null)) {
    add('expand-capacity-or-fix-constraint', {
      severity: 'high',
      target: blocked.podId,
      reason: `当前集群状态下仍不可调度：${blocked.blockingReason ?? blocked.lastReason ?? 'unschedulable'}`,
      nextRetryAt: blocked.nextEligibleAt,
      requests: blocked.requests,
    });
  }

  return steps;
}

export function analyzeSimulation(sim) {
  const { now, policy, dedupe, cache, cacheTraces, cacheInvalidations, eventWakes, reasonMismatches } = sim;

  const pods = sim.pods.map((runtime) => ({
    id: runtime.pod.id,
    name: runtime.pod.name ?? runtime.pod.id,
    namespace: runtime.pod.namespace ?? 'default',
    priority: runtime.pod.priority ?? 0,
    requests: runtime.pod.requests ?? null,
    pvc: runtime.pod.pvc ?? null,
    queue: runtime.queue,
    attempts: runtime.attempts,
    scheduledAt: runtime.scheduledAt,
    lastReason: runtime.lastReason,
    enqueues: runtime.enqueues,
    segments: runtime.segments,
    nextEligibleAt: runtime.nextEligibleAt,
    recoveryAt: runtime.recoveryAt,
  }));

  const expiredBackoffs = sim.records
    .filter((record) => record.backoffUntil <= now)
    .map((record) => ({ ...record, status: backoffStatus(record) }));

  const staleBackoffs = sim.records
    .filter((record) => record.staleBlocking)
    .map((record) => ({ ...record, status: 'stale-blocking' }));

  const duplicateGroups = dedupe.groups.filter((group) => group.duplicateCount > 0).map(plainGroup);
  const starvedPods = [...sim.stormFindings, ...sim.genericStarvation]
    .sort((a, b) => (b.waitingMs ?? 0) - (a.waitingMs ?? 0) || a.podId.localeCompare(b.podId));

  const podRecoveryOrder = buildPodRecoveryOrder(sim);

  const report = {
    schema: 'kubernetes-scheduler-queue-backoff-validator/report@1',
    ok: true,
    horizonMs: now,
    backoff: policy,
    summary: {
      pods: pods.length,
      observedScheduled: pods.filter((pod) => pod.scheduledAt !== null).length,
      recoverable: podRecoveryOrder.filter((entry) => entry.recoveryAt !== null).length,
      blocked: podRecoveryOrder.filter((entry) => entry.recoveryAt === null).length,
      backoffRecords: sim.records.length,
      expiredBackoffs: expiredBackoffs.length,
      staleBackoffs: staleBackoffs.length,
      duplicateGroups: duplicateGroups.length,
      duplicateEvents: dedupe.duplicateCount,
      starvedPods: starvedPods.length,
      cacheHits: cache.stats.hits,
      cacheMisses: cache.stats.misses,
      cacheRefreshes: cache.stats.refreshes,
      cacheInvalidations: cache.stats.invalidations,
    },
    pods,
    backoffRecords: sim.records,
    expiredBackoffs,
    staleBackoffs,
    duplicateEvents: {
      duplicateCount: dedupe.duplicateCount,
      windowMs: dedupe.windowMs,
      groups: duplicateGroups,
    },
    starvedPods,
    podRecoveryOrder,
    eventWakes,
    errorCache: {
      ttlMs: cache.defaultTtlMs,
      stats: { ...cache.stats },
      traces: cacheTraces,
      invalidations: cacheInvalidations,
      entries: cache.snapshot(now),
    },
    reasonMismatches,
    recoveryOrder: [],
  };

  report.recoveryOrder = buildRecoveryOrder(report, sim);
  return report;
}
