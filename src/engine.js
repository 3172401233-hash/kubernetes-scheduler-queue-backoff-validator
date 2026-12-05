// 调度队列退避验证引擎：把输入的 Pod、queue 快照、unschedulable reason、
// backoff 配置、节点/PVC 事件与重试记录合并成一条确定性时间线，
// 计算每次入队时间、backoff 截止时间与可调度时间。
//
// 模型简化自 kube-scheduler PriorityQueue（activeQ / backoffQ / unschedulableQ）：
// - 调度失败 -> 记录一次重试，attempts+1，按指数退避设置 backoffUntil；
// - 节点/PVC 事件触发唤醒扫描：仍在退避中则进 backoffQ，否则进 activeQ；
// - 事件唤醒不改变 attempts、不缩短既有 backoff（旧 backoff 仍会阻止调度）；
// - 重复事件先去重，只有唯一事件生成规范唤醒；原始重复流另做风暴投影以检测饥饿。

import { normalizeBackoff, backoffDuration } from './backoff.js';
import { dedupeEvents, eventAffectsPod, parseTime, eventIdentityKey } from './events.js';
import { ResourceBoard, reasonKind } from './resources.js';
import { ErrorCache } from './errorCache.js';

export const QueueName = Object.freeze({
  ACTIVE: 'activeQ',
  BACKOFF: 'backoffQ',
  UNSCHEDULABLE: 'unschedulableQ',
  SCHEDULED: 'scheduled',
});

function deriveHorizon(input) {
  const times = [];
  for (const retry of input.retries ?? []) {
    times.push(parseTime(retry.at));
  }
  for (const event of input.events ?? []) {
    times.push(parseTime(event.at));
  }
  for (const entry of input.queue?.entries ?? []) {
    times.push(parseTime(entry.enqueuedAt ?? entry.at ?? 0));
  }
  return times.length ? Math.max(...times) : 0;
}

function normalizeStarvation(config = {}) {
  return {
    minDuplicateRequeues: Number.isInteger(config.minDuplicateRequeues) ? config.minDuplicateRequeues : 3,
    maxEnqueues: Number.isInteger(config.maxEnqueues) ? config.maxEnqueues : 12,
    minWaitMs: Number.isFinite(config.minWaitMs) ? config.minWaitMs : 60_000,
  };
}

// 缺陷路径投影：把每一份（含重复的）事件都当作一次重新入队，
// 并以事件时间重新武装 backoff 窗口。用于复现“重复事件把可调度时间无限推后”。
export function projectNaiveEventRefresh(runtime, members, policy) {
  const ordered = [...members].sort((a, b) => a.at - b.at || String(a.id).localeCompare(String(b.id)));
  let outstandingUntil = runtime.segments.length
    ? runtime.segments[runtime.segments.length - 1].backoffUntil
    : (runtime.backoffUntil ?? 0);
  let preemptedWindows = 0;
  const refreshes = [];

  for (const event of ordered) {
    const attemptsAtEvent = runtime.attemptsLog
      .filter((log) => log.outcome === 'unschedulable' && log.at <= event.at)
      .reduce((max, log) => Math.max(max, log.attempt ?? 0), 0) || runtime.attempts || 1;
    const duration = backoffDuration(attemptsAtEvent, policy);
    const until = event.at + duration;
    const preempted = event.at < outstandingUntil;
    if (preempted) {
      preemptedWindows += 1;
    }
    refreshes.push({
      at: event.at,
      eventId: event.id,
      backoffMs: duration,
      until,
      preempted,
    });
    outstandingUntil = until;
  }

  return {
    refreshes,
    preemptedWindows,
    rawRequeueCount: ordered.length,
    lastAt: ordered.length ? ordered[ordered.length - 1].at : 0,
    projectedSchedulableAt: outstandingUntil,
  };
}

export function runSimulation(input = {}) {
  if (!input || typeof input !== 'object') {
    throw new Error('scenario input must be an object');
  }
  const now = Number.isFinite(input.now) ? input.now : deriveHorizon(input);
  const policy = normalizeBackoff(input.backoff);
  const starvation = normalizeStarvation(input.starvation);
  const dedupe = dedupeEvents(input.events ?? [], input.dedupe ?? {});

  const board = new ResourceBoard(input.nodes ?? []);
  for (const event of input.events ?? []) {
    board.addEvent(event);
  }

  const cacheTtlMs = input.errorCache?.ttlMs ?? 30_000;
  const cache = new ErrorCache({ ttlMs: cacheTtlMs });
  for (const seed of input.errorCache?.entries ?? []) {
    cache.seed(seed, seed.cachedAt ?? 0);
  }

  // 可选的 unschedulable reason 目录：{ reason: { kind } } 或 { reason: 'kind' }，
  // 用于覆盖内置的 reason -> 类别推断。
  const reasonCatalog = {};
  for (const item of input.reasons ?? []) {
    if (typeof item === 'string') {
      reasonCatalog[item] = null;
    } else if (item && item.reason) {
      reasonCatalog[item.reason] = item.kind ? { kind: item.kind } : null;
    }
  }

  const podDefinitions = new Map((input.pods ?? []).map((pod) => [pod.id, pod]));
  const runtimes = new Map();
  for (const pod of input.pods ?? []) {
    runtimes.set(pod.id, {
      pod,
      attempts: pod.initial?.attempts ?? 0,
      backoffUntil: pod.initial?.backoffUntil ?? null,
      queue: pod.initial?.queue ?? QueueName.UNSCHEDULABLE,
      lastReason: pod.initial?.reason ?? null,
      lastReasonNode: pod.initial?.node ?? null,
      scheduledAt: null,
      enqueues: [],
      segments: [],
      attemptsLog: [],
    });
  }

  const cacheTraces = [];
  const cacheInvalidations = [];
  const eventWakes = [];
  const reasonMismatches = [];

  const addEnqueue = (runtime, record) => {
    runtime.enqueues.push({ seq: runtime.enqueues.length + 1, ...record });
  };

  const replayItems = [];
  for (const entry of input.queue?.entries ?? []) {
    replayItems.push({ kind: 'seed', rank: 0, at: parseTime(entry.enqueuedAt ?? entry.at ?? 0), entry });
  }
  for (const retry of input.retries ?? []) {
    replayItems.push({ kind: 'retry', rank: 2, at: parseTime(retry.at), retry });
  }
  for (const event of input.events ?? []) {
    replayItems.push({ kind: 'event', rank: 1, at: parseTime(event.at), event });
  }
  replayItems.sort((a, b) => a.at - b.at || a.rank - b.rank);

  const runtimeFor = (podId) => {
    const runtime = runtimes.get(podId);
    if (!runtime) {
      throw new Error(`reference to unknown pod "${podId}" (declare it in input.pods)`);
    }
    return runtime;
  };

  for (const item of replayItems) {
    if (item.kind === 'seed') {
      const entry = item.entry;
      const runtime = runtimeFor(entry.pod);
      if (Number.isInteger(entry.attempts)) {
        runtime.attempts = entry.attempts;
      }
      if (entry.backoffUntil !== undefined) {
        runtime.backoffUntil = entry.backoffUntil;
      }
      if (entry.queue) {
        runtime.queue = entry.queue;
      }
      addEnqueue(runtime, {
        at: item.at,
        trigger: 'queue-snapshot',
        queue: runtime.queue,
        attempt: runtime.attempts,
        reason: runtime.lastReason,
        backoffMs: 0,
        availableAt: entry.backoffUntil ?? item.at,
      });
      continue;
    }

    if (item.kind === 'event') {
      const event = item.event;
      const unique = dedupe.uniqueIds.has(event.id);
      for (const runtime of runtimes.values()) {
        if (runtime.scheduledAt !== null) {
          continue;
        }
        const affects = eventAffectsPod(event, runtime.pod, runtime.lastReason, runtime.lastReasonNode);
        if (!affects) {
          continue;
        }

        if (runtime.lastReason && board.canFit(runtime.pod, item.at).ok) {
          const removed = cache.invalidate((entry) => entry.pod === runtime.pod.id && entry.reason === runtime.lastReason);
          if (removed.length) {
            cacheInvalidations.push({ at: item.at, pod: runtime.pod.id, reason: runtime.lastReason, keys: removed });
          }
        }

        if (!unique) {
          continue;
        }

        const backing = runtime.backoffUntil !== null && runtime.backoffUntil > item.at;
        const availableAt = backing ? runtime.backoffUntil : item.at;
        runtime.queue = backing ? QueueName.BACKOFF : QueueName.ACTIVE;
        const wake = {
          podId: runtime.pod.id,
          at: item.at,
          eventId: event.id,
          type: event.type ?? 'event',
          dedupKey: eventIdentityKey(event),
          queue: runtime.queue,
          attempt: runtime.attempts,
          backoffMs: backing ? backoffDuration(runtime.attempts, policy) : 0,
          backoffUntil: runtime.backoffUntil,
          availableAt,
        };
        eventWakes.push(wake);
        addEnqueue(runtime, {
          at: item.at,
          trigger: typeof event.type === 'string' && event.type.startsWith('pvc') ? 'pvc-event' : 'node-event',
          eventId: event.id,
          dedupKey: wake.dedupKey,
          queue: runtime.queue,
          attempt: runtime.attempts,
          reason: runtime.lastReason,
          backoffMs: wake.backoffMs,
          availableAt,
        });
      }
      continue;
    }

    const retry = item.retry;
    const runtime = runtimeFor(retry.pod);
    const at = item.at;

    if (retry.result === 'scheduled') {
      const allocation = board.allocate(runtime.pod, at, retry.node ?? null);
      runtime.scheduledAt = at;
      runtime.queue = QueueName.SCHEDULED;
      runtime.attemptsLog.push({
        at,
        outcome: 'scheduled',
        attempt: Number.isInteger(retry.attempts) ? retry.attempts : runtime.attempts + 1,
        node: allocation.node ?? retry.node ?? null,
      });
      cache.invalidatePod(runtime.pod.id);
      continue;
    }

    const reason = retry.reason ?? runtime.lastReason ?? 'Unschedulable';
    const reasonNode = retry.node ?? runtime.lastReasonNode ?? null;
    runtime.lastReason = reason;
    runtime.lastReasonNode = reasonNode;
    runtime.attempts = Number.isInteger(retry.attempts) ? retry.attempts : runtime.attempts + 1;

    const backoffMs = backoffDuration(runtime.attempts, policy);
    const backoffUntil = at + backoffMs;
    runtime.backoffUntil = backoffUntil;
    runtime.queue = QueueName.BACKOFF;

    const cached = cache.record(runtime.pod.id, reason, { at, ttlMs: cacheTtlMs });
    cacheTraces.push({
      pod: runtime.pod.id,
      at,
      reason,
      attempt: runtime.attempts,
      hit: cached.hit,
      key: cached.key,
      cacheCount: cached.entry.count,
    });

    const segment = {
      podId: runtime.pod.id,
      podName: runtime.pod.name ?? runtime.pod.id,
      index: runtime.attempts,
      enqueuedAt: at,
      reason,
      reasonKind: reasonKind(reason, reasonCatalog),
      node: reasonNode,
      backoffMs,
      backoffUntil,
      cacheHit: cached.hit,
    };
    runtime.segments.push(segment);
    runtime.attemptsLog.push({ at, outcome: 'unschedulable', reason, attempt: runtime.attempts });
    addEnqueue(runtime, {
      at,
      trigger: 'schedule-failure',
      queue: QueueName.BACKOFF,
      attempt: runtime.attempts,
      reason,
      reasonKind: segment.reasonKind,
      node: reasonNode,
      backoffMs,
      availableAt: backoffUntil,
      cacheHit: cached.hit,
    });
  }

  const uniqueEventTimes = dedupe.groups.map((group) => group.representative.at);
  const records = [];

  for (const runtime of runtimes.values()) {
    for (const segment of runtime.segments) {
      const resolvedAt = board.findResolvedAt(runtime.pod, segment.enqueuedAt, uniqueEventTimes);
      segment.resolvedAt = resolvedAt;
      segment.staleBlocking = resolvedAt !== null && resolvedAt < segment.backoffUntil;
      segment.overrunMs = segment.staleBlocking ? segment.backoffUntil - resolvedAt : 0;
      segment.hintedAvailableAt = resolvedAt;
      segment.expired = segment.backoffUntil <= now;

      const fitAtFailure = board.canFit(runtime.pod, segment.enqueuedAt);
      if (fitAtFailure.ok) {
        reasonMismatches.push({
          podId: runtime.pod.id,
          at: segment.enqueuedAt,
          recordedReason: segment.reason,
          actualReason: fitAtFailure.reason ?? null,
          fitNode: fitAtFailure.node ?? null,
        });
      }
      records.push(segment);
    }

    const lastSegment = runtime.segments[runtime.segments.length - 1] ?? null;
    runtime.nextEligibleAt = runtime.scheduledAt ?? lastSegment?.backoffUntil ?? runtime.backoffUntil ?? null;
    if (runtime.scheduledAt !== null) {
      runtime.recoveryAt = lastSegment?.staleBlocking ? lastSegment.resolvedAt : runtime.scheduledAt;
    } else if (lastSegment?.staleBlocking) {
      runtime.recoveryAt = lastSegment.resolvedAt;
    } else if (board.canFit(runtime.pod, now).ok) {
      runtime.recoveryAt = runtime.nextEligibleAt;
    } else {
      runtime.recoveryAt = null;
    }
  }

  const stormFindings = [];
  for (const group of dedupe.groups) {
    if (group.duplicateCount < 1) {
      continue;
    }
    const representative = group.representative;
    for (const runtime of runtimes.values()) {
      if (runtime.scheduledAt !== null) {
        continue;
      }
      const affects = eventAffectsPod(representative, runtime.pod, runtime.lastReason, runtime.lastReasonNode);
      if (!affects) {
        continue;
      }
      const projection = projectNaiveEventRefresh(runtime, group.members, policy);
      if (projection.preemptedWindows < starvation.minDuplicateRequeues) {
        continue;
      }
      if (projection.projectedSchedulableAt <= now) {
        continue;
      }
      stormFindings.push({
        podId: runtime.pod.id,
        podName: runtime.pod.name ?? runtime.pod.id,
        kind: 'duplicate-event-requeue-storm',
        dedupKey: group.identity,
        groupKind: group.kind,
        eventType: representative.type ?? 'event',
        eventNode: representative.node ?? null,
        duplicateEventCount: group.duplicateCount,
        rawEventCount: group.members.length,
        jitterSpanMs: group.spanMs,
        maxGapMs: group.maxGapMs,
        firstEventAt: group.firstAt,
        lastEventAt: group.lastAt,
        preemptedBackoffWindows: projection.preemptedWindows,
        lastRefreshAt: projection.lastAt,
        projectedSchedulableAt: projection.projectedSchedulableAt,
        horizonMs: now,
        faithfulSchedulableAt: runtime.nextEligibleAt,
        recommendedSchedulableAt: runtime.recoveryAt,
        waitingMs: now - (runtime.enqueues[0]?.at ?? 0),
        recommendation: 'deduplicate-events-and-do-not-refresh-backoff-on-duplicate-wakes',
      });
    }
  }

  const genericStarvation = [];
  for (const runtime of runtimes.values()) {
    if (runtime.scheduledAt !== null) {
      continue;
    }
    const firstAt = runtime.enqueues[0]?.at ?? 0;
    if (runtime.enqueues.length >= starvation.maxEnqueues && now - firstAt >= starvation.minWaitMs) {
      genericStarvation.push({
        podId: runtime.pod.id,
        podName: runtime.pod.name ?? runtime.pod.id,
        kind: 'requeue-loop',
        enqueueCount: runtime.enqueues.length,
        firstEnqueuedAt: firstAt,
        waitingMs: now - firstAt,
        horizonMs: now,
        recommendation: 'inspect-event-source-and-backoff-policy',
      });
    }
  }

  return {
    input,
    now,
    policy,
    starvation,
    dedupe,
    board,
    cache,
    cacheTraces,
    cacheInvalidations,
    eventWakes,
    reasonMismatches,
    pods: [...runtimes.values()],
    records,
    stormFindings,
    genericStarvation,
  };
}
