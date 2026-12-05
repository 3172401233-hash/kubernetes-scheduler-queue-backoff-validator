// 节点 / PVC 事件归一化、去重与抖动统计。
// 去重分两类：
// 1. 强身份事件（显式 key 或带 resourceVersion/rv）：同一身份的所有投递
//    （哪怕时间戳抖动很大）都视为重复，对应 informer/事件重放；
// 2. 弱身份事件（无 key、无版本）：同 type+object+reason 在 windowMs
//    滑动窗口内的重复投递合并，窗口外视为一次新的合法事件。

export function parseTime(value, fallback = 0) {
  if (typeof value === 'number' && Number.isFinite(value)) {
    return value;
  }
  if (typeof value === 'string') {
    const parsed = Date.parse(value);
    if (Number.isFinite(parsed)) {
      return parsed;
    }
  }
  return fallback;
}

export function normalizeEvent(event, index = 0) {
  if (!event || typeof event !== 'object') {
    throw new Error(`event #${index + 1} must be an object`);
  }
  return { ...event, id: event.id ?? `event-${index + 1}`, at: parseTime(event.at) };
}

export function eventIdentityKey(event) {
  if (event.key !== undefined && event.key !== null && event.key !== '') {
    return `key:${event.key}`;
  }
  const object = event.node ?? event.pvc ?? event.object ?? event.target ?? '';
  const version = event.resourceVersion ?? event.rv ?? '';
  return `composite:${event.type ?? 'event'}|${object}|${event.reason ?? ''}|${version}`;
}

export function isStrongIdentity(event) {
  return (event.key !== undefined && event.key !== null && event.key !== '')
    || event.resourceVersion !== undefined
    || event.rv !== undefined;
}

export function dedupeEvents(rawEvents, options = {}) {
  const enabled = options.enabled !== false;
  const windowMs = Number.isFinite(options.windowMs) && options.windowMs >= 0 ? options.windowMs : 1000;
  const events = (rawEvents ?? [])
    .map((event, index) => normalizeEvent(event, index))
    .sort((a, b) => a.at - b.at || String(a.id).localeCompare(String(b.id)));

  if (!enabled) {
    return {
      enabled: false,
      windowMs,
      events,
      uniqueIds: new Set(events.map((event) => event.id)),
      groups: [],
      duplicateCount: 0,
    };
  }

  const groups = [];
  const uniqueIds = new Set();
  const windowSlots = new Map();

  for (const event of events) {
    const identity = eventIdentityKey(event);
    let group;

    if (isStrongIdentity(event)) {
      group = groups.find((candidate) => candidate.kind === 'identity' && candidate.identity === identity);
      if (!group) {
        group = { kind: 'identity', identity, key: event.key ?? null, representative: event, members: [] };
        groups.push(group);
      }
    } else {
      const slot = windowSlots.get(identity);
      if (slot && event.at - slot.lastAt <= windowMs) {
        group = slot.group;
      } else {
        group = { kind: 'window', identity, key: null, representative: event, members: [] };
        groups.push(group);
        windowSlots.set(identity, { group, lastAt: event.at });
      }
    }

    group.members.push(event);
    group.lastAt = event.at;
    if (group.members.length === 1) {
      uniqueIds.add(event.id);
    }
    if (group.kind === 'window') {
      const slot = windowSlots.get(identity);
      if (slot) {
        slot.lastAt = event.at;
      } else {
        windowSlots.set(identity, { group, lastAt: event.at });
      }
    }
  }

  for (const group of groups) {
    const timestamps = group.members.map((member) => member.at);
    const gaps = timestamps.slice(1).map((at, index) => at - timestamps[index]);
    group.representativeId = group.representative.id;
    group.memberIds = group.members.map((member) => member.id);
    group.duplicateCount = group.members.length - 1;
    group.firstAt = timestamps[0];
    group.lastAt = timestamps[timestamps.length - 1];
    group.spanMs = group.lastAt - group.firstAt;
    group.maxGapMs = gaps.length ? Math.max(...gaps) : 0;
    group.minGapMs = gaps.length ? Math.min(...gaps) : 0;
    group.arrivalOffsetsMs = timestamps.map((at) => at - group.firstAt);
  }

  const duplicateCount = groups.reduce((total, group) => total + group.duplicateCount, 0);
  return { enabled: true, windowMs, events, uniqueIds, groups, duplicateCount };
}

// 判断节点/PVC 事件是否可能影响某个等待中的 Pod（对应调度器事件唤醒扫描）。
// lastReason 为 Pod 最近一次 unschedulable reason 字符串，reasonNode 为该原因关联的节点。
export function eventAffectsPod(event, pod, lastReason = null, reasonNode = null) {
  if (event.targetPods?.includes(pod.id) || event.pod === pod.id || event.podId === pod.id) {
    return true;
  }
  if (typeof event.type === 'string' && event.type.startsWith('pvc')) {
    return Boolean(pod.pvc && event.pvc === pod.pvc.name);
  }
  if (typeof event.type === 'string' && event.type.startsWith('node')) {
    if (event.node && reasonNode && event.node === reasonNode) {
      return true;
    }
    const changesCapacity = event.type === 'node-add' || event.type === 'node-scale'
      || Boolean(event.capacity) || Boolean(event.delta);
    if (changesCapacity) {
      const text = String(lastReason ?? '').toLowerCase();
      return text.includes('cpu') || text.includes('memory') || text.includes('mem') || text === '';
    }
    if (event.ready === true) {
      return String(lastReason ?? '').toLowerCase().includes('notready');
    }
    return false;
  }
  return false;
}
