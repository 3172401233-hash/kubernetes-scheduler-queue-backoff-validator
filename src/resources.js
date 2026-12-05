// 极简资源看板：根据初始节点、节点事件（扩容/加入/就绪/移除）和已调度分配，
// 重放任意时刻的节点容量与空闲资源，并判断 Pod 是否可容纳、PVC 是否就绪。
// 仅做离线判定，不与任何真实 API Server / 调度器通信。

import { parseTime } from './events.js';

function normalizeCapacity(capacity = {}) {
  return {
    cpu: Number(capacity.cpu ?? capacity.cpuMillis ?? 0) || 0,
    memory: Number(capacity.memory ?? capacity.memoryGi ?? 0) || 0,
  };
}

function normalizeUsed(used = {}) {
  return {
    cpu: Number(used.cpu ?? 0) || 0,
    memory: Number(used.memory ?? 0) || 0,
  };
}

export function reasonKind(reason, catalog = null) {
  if (catalog && typeof catalog === 'object') {
    const mapped = catalog[String(reason)];
    if (typeof mapped === 'string') {
      return mapped;
    }
    if (mapped && typeof mapped === 'object' && mapped.kind) {
      return mapped.kind;
    }
  }
  const text = String(reason ?? '').toLowerCase();
  if (text.includes('pvc') || text.includes('persistentvolume') || text.includes('volume')) {
    return 'pvc';
  }
  if (text.includes('memory') || text.includes('mem')) {
    return 'memory';
  }
  if (text.includes('cpu')) {
    return 'cpu';
  }
  if (text.includes('notready') || text.includes('node')) {
    return 'node-ready';
  }
  if (text.includes('affinity') || text.includes('taint') || text.includes('gate')) {
    return 'affinity';
  }
  return 'other';
}

export class ResourceBoard {
  constructor(nodes = []) {
    this.baseNodes = (nodes ?? []).map((node) => ({
      name: String(node.name),
      ready: node.ready !== false,
      capacity: normalizeCapacity(node.capacity),
      used: normalizeUsed(node.used),
      taints: Array.isArray(node.taints) ? node.taints : [],
      labels: { ...(node.labels ?? {}) },
    }));
    this.events = [];
    this.allocations = [];
  }

  addEvent(event) {
    this.events.push({ ...event, at: parseTime(event.at) });
    return this;
  }

  addAllocation(allocation) {
    this.allocations.push({
      podId: allocation.podId,
      node: allocation.node,
      at: parseTime(allocation.at),
      requests: normalizeCapacity(allocation.requests),
    });
    return this;
  }

  // PVC 绑定完成时间；静态 bound:true 视为 t=0 已就绪。
  pvcBoundAt(pvcName, pod) {
    if (pod?.pvc?.bound === true) {
      return 0;
    }
    const bindEvent = [...this.events]
      .filter((event) => typeof event.type === 'string' && event.type.startsWith('pvc')
        && event.pvc === pvcName && event.bound !== false)
      .sort((a, b) => a.at - b.at)[0];
    return bindEvent ? bindEvent.at : null;
  }

  isPvcReady(pod, at) {
    if (!pod.pvc) {
      return true;
    }
    const boundAt = this.pvcBoundAt(pod.pvc.name, pod);
    return boundAt !== null && boundAt <= at;
  }

  // Pod 的节点约束：requiredNode 精确指定，或 nodeSelector 标签匹配
  // （隐式支持 name / kubernetes.io/hostname 等于节点名）。
  nodeMatchesPod(pod, state) {
    if (pod.requiredNode && pod.requiredNode !== state.name) {
      return false;
    }
    if (pod.nodeSelector && typeof pod.nodeSelector === 'object') {
      const labels = {
        name: state.name,
        'kubernetes.io/hostname': state.name,
        ...(state.labels ?? {}),
      };
      for (const [key, value] of Object.entries(pod.nodeSelector)) {
        if (labels[key] !== value) {
          return false;
        }
      }
    }
    return true;
  }

  // 重放 t 时刻的节点状态（事件与分配都按时间叠加）。
  stateAt(t) {
    const states = new Map();
    for (const node of this.baseNodes) {
      states.set(node.name, {
        name: node.name,
        ready: node.ready,
        removed: false,
        capacity: { ...node.capacity },
        used: { ...node.used },
        taints: [...node.taints],
        labels: { ...node.labels },
      });
    }

    for (const event of [...this.events].sort((a, b) => a.at - b.at)) {
      if (event.at > t) {
        continue;
      }
      // 资源看板只重放节点事件；PVC 绑定由 pvcBoundAt 单独处理。
      if (typeof event.type !== 'string' || !event.type.startsWith('node')) {
        continue;
      }
      const eventNode = event.node ?? event.name;
      if (!eventNode) {
        continue;
      }
      if (event.type === 'node-add') {
        const capacity = normalizeCapacity(event.capacity ?? event.node?.capacity);
        states.set(eventNode, {
          name: eventNode,
          ready: event.ready !== false,
          removed: false,
          capacity,
          used: normalizeUsed(event.used),
          taints: Array.isArray(event.taints) ? event.taints : [],
          labels: { ...(event.labels ?? event.node?.labels ?? {}) },
        });
        continue;
      }
      const state = states.get(eventNode) ?? {
        name: eventNode, ready: true, removed: false,
        capacity: { cpu: 0, memory: 0 }, used: { cpu: 0, memory: 0 }, taints: [], labels: {},
      };
      if (event.type === 'node-remove') {
        state.removed = true;
        state.ready = false;
      } else {
        if (event.capacity) {
          const capacity = normalizeCapacity(event.capacity);
          state.capacity.cpu = capacity.cpu || state.capacity.cpu;
          state.capacity.memory = capacity.memory || state.capacity.memory;
        }
        if (event.delta) {
          state.capacity.cpu += Number(event.delta.cpu ?? 0) || 0;
          state.capacity.memory += Number(event.delta.memory ?? 0) || 0;
        }
        if (typeof event.ready === 'boolean') {
          state.ready = event.ready;
        }
        if (Array.isArray(event.taints)) {
          state.taints = [...event.taints];
        }
        if (event.labels) {
          state.labels = { ...state.labels, ...event.labels };
        }
      }
      states.set(eventNode, state);
    }

    for (const allocation of this.allocations) {
      if (allocation.at > t) {
        continue;
      }
      const state = states.get(allocation.node);
      if (state) {
        state.used.cpu += allocation.requests.cpu;
        state.used.memory += allocation.requests.memory;
      }
    }

    return states;
  }

  // 返回 { ok, reason, node }。reason 与调度器常见 unschedulable reason 对齐。
  canFit(pod, at) {
    if (pod.pvc && !this.isPvcReady(pod, at)) {
      return { ok: false, reason: 'PVCNotBound' };
    }
    const requests = normalizeCapacity(pod.requests);
    const states = this.stateAt(at);
    let selectorMatched = 0;
    let hasReadyNode = false;
    let cpuShortage = false;
    let memoryShortage = false;

    for (const state of states.values()) {
      if (!this.nodeMatchesPod(pod, state)) {
        continue;
      }
      selectorMatched += 1;
      if (state.removed || !state.ready) {
        continue;
      }
      hasReadyNode = true;
      const freeCpu = state.capacity.cpu - state.used.cpu;
      const freeMemory = state.capacity.memory - state.used.memory;
      const cpuFits = freeCpu >= requests.cpu;
      const memoryFits = freeMemory >= requests.memory;
      if (cpuFits && memoryFits) {
        return { ok: true, reason: null, node: state.name };
      }
      cpuShortage = cpuShortage || !cpuFits;
      memoryShortage = memoryShortage || !memoryFits;
    }

    if (selectorMatched === 0) {
      return { ok: false, reason: 'NodeAffinity' };
    }
    if (!hasReadyNode) {
      return { ok: false, reason: 'NodeNotReady' };
    }
    if (cpuShortage && !memoryShortage) {
      return { ok: false, reason: 'Insufficient cpu' };
    }
    if (memoryShortage && !cpuShortage) {
      return { ok: false, reason: 'Insufficient memory' };
    }
    return { ok: false, reason: 'Insufficient resources' };
  }

  // 首次让 Pod 变得可调度的时间（检查 fromAt 本身与之后的事件时刻）。
  findResolvedAt(pod, fromAt, eventTimes = []) {
    const candidates = [...new Set([fromAt, ...eventTimes.filter((time) => time >= fromAt)])]
      .sort((a, b) => a - b);
    for (const at of candidates) {
      if (this.canFit(pod, at).ok) {
        return at;
      }
    }
    return null;
  }

  // 首次适配（first-fit）并登记分配；已指定 node 时校验该节点。
  allocate(pod, at, preferredNode = null) {
    const requests = normalizeCapacity(pod.requests);
    const states = this.stateAt(at);
    const candidates = (preferredNode ? [states.get(preferredNode)].filter(Boolean) : [...states.values()])
      .filter((state) => this.nodeMatchesPod(pod, state));
    for (const state of candidates) {
      if (state.removed || !state.ready) {
        continue;
      }
      const freeCpu = state.capacity.cpu - state.used.cpu;
      const freeMemory = state.capacity.memory - state.used.memory;
      if (freeCpu >= requests.cpu && freeMemory >= requests.memory) {
        this.addAllocation({ podId: pod.id, node: state.name, at, requests });
        return { ok: true, node: state.name };
      }
    }
    return { ok: false, reason: this.canFit(pod, at).reason };
  }
}
