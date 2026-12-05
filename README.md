# kubernetes-scheduler-queue-backoff-validator

验证调度队列退避、重试和 Pod 状态。

## 这是什么

一个**纯本地、零依赖**的 Kubernetes 调度队列退避/重试验证器（Node.js ESM）。
它把一次调度事故的输入——Pod、队列快照、unschedulable reason、backoff 配置、
节点/PVC 事件、重试次数——重放成确定性时间线，计算**每次入队时间**与
**可调度时间**，并输出：

- `expiredBackoffs`：已到期、或原因已被事件解除却仍在阻挡调度的过期 backoff；
- `starvedPods`：被重复事件反复重排（backoff 窗口被不断推后）或重排死循环
  导致的饥饿 Pod；
- `recoveryOrder`：有序恢复动作，以及按恢复时间排序的 `podRecoveryOrder`。

样例 `examples/scenario.json` 复现题目中的两类典型故障：

1. **扩容后旧 backoff 仍阻止调度**：`web-scale` 因 CPU 不足连续失败 4 次，
   退避 10s→20s→40s→80s；t=100000 节点扩容使资源就绪，但 t=70000 那次
   失败的旧 backoff 持续到 150000，Pod 仍被挡 50s，直到 150000 才重试成功。
2. **重复事件导致永久重排**：`web-dup` 等待 `node-2` Ready；t=2000 首个
   Ready 事件后，同一 `resourceVersion` 的 33 份抖动副本（2150…158800ms）
   被缺陷重排路径当作新唤醒，每次都按事件时间重新武装 10s backoff，截止时间
   一路推到 168800，超过评估时刻 160000，Pod 始终得不到调度。

样例同时覆盖 PVC 等待（`web-pvc` 在 t=25000 绑定，旧 backoff 仍挡到 30000）
与错误缓存（`web-cache` 相同 `Insufficient memory` 原因的命中、TTL 刷新与
失效）。

## 重要说明：不连接调度器

本项目是**离线模拟器 / 验证器**：

- 不连接 kube-scheduler、kube-apiserver、etcd 或任何真实集群；
- 不发起任何网络请求，不需要 kubeconfig、token 或云凭证；
- 所有输入都是本地 JSON，所有时间计算都是确定性的本地重放；
- 模型是对 `kube-scheduler` `PriorityQueue`（`activeQ` / `backoffQ` /
  `unschedulableQ`）与指数退避的简化建模，用于复现和定位队列时序问题，
  不是调度器本身，也不替代真实集群诊断。

要求 Node.js >= 24.16.0（开发与验证版本为 v24.16.0），无第三方依赖。

## 快速开始

```sh
node --test          # 运行全部测试（等价 npm test）
npm test
npm run example       # 用 examples/scenario.json 生成报告并打印到 stdout
node src/cli.js --input examples/scenario.json --output /tmp/report.json
node src/cli.js --help
```

代码调用：

```js
import { simulateScenario } from './src/index.js';

const report = simulateScenario(scenario);
console.log(report.expiredBackoffs, report.starvedPods, report.recoveryOrder);
```

## 输入格式

所有时间单位为毫秒（数值）；事件 `at` 也接受 ISO 字符串。完整可运行样例见
`examples/scenario.json`。顶层字段：

| 字段 | 说明 |
| --- | --- |
| `now` | 评估/观测截止时间（ms）；缺省取所有事件与重试记录的最大时间 |
| `backoff` | `{ baseMs=10000, maxMs=300000, factor=2 }` 指数退避策略 |
| `dedupe` | 事件去重 `{ enabled=true, windowMs=1000 }` |
| `starvation` | 饥饿阈值 `{ minDuplicateRequeues=3, maxEnqueues=12, minWaitMs=60000 }` |
| `errorCache` | `{ ttlMs=30000, entries=[...] }` 错误缓存 TTL 与可选种子 |
| `nodes` | 初始节点：`{ name, ready, labels, capacity:{cpu,memory}, used:{cpu,memory} }` |
| `pods` | Pod：`{ id, name, namespace, priority, requests:{cpu,memory}, pvc:{name,bound}, nodeSelector, requiredNode, initial }` |
| `reasons` | 可选 unschedulable reason 目录：`{ reason, kind }`，`kind` 覆盖内置分类（`cpu`/`memory`/`pvc`/`node-ready`/`affinity`/`other`） |
| `queue.entries` | 队列快照：`{ pod, queue: activeQ\|backoffQ\|unschedulableQ, enqueuedAt, attempts, backoffUntil }` |
| `events` | 节点/PVC 事件流，允许重复与时间抖动 |
| `retries` | 调度重试记录，重试次数由 `attempts` 给出，缺省按出现顺序累加 |

事件类型：

- `node-add` / `node-scale` / `node-update` / `node-remove`：携带 `node`、
  `capacity`（绝对容量）或 `delta`（增量）、`ready`、`labels`、`taints`；
- `pvc-bind` / `pvc-update`：携带 `pvc` 与 `bound`；
- 事件可用 `key` 或 `resourceVersion` 提供强身份；否则按
  `type|object|reason` 在 `windowMs` 滑动窗口内去重。

重试记录形如 `{ pod, at, result: "unschedulable"|"scheduled", reason, attempts, node }`。

## 计算模型

- **退避公式**（与 kube-scheduler `calculateBackoffDuration` 同索引）：
  `attempts=0 → 0`；`attempts=n → min(base * factor^(n-1), max)`。
  默认序列为 10s、20s、40s、80s、160s、300s（封顶）。
- **每次入队与可调度时间**：调度失败在 `at` 重新入队，记录 `attempt`、
  `backoffMs`、`backoffUntil = at + backoffMs` 与 `availableAt`；唯一事件
  唤醒也生成入队记录——仍在退避中则进入 `backoffQ` 且 `availableAt` 取
  `backoffUntil`，否则进入 `activeQ`。事件唤醒不增加 attempts、不缩短既有
  backoff，因此扩容后旧 backoff 仍会阻挡调度。
- **资源变化**：`ResourceBoard` 按时间重放节点容量事件与已成功调度的分配，
  以 first-fit 判断 Pod 是否存在可容纳的单个节点（支持 `nodeSelector` /
  `requiredNode` 约束）；`findResolvedAt` 求 unschedulable 原因解除的最早时刻。
- **PVC 等待**：`pvc.bound` 非 true 且无匹配 `pvc-bind` 事件时判定
  `PVCNotBound`；绑定时刻之后才参与资源 fit。
- **错误缓存**：按 `pod::reason` 缓存失败原因；TTL 内重复记为命中，过期后
  重新缓存（refresh）；资源/PVC 解析事件到达时主动失效对应键，调度成功清空
  该 Pod 的缓存。
- **事件抖动与重复**：`dedupeEvents` 把强身份事件的所有抖动副本归为一组，
  统计 `duplicateCount`、`spanMs`、`maxGapMs`；规范时间线只让首个唯一事件
  唤醒。另用 `projectNaiveEventRefresh` 对原始重复流做“缺陷路径”投影：每份
  重复事件都以事件时间重新武装 backoff，事件在旧窗口到期前到达即计为一次被
  抢占的退避窗口；满足阈值且投影截止时间仍晚于 `now` 即判定饥饿。
- **过期 backoff**：`backoffUntil <= now` 进入 `expiredBackoffs`；若原因在
  截止前已解除（`resolvedAt < backoffUntil`）则标记 `stale-blocking`，给出
  `overrunMs` 与建议的 `recommendedSchedulableAt`（事件感知立即重入 activeQ /
  重置 stale backoff 的修复策略）。

## 报告输出（`examples/scenario.json` 实测摘要）

```json
{
  "summary": {
    "pods": 4, "observedScheduled": 2, "recoverable": 3, "blocked": 1,
    "backoffRecords": 12, "expiredBackoffs": 11, "staleBackoffs": 3,
    "duplicateGroups": 1, "duplicateEvents": 33, "starvedPods": 1,
    "cacheHits": 5, "cacheMisses": 4, "cacheRefreshes": 3, "cacheInvalidations": 3
  },
  "starvedPods": [{
    "podId": "web-dup", "duplicateEventCount": 33, "preemptedBackoffWindows": 34,
    "projectedSchedulableAt": 168800, "faithfulSchedulableAt": 10000,
    "recommendedSchedulableAt": 2000
  }],
  "podRecoveryOrder": [
    { "podId": "web-dup", "recoveryAt": 2000 },
    { "podId": "web-pvc", "recoveryAt": 25000 },
    { "podId": "web-scale", "recoveryAt": 100000 },
    { "podId": "web-cache", "recoveryAt": null, "blockingReason": "Insufficient memory" }
  ]
}
```

`recoveryOrder` 的动作顺序为：

1. `deduplicate-event-stream`：合并重复事件组；
2. `suppress-duplicate-wake-refresh`：禁止重复唤醒刷新 backoff / 重复入队；
3. `invalidate-error-cache`：失效扩容或 PVC 绑定后的旧错误缓存；
4. `reset-stale-backoff` / `release-pvc-waiting-pod`：按原因解除时间升序
   处理 stale backoff（`web-dup`@2000 → `web-pvc`@25000 → `web-scale`@100000）；
5. `flush-backoffq-to-active`：按 `backoffUntil` 升序把到期记录刷入 activeQ；
6. `schedule-in-recovery-order`：按 `podRecoveryOrder` 发起重试；
7. `expand-capacity-or-fix-constraint`：对仍受真实容量约束的 `web-cache`
   给出扩容/约束修复建议。

## 目录结构

- `src/backoff.js` — 指数退避策略与退避序列；
- `src/events.js` — 事件归一化、身份去重、抖动统计与事件相关性判定；
- `src/resources.js` — 节点/PVC 资源时间线、Pod fit 判定与分配；
- `src/errorCache.js` — unschedulable 原因错误缓存（命中/TTL/失效）；
- `src/engine.js` — `runSimulation` 时间线引擎与重复风暴缺陷投影；
- `src/analyzer.js` — `analyzeSimulation` 报告、过期 backoff、饥饿检测与恢复规划；
- `src/index.js` — 公共 API `simulateScenario(input)`；
- `src/cli.js` — 命令行入口（`--input` / `--output` / `--compact` / `--help`）；
- `examples/scenario.json` — 覆盖全部场景的完整样例；
- `test/` — 基于 `node:test` 的测试套件。

## 测试覆盖

```sh
node --test
```

22 个用例全部通过：

- `test/backoff.test.js` — 退避索引、10/20/40/80/160/300s 增长与封顶、自定义策略；
- `test/scaleUpRetry.test.js` — **扩容后的重试**：扩容前后 fit 判定、每次入队
  时间、旧 backoff 阻挡 50s、150000 重试成功与资源分配、重置后建议恢复时间
  100000、无扩容时持续阻塞并进入容量恢复步骤；
- `test/eventJitter.test.js` — **事件抖动**：强身份抖动副本归并与跨度统计、
  弱身份滑动窗口去重、重复风暴导致饥饿的精确时间（168800 vs 10000）、
  刷新截止单调后移、无重复时正常恢复；
- `test/pvcCache.test.js` — PVC 绑定等待与 stale backoff、错误缓存
  命中 / TTL 过期 / 刷新 / 事件主动失效；
- `test/reportCli.test.js` — 示例端到端报告断言，以及 CLI 的 stdout、
  `--help` 不连接调度器声明和非法输入退出码。

## 非目标

本工具不实现真实调度器的抢占、优先级队列排序、完整调度框架插件
（NodeAffinity / TaintToleration / VolumeBinding 等）或实时时钟驱动；
它只对给定输入做确定性的队列时序与恢复顺序校验，结果供人工复核或上层系统消费。
