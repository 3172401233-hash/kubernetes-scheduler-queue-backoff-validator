// 公共入口：simulateScenario(input) 返回完整验证报告（纯本地计算）。

export { QueueName, runSimulation, projectNaiveEventRefresh } from './engine.js';
export { analyzeSimulation, buildRecoveryOrder, buildPodRecoveryOrder } from './analyzer.js';
export {
  normalizeBackoff,
  backoffDuration,
  backoffDeadline,
  backoffSequence,
  DEFAULT_BACKOFF_BASE_MS,
  DEFAULT_BACKOFF_MAX_MS,
  DEFAULT_BACKOFF_FACTOR,
} from './backoff.js';
export {
  dedupeEvents,
  normalizeEvent,
  eventIdentityKey,
  eventAffectsPod,
  parseTime,
} from './events.js';
export { ResourceBoard, reasonKind } from './resources.js';
export { ErrorCache, errorCacheKey } from './errorCache.js';

import { runSimulation } from './engine.js';
import { analyzeSimulation } from './analyzer.js';

export function simulateScenario(input) {
  return analyzeSimulation(runSimulation(input));
}
