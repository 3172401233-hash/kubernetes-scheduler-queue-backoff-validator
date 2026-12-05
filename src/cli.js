#!/usr/bin/env node
// 命令行入口：读取 JSON 场景文件，输出验证报告 JSON。
// 纯离线工具：不连接 Kubernetes API Server 或任何调度器，不发起网络请求。

import { readFile, writeFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
import { simulateScenario } from './index.js';

const packageRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const defaultInput = path.join(packageRoot, 'examples', 'scenario.json');

export function parseArgs(argv) {
  const options = { input: defaultInput, output: null, pretty: true, help: false };
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (arg === '--input' || arg === '-i') {
      index += 1;
      options.input = argv[index] ?? defaultInput;
    } else if (arg.startsWith('--input=')) {
      options.input = arg.slice('--input='.length);
    } else if (arg === '--output' || arg === '-o') {
      index += 1;
      options.output = argv[index] ?? null;
    } else if (arg.startsWith('--output=')) {
      options.output = arg.slice('--output='.length);
    } else if (arg === '--compact') {
      options.pretty = false;
    } else if (arg === '--help' || arg === '-h') {
      options.help = true;
    } else {
      throw new Error(`unknown argument: ${arg}`);
    }
  }
  return options;
}

export function printHelp() {
  process.stdout.write([
    'queue-backoff-validator — 离线验证调度队列退避/重试/事件抖动',
    '',
    'Usage: node src/cli.js [--input <scenario.json>] [--output <report.json>] [--compact]',
    '',
    `  -i, --input   场景 JSON 路径（默认 ${path.relative(process.cwd(), defaultInput)}）`,
    '  -o, --output  报告输出路径（默认打印到 stdout）',
    '      --compact 输出紧凑 JSON',
    '  -h, --help    显示帮助',
    '',
    '本工具不连接调度器或集群，所有计算均为本地确定性模拟。',
    '',
  ].join('\n'));
}

async function main() {
  const options = parseArgs(process.argv.slice(2));
  if (options.help) {
    printHelp();
    return;
  }
  const raw = await readFile(options.input, 'utf8');
  const scenario = JSON.parse(raw);
  const report = simulateScenario(scenario);
  const text = options.pretty ? JSON.stringify(report, null, 2) : JSON.stringify(report);
  if (options.output) {
    await writeFile(options.output, `${text}\n`, 'utf8');
  } else {
    process.stdout.write(`${text}\n`);
  }
}

main().catch((error) => {
  process.stderr.write(`queue-backoff-validator: ${error.message}\n`);
  process.exitCode = 1;
});
