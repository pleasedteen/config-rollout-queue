/**
 * 一键本地演示（自带夹具，无需手工开三个终端）：
 *   npm run demo
 *
 * 脚本会在临时目录启动 队列 + 接收端 + 两个 worker，
 * 依次演示：提交幂等、积压只领最新版、租约换手、版本交错防回退、写入后失联补查。
 * 结束后自动清理子进程与临时数据库。
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { jsonClient, sleep, type JsonClient, type JsonResponse } from '../src/common/protocol.js';

const root = fileURLToPath(new URL('..', import.meta.url));
const QUEUE_PORT = 7500;
const RECEIVER_PORT = 7501;
const LEASE_MS = '1200';

const dir = await mkdtemp(join(tmpdir(), 'dispatch-demo-'));
const children: ChildProcess[] = [];

function start(name: string, args: string[], env: Record<string, string>): ChildProcess {
  const child = spawn(process.execPath, args, {
    cwd: root,
    env: { ...process.env, ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  child.stdout?.setEncoding('utf8');
  child.stderr?.setEncoding('utf8');
  child.stdout?.on('data', (c: string) => c.split('\n').filter(Boolean).forEach((l) => console.log(`  ${name} | ${l}`)));
  child.stderr?.on('data', (c: string) => c.split('\n').filter(Boolean).forEach((l) => console.log(`  ${name} | ! ${l}`)));
  children.push(child);
  return child;
}

function waitReady(child: ChildProcess, label: string): Promise<void> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`${label} 启动超时`)), 10_000);
    child.stdout?.on('data', function onData(chunk: string) {
      if (chunk.includes('"ready":true')) {
        clearTimeout(timer);
        child.stdout?.off('data', onData);
        resolve();
      }
    });
  });
}

async function main(): Promise<void> {
  console.log(`\n=== 持久化派发队列演示（临时目录 ${dir}）===\n`);

  const receiver = start(
    'receiver',
    ['--import', 'tsx', 'src/receiver/receiver-server.ts'],
    { RECEIVER_PORT: String(RECEIVER_PORT), RECEIVER_DB: join(dir, 'receiver.db') },
  );
  await waitReady(receiver, 'receiver');

  const queue = start(
    'queue',
    ['--import', 'tsx', 'src/queue/queue-server.ts'],
    {
      QUEUE_PORT: String(QUEUE_PORT),
      QUEUE_DB: join(dir, 'queue.db'),
      RECEIVER_ADDR: `127.0.0.1:${RECEIVER_PORT}`,
      LEASE_MS,
      SWEEP_MS: '500',
    },
  );
  await waitReady(queue, 'queue');

  const q: JsonClient = jsonClient('127.0.0.1', QUEUE_PORT);
  const r: JsonClient = jsonClient('127.0.0.1', RECEIVER_PORT);
  const ask = async (client: JsonClient, payload: Record<string, unknown>): Promise<JsonResponse> => {
    const res = await client.request<JsonResponse>(payload as never);
    if (!res.ok) throw new Error(`${String(payload.op)} 失败: ${res.error ?? 'unknown'}`);
    return res;
  };

  const workerEnv = {
    QUEUE_ADDR: `127.0.0.1:${QUEUE_PORT}`,
    RECEIVER_ADDR: `127.0.0.1:${RECEIVER_PORT}`,
    POLL_MS: '80',
    LEASE_MS,
  };

  try {
    // 1. 提交幂等
    console.log('① 提交 build-01 v1，重复提交一次（第二次 created=false）');
    await ask(q, { op: 'publish', node: 'build-01', version: 1, config: { routes: ['cache-a'] } });
    const dup = await ask(q, { op: 'publish', node: 'build-01', version: 1, config: { routes: ['cache-a'] } });
    console.log(`   重复提交结果 created=${String(dup.created)}`);

    // 2. 积压只领最新版：起一个卡住的 worker 占住 v3
    console.log('② build-02 连发 v1/v2/v3，卡住的 worker 只能领到最新 v3');
    for (const v of [1, 2, 3]) await ask(q, { op: 'publish', node: 'build-02', version: v, config: { v } });
    start('worker-stuck', ['--import', 'tsx', 'src/worker/worker.ts'], {
      ...workerEnv,
      WORKER_ID: 'worker-stuck',
      NODE_FILTER: 'build-02',
      PRE_WRITE_DELAY_MS: '2500',
      ONESHOT: '1',
    });
    await sleep(800);
    const v3 = (await ask(q, { op: 'progress', node: 'build-02', version: 3 })).rows as JsonResponse[];
    console.log(`   v3 状态=${String(v3[0]!.state)} 持有者=${String(v3[0]!.leaseOwner)}，v1/v2 保持 pending`);

    // 3. 换手：worker-dead 领取 build-03 后停止续租，worker-new 接手
    console.log('③ build-03 的领取者停止续租，租约超时后由另一个 worker 接手并生效');
    await ask(q, { op: 'publish', node: 'build-03', version: 1, config: { routes: ['c'] } });
    start('worker-dead', ['--import', 'tsx', 'src/worker/worker.ts'], {
      ...workerEnv,
      WORKER_ID: 'worker-dead',
      NODE_FILTER: 'build-03',
      DISABLE_HEARTBEAT: '1',
      PRE_WRITE_DELAY_MS: '6000',
    });
    await sleep(500);
    // 等租约（1.2s）超时后再启动接手者，确保它能领取到已换手的任务
    await sleep(1500);
    start('worker-new', ['--import', 'tsx', 'src/worker/worker.ts'], {
      ...workerEnv,
      WORKER_ID: 'worker-new',
      NODE_FILTER: 'build-03',
      ONESHOT: '1',
    });
    await sleep(3000);
    const c1 = (await ask(q, { op: 'progress', node: 'build-03', version: 1 })).rows as JsonResponse[];
    console.log(`   build-03 v1 最终状态=${String(c1[0]!.state)}（旧领取者的迟到汇报会被拒绝）`);

    // 4. 版本交错防回退 + 授权闸门
    console.log('④ build-04：v1 卡途中租约过期，v2 先被领取并生效；旧授权写入被闸门拒绝，重派后的 v1 不回退');
    await ask(q, { op: 'publish', node: 'build-04', version: 1, config: { routes: ['old'] } });
    start('worker-old', ['--import', 'tsx', 'src/worker/worker.ts'], {
      ...workerEnv,
      WORKER_ID: 'worker-old',
      NODE_FILTER: 'build-04',
      DISABLE_HEARTBEAT: '1',
      PRE_WRITE_DELAY_MS: '1800',
      ONESHOT: '1',
    });
    await sleep(500);
    await ask(q, { op: 'publish', node: 'build-04', version: 2, config: { routes: ['new'] } });
    start('worker-new2', ['--import', 'tsx', 'src/worker/worker.ts'], {
      ...workerEnv,
      WORKER_ID: 'worker-new2',
      NODE_FILTER: 'build-04',
      ONESHOT: '1',
    });
    // 常驻 worker 接手被闸门拒绝后重派的 v1：v2 已生效，v1 留痕但不回退配置
    start('worker-redo', ['--import', 'tsx', 'src/worker/worker.ts'], {
      ...workerEnv,
      WORKER_ID: 'worker-redo',
      NODE_FILTER: 'build-04',
    });
    await sleep(5000);
    const current = (await ask(r, { op: 'current', node: 'build-04' })).current as JsonResponse;
    console.log(`   接收端当前生效版本=v${String(current.version)}（迟到 v1 写入留痕但不生效）`);

    // 5. 写入后失联 + 补查
    console.log('⑤ build-05：worker 写入接收端后硬退出（未汇报），等待队列补查结案');
    await ask(q, { op: 'publish', node: 'build-05', version: 1, config: { routes: ['e'] } });
    const crashed = start('worker-crash', ['--import', 'tsx', 'src/worker/worker.ts'], {
      ...workerEnv,
      WORKER_ID: 'worker-crash',
      NODE_FILTER: 'build-05',
      CRASH_AFTER_WRITE: '1',
      ONESHOT: '1',
      DISABLE_HEARTBEAT: '1',
    });
    await new Promise((resolve) => crashed.once('exit', resolve));
    console.log('   worker 已硬退出，等待周期补查（约 2 秒）...');
    await sleep(2500);
    const e1 = (await ask(q, { op: 'progress', node: 'build-05', version: 1 })).rows as JsonResponse[];
    console.log(`   build-05 v1 补查后状态=${String(e1[0]!.state)}（依据接收端留痕确认曾经生效）`);

    console.log('\n=== 演示结束，清理子进程与临时数据 ===\n');
  } finally {
    q.close();
    r.close();
    for (const child of children) {
      if (child.exitCode === null) child.kill('SIGTERM');
    }
    await sleep(300);
    await rm(dir, { recursive: true, force: true });
    process.exit(0);
  }
}

main().catch((err: unknown) => {
  console.error('演示失败:', err);
  process.exit(1);
});
