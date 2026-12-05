import { spawn, type ChildProcess } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { jsonClient, sleep, type JsonClient, type JsonResponse } from '../src/common/protocol.js';

/** 测试用进程组管理与临时目录夹具。 */
export class Harness {
  readonly dir: string;
  private readonly procs = new Map<string, ChildProcess>();
  private portCounter = 7200;
  readonly queuePort: number;
  readonly receiverPort: number;
  private queueConn: JsonClient | null = null;
  private receiverConn: JsonClient | null = null;
  /** 额外命名接收端（如迁移目标端）：name → 端口。 */
  private readonly extraReceiverPorts = new Map<string, number>();
  private readonly extraReceiverConns = new Map<string, JsonClient>();

  private constructor(dir: string, queuePort: number, receiverPort: number) {
    this.dir = dir;
    this.queuePort = queuePort;
    this.receiverPort = receiverPort;
  }

  static async create(): Promise<Harness> {
    const dir = await mkdtemp(join(tmpdir(), 'dispatch-queue-'));
    return new Harness(dir, 7100, 7101);
  }

  nextPort(): number {
    this.portCounter += 1;
    return this.portCounter;
  }

  /** 分配并启动一个额外的命名接收端，返回其 host:port。 */
  async startExtraReceiver(name: string): Promise<string> {
    const port = this.nextPort();
    this.extraReceiverPorts.set(name, port);
    const env: Record<string, string> = {
      ...process.env,
      RECEIVER_PORT: String(port),
      RECEIVER_DB: join(this.dir, `receiver-${name}.db`),
    };
    const child = this.spawn(`receiver:${name}`, ['--import', 'tsx', 'src/receiver/receiver-server.ts'], env);
    await this.waitForReady(child, `receiver:${name}`);
    return `127.0.0.1:${port}`;
  }

  /** 在指定端口启动命名接收端（用于“先不可达、后在同地址恢复”的迁移续跑场景）。 */
  async startExtraReceiverOnPort(name: string, port: number): Promise<string> {
    this.extraReceiverPorts.set(name, port);
    const env: Record<string, string> = {
      ...process.env,
      RECEIVER_PORT: String(port),
      RECEIVER_DB: join(this.dir, `receiver-${name}.db`),
    };
    const child = this.spawn(`receiver:${name}`, ['--import', 'tsx', 'src/receiver/receiver-server.ts'], env);
    await this.waitForReady(child, `receiver:${name}`);
    return `127.0.0.1:${port}`;
  }

  /** 用同一个数据库路径重启命名接收端（验证迁移状态持久化、重启后续跑）。 */
  async restartExtraReceiver(name: string): Promise<void> {
    const port = this.extraReceiverPorts.get(name);
    if (!port) throw new Error(`未知接收端: ${name}`);
    // 先关掉测试侧长连接，再显式结束旧进程并等待其真正退出，避免新进程撞上 EADDRINUSE。
    this.extraReceiverConns.get(name)?.close();
    this.extraReceiverConns.delete(name);
    await this.kill(`receiver:${name}`);
    const env: Record<string, string> = {
      ...process.env,
      RECEIVER_PORT: String(port),
      RECEIVER_DB: join(this.dir, `receiver-${name}.db`),
    };
    const child = this.spawn(`receiver:${name}`, ['--import', 'tsx', 'src/receiver/receiver-server.ts'], env);
    // 服务端 listenWithRetry 会吸收重启瞬间残留的 EADDRINUSE，这里只需等 ready。
    await this.waitForReady(child, `receiver:${name}`);
  }

  extraReceiverClient(name: string): JsonClient {
    const port = this.extraReceiverPorts.get(name);
    if (!port) throw new Error(`未知接收端: ${name}`);
    const existing = this.extraReceiverConns.get(name);
    if (!existing || existing.closed || existing.socket === null || existing.socket.destroyed) {
      const conn = jsonClient('127.0.0.1', port);
      this.extraReceiverConns.set(name, conn);
      return conn;
    }
    return existing;
  }

  /** 长连接复用，避免高频轮询时每次新建 TCP 连接泄漏文件描述符。 */
  queueClient(): JsonClient {
    if (!this.queueConn || this.queueConn.closed || this.queueConn.socket === null || this.queueConn.socket.destroyed) {
      this.queueConn = jsonClient('127.0.0.1', this.queuePort);
    }
    return this.queueConn;
  }

  receiverClient(): JsonClient {
    if (
      !this.receiverConn ||
      this.receiverConn.closed ||
      this.receiverConn.socket === null ||
      this.receiverConn.socket.destroyed
    ) {
      this.receiverConn = jsonClient('127.0.0.1', this.receiverPort);
    }
    return this.receiverConn;
  }

  /** 启动队列或接收端服务，等待 stdout 打印 ready 行。 */
  async startServer(
    name: 'queue' | 'receiver',
    extraEnv: Record<string, string> = {},
  ): Promise<ChildProcess> {
    const port = name === 'queue' ? this.queuePort : this.receiverPort;
    const entry = name === 'queue' ? 'src/queue/queue-server.ts' : 'src/receiver/receiver-server.ts';
    const env: Record<string, string> = {
      ...process.env,
      [name === 'queue' ? 'QUEUE_PORT' : 'RECEIVER_PORT']: String(port),
      [name === 'queue' ? 'QUEUE_DB' : 'RECEIVER_DB']: join(this.dir, `${name}.db`),
      ...(name === 'queue'
        ? { RECEIVER_ADDR: `127.0.0.1:${this.receiverPort}`, LEASE_MS: '1500', SWEEP_MS: '500' }
        : {}),
      ...extraEnv,
    };
    const child = this.spawn(name, ['--import', 'tsx', entry], env);
    await this.waitForReady(child, name);
    return child;
  }

  /** 用同一数据库重启默认队列/接收端（独立重启验证）。 */
  async restartServer(name: 'queue' | 'receiver', extraEnv: Record<string, string> = {}): Promise<void> {
    if (name === 'queue') {
      this.queueConn?.close();
      this.queueConn = null;
    } else {
      this.receiverConn?.close();
      this.receiverConn = null;
    }
    await this.waitForExit(name, 5000).catch(() => undefined);
    await this.startServer(name, extraEnv);
  }

  private waitForReady(child: ChildProcess, name: string): Promise<void> {
    return new Promise((resolve, reject) => {
      let settled = false;
      const timer = setTimeout(() => {
        if (settled) return;
        settled = true;
        reject(new Error(`${name} 启动超时`));
      }, 15000);
      let readyBuffer = '';
      const onData = (chunk: string): void => {
        readyBuffer += chunk;
        if (!settled && readyBuffer.includes('"ready":true')) {
          settled = true;
          clearTimeout(timer);
          child.stdout?.off('data', onData);
          child.off('exit', onExit);
          resolve();
        }
      };
      const onExit = (code: number | null): void => {
        // 只认自己持有的这个进程对象；同名重启的新进程是另一个对象，不会进到这里。
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        reject(new Error(`${name} 启动期间退出，code=${String(code)}`));
      };
      child.stdout?.on('data', onData);
      child.once('exit', onExit);
    });
  }

  /** 启动 worker，env 覆盖用于注入延迟/崩溃/节点过滤等夹具行为。 */
  startWorker(name: string, env: Record<string, string> = {}): ChildProcess {
    return this.spawn(
      `worker:${name}`,
      ['--import', 'tsx', 'src/worker/worker.ts'],
      {
        ...process.env,
        QUEUE_ADDR: `127.0.0.1:${this.queuePort}`,
        RECEIVER_ADDR: `127.0.0.1:${this.receiverPort}`,
        WORKER_ID: name,
        POLL_MS: '50',
        LEASE_MS: '1500',
        ...env,
      },
    );
  }

  private spawn(name: string, args: string[], env: Record<string, string>): ChildProcess {
    const child = spawn(process.execPath, args, {
      cwd: process.cwd(),
      env,
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    const logs: string[] = [];
    child.stdout?.setEncoding('utf8');
    child.stderr?.setEncoding('utf8');
    child.stdout?.on('data', (chunk: string) => {
      logs.push(chunk);
      for (const line of chunk.split('\n').filter(Boolean)) console.log(`  · ${name} | ${line}`);
    });
    child.stderr?.on('data', (chunk: string) => {
      for (const line of chunk.split('\n').filter(Boolean)) console.log(`  · ${name} | ! ${line}`);
    });
    child.on('exit', (code, signal) => {
      console.log(`  · ${name} | 退出 code=${String(code)} signal=${String(signal)}`);
    });
    this.procs.set(name, child);
    (child as ChildProcess & { logs: string[] }).logs = logs;
    return child;
  }

  get(name: string): ChildProcess {
    const p = this.procs.get(name);
    if (!p) throw new Error(`进程不存在: ${name}`);
    return p;
  }

  async waitForExit(name: string, timeoutMs = 10000): Promise<number | null> {
    const child = this.get(name);
    if (child.exitCode !== null) return child.exitCode;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`等待 ${name} 退出超时`)), timeoutMs);
      child.once('exit', (code) => {
        clearTimeout(timer);
        resolve(code);
      });
    });
  }

  async waitUntil(desc: string, fn: () => Promise<boolean>, timeoutMs = 10000, intervalMs = 50): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    let lastError: unknown;
    while (Date.now() < deadline) {
      try {
        if (await fn()) return;
      } catch (err) {
        lastError = err;
      }
      await sleep(intervalMs);
    }
    throw new Error(`等待条件超时: ${desc}${lastError ? ` (${(lastError as Error).message})` : ''}`);
  }

  async kill(name: string, signal: NodeJS.Signals = 'SIGTERM'): Promise<void> {
    const child = this.procs.get(name);
    if (!child || child.exitCode !== null) return;
    child.kill(signal);
    await this.waitForExit(name, 5000).catch(() => child.kill('SIGKILL'));
  }

  async cleanup(): Promise<void> {
    for (const name of [...this.procs.keys()]) {
      await this.kill(name).catch(() => undefined);
    }
    this.queueConn?.close();
    this.receiverConn?.close();
    for (const conn of this.extraReceiverConns.values()) conn.close();
    await rm(this.dir, { recursive: true, force: true });
  }
}

export async function req(client: JsonClient, payload: Record<string, unknown>): Promise<JsonResponse> {
  const res = await client.request<JsonResponse>(payload as never);
  if (!res.ok) throw new Error(`请求 ${String(payload.op)} 失败: ${res.error ?? 'unknown'}`);
  return res;
}

export function assert(condition: boolean, message: string): void {
  if (!condition) throw new Error(`断言失败: ${message}`);
}

export async function waitForState(
  h: Harness,
  node: string,
  version: number,
  state: string,
  timeoutMs = 10000,
): Promise<JsonResponse> {
  const client = h.queueClient();
  let row: JsonResponse | undefined;
  await h.waitUntil(
    `${node}@v${version} -> ${state}`,
    async () => {
      const res = await req(client, { op: 'progress', node, version });
      row = (res.rows as JsonResponse[])[0];
      return row?.state === state;
    },
    timeoutMs,
  );
  return row!;
}
