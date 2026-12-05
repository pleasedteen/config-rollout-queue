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

  /** 长连接复用，避免高频轮询时每次新建 TCP 连接泄漏文件描述符。 */
  queueClient(): JsonClient {
    if (!this.queueConn || this.queueConn.socket === null || this.queueConn.socket.destroyed) {
      this.queueConn = jsonClient('127.0.0.1', this.queuePort);
    }
    return this.queueConn;
  }

  receiverClient(): JsonClient {
    if (!this.receiverConn || this.receiverConn.socket === null || this.receiverConn.socket.destroyed) {
      this.receiverConn = jsonClient('127.0.0.1', this.receiverPort);
    }
    return this.receiverConn;
  }

  /** 服务重启后丢弃可能已失效的共享连接，强制下次重新建连。 */
  resetConnections(): void {
    this.queueConn?.close();
    this.receiverConn?.close();
    this.queueConn = null;
    this.receiverConn = null;
  }

  /** 独立的短连接，调用方可自行 close，不影响测试共享长连接。 */
  newQueueConnection(): JsonClient {
    return jsonClient('127.0.0.1', this.queuePort);
  }

  newReceiverConnection(): JsonClient {
    return jsonClient('127.0.0.1', this.receiverPort);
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

  private waitForReady(child: ChildProcess, name: string): Promise<void> {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`${name} 启动超时`)), 15000);
      const onData = (chunk: string): void => {
        if (chunk.includes('"ready":true')) {
          clearTimeout(timer);
          child.stdout?.off('data', onData);
          resolve();
        }
      };
      child.stdout?.on('data', onData);
      child.once('exit', (code) => {
        clearTimeout(timer);
        reject(new Error(`${name} 启动期间退出，code=${String(code)}`));
      });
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

  /** 优雅关闭并重启队列/接收端（复用同一 SQLite 文件，模拟真实进程重启）。 */
  async restartServer(name: 'queue' | 'receiver', extraEnv: Record<string, string> = {}): Promise<ChildProcess> {
    const conn = name === 'queue' ? this.queueConn : this.receiverConn;
    conn?.close();
    if (name === 'queue') this.queueConn = null;
    else this.receiverConn = null;
    await this.kill(name);
    const child = await this.startServer(name, extraEnv);
    // 另一服务的共享连接可能也已在离线期间失效，统一丢弃让其惰性重连。
    const other = name === 'queue' ? this.receiverConn : this.queueConn;
    other?.close();
    if (name === 'queue') this.receiverConn = null;
    else this.queueConn = null;
    return child;
  }

  async cleanup(): Promise<void> {
    for (const name of [...this.procs.keys()]) {
      await this.kill(name).catch(() => undefined);
    }
    this.queueConn?.close();
    this.receiverConn?.close();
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

/**
 * 直接向接收端发起一次 write（绕过 worker），用于验证授权闸门：
 * 可伪造/篡改 leaseToken、writeAttempt、config，断言接收端只接受匹配有效授权的写入。
 * 使用独立连接，避免关闭测试共享的长连接。
 */
export async function directWrite(
  h: Harness,
  payload: Record<string, unknown>,
): Promise<JsonResponse> {
  const client = jsonClient('127.0.0.1', h.receiverPort);
  try {
    return await client.request<JsonResponse>({ op: 'write', ...payload } as never);
  } finally {
    client.close();
  }
}
