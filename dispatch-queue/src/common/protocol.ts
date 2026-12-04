import { createServer, connect, type Server, type Socket } from 'node:net';

export type { Socket };

/**
 * 队列 / 接收端 / worker 之间统一使用“换行分隔 JSON”的 TCP 协议。
 * 每行一个请求或响应，便于用任何语言编写客户端，也方便手工调试。
 *
 * 每条请求由客户端分配单调递增的 reqId，服务端原样回填到响应中。
 * 客户端按 reqId 关联自己的响应：同一条长连接上可以同时挂多个请求，
 * 慢响应、超时、重连都不会让一个请求拿到另一个请求的结果。
 */
export interface JsonRequest {
  op: string;
  reqId?: number;
  [key: string]: unknown;
}
export interface JsonResponse {
  ok: boolean;
  error?: string;
  reqId?: number;
  [key: string]: unknown;
}

export function sendJson(socket: Socket, obj: unknown): void {
  socket.write(`${JSON.stringify(obj)}\n`);
}

type Handler = (req: JsonRequest, socket: Socket) => unknown | Promise<unknown>;

/** 启动一个按行解析 JSON 的 TCP 服务，handler 的返回值会被序列化回写。 */
export function startJsonServer(handler: Handler): Server {
  const server = createServer((socket) => {
    let buffer = '';
    socket.setEncoding('utf8');
    socket.on('data', (chunk: string) => {
      buffer += chunk;
      let newline: number;
      while ((newline = buffer.indexOf('\n')) >= 0) {
        const line = buffer.slice(0, newline).trim();
        buffer = buffer.slice(newline + 1);
        if (!line) continue;
        let req: JsonRequest;
        try {
          req = JSON.parse(line) as JsonRequest;
        } catch {
          sendJson(socket, { ok: false, error: 'bad-json' });
          continue;
        }
        // 回填 reqId：客户端凭它把响应归还给对应的请求，不依赖到达顺序。
        const reqId = typeof req.reqId === 'number' ? req.reqId : undefined;
        Promise.resolve()
          .then(() => handler(req, socket))
          .then((res) => {
            if (res === undefined) return; // handler 自行回写（如 shutdown），需自行带上 req.reqId
            const out = res as JsonResponse;
            if (reqId !== undefined && out.reqId === undefined) out.reqId = reqId;
            sendJson(socket, out);
          })
          .catch((err: unknown) => {
            sendJson(socket, {
              ok: false,
              error: err instanceof Error ? err.message : 'internal-error',
              ...(reqId !== undefined ? { reqId } : {}),
            });
          });
      }
    });
    socket.on('error', () => {
      /* 对端断开等错误无需抛出，避免进程崩溃 */
    });
  });
  return server;
}

/**
 * 直接在请求 socket 上回写响应（用于 handler 返回 undefined 的场景，如 shutdown）。
 * 必须原样带上请求的 reqId，客户端才能把响应关联回该请求。
 */
export function replyJson(socket: Socket, req: JsonRequest, obj: JsonResponse): void {
  const out = obj;
  if (typeof req.reqId === 'number' && out.reqId === undefined) out.reqId = req.reqId;
  sendJson(socket, out);
}

export interface RequestOptions {
  /** 本次请求的超时毫秒数，默认 15000。 */
  timeoutMs?: number;
}

export interface JsonClient {
  request<T = JsonResponse>(req: JsonRequest, options?: RequestOptions): Promise<T>;
  close(): void;
  readonly socket: Socket | null;
}

interface PendingRequest {
  op: string;
  timer: NodeJS.Timeout;
  fulfill: (line: string) => void;
  reject: (err: Error) => void;
}

const DEFAULT_REQUEST_TIMEOUT_MS = 15_000;
const MAX_CONNECT_ATTEMPTS = 50;
const DEBUG = process.env.DEBUG_PROTOCOL === '1';

function debug(msg: string): void {
  if (DEBUG) console.error(`[protocol] ${msg}`);
}

/**
 * 单长连接、按 reqId 多路复用的 JSON 客户端。
 *
 * 正确性要点：
 * - 每条请求带唯一 reqId，响应按 reqId 匹配，绝不按到达顺序“移位认领”；
 * - 请求超时后从待办表移除并主动断开当前连接：半卡死的连接被回收，
 *   迟到应答随旧连接一起销毁，不可能交给后续请求；
 * - 连接关闭/出错时，所有在途请求立即被拒绝（由上层决定重试/兜底），
 *   不会无限等待，也不会被新连接上的响应误匹配；
 * - 对端未就绪时带退避自动重连，连接在请求之间保持复用。
 */
export function jsonClient(host: string, port: number): JsonClient {
  let socket: Socket | null = null;
  let connecting: Promise<void> | null = null;
  let closed = false;
  let nextReqId = 1;
  const pending = new Map<number, PendingRequest>();

  function failAllPending(err: Error): void {
    for (const [id, p] of pending) {
      clearTimeout(p.timer);
      pending.delete(id);
      p.reject(err);
    }
  }

  function attach(sock: Socket): void {
    let buffer = '';
    sock.setEncoding('utf8');
    sock.on('data', (chunk: string) => {
      buffer += chunk;
      let newline: number;
      while ((newline = buffer.indexOf('\n')) >= 0) {
        const line = buffer.slice(0, newline);
        buffer = buffer.slice(newline + 1);
        let res: JsonResponse;
        try {
          res = JSON.parse(line) as JsonResponse;
        } catch {
          debug(`收到无法解析的响应行，丢弃: ${line.slice(0, 200)}`);
          continue;
        }
        const id = typeof res.reqId === 'number' ? res.reqId : NaN;
        const target = pending.get(id);
        if (!target) {
          // 超时已移除或属于已销毁旧连接的迟到应答：绝不派发给其他请求。
          debug(`丢弃迟到/未知响应 reqId=${String(id)} op=${String(res.error ?? 'ok')}`);
          continue;
        }
        target.fulfill(line);
      }
    });
    // 常驻 error 监听，避免连接错误冒泡成未捕获异常。
    sock.on('error', () => undefined);
    sock.on('close', () => {
      debug(`连接关闭 host=${host}:${port} 在途请求=${pending.size}`);
      if (socket === sock) socket = null;
      if (pending.size > 0) failAllPending(new Error(`connection-closed: ${host}:${port}`));
    });
  }

  function connectOnce(): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const sock = connect(port, host);
      socket = sock;
      attach(sock);
      const connectTimer = setTimeout(() => sock.destroy(), 10_000);
      sock.once('ready', () => {
        clearTimeout(connectTimer);
        resolve();
      });
      sock.once('close', () => {
        clearTimeout(connectTimer);
        if (socket === sock) socket = null;
        reject(new Error(`连接关闭: ${host}:${port}`));
      });
    });
  }

  async function openSocket(): Promise<void> {
    if (closed) throw new Error('client-closed');
    if (socket && !socket.destroyed) return;
    if (connecting) return connecting;
    connecting = (async () => {
      let attempt = 0;
      let lastErr: unknown;
      while (!closed) {
        attempt += 1;
        try {
          await connectOnce();
          return;
        } catch (err) {
          lastErr = err;
          if (attempt >= MAX_CONNECT_ATTEMPTS) throw err;
          await sleep(Math.min(1000, 50 * attempt));
        }
      }
      throw lastErr instanceof Error ? lastErr : new Error('client-closed');
    })();
    try {
      await connecting;
    } finally {
      connecting = null;
    }
  }

  /** 主动回收当前连接：在途请求由 close 事件统一拒绝，后续请求走全新连接。 */
  function recycleSocket(reason: string): void {
    debug(`回收连接 host=${host}:${port} reason=${reason}`);
    const sock = socket;
    socket = null;
    if (sock && !sock.destroyed) sock.destroy();
    // destroy 后 close 事件会 failAllPending；若没有存活 socket 则兜底一次。
    if (!sock && pending.size > 0) {
      failAllPending(new Error(`connection-recycled: ${reason}`));
    }
  }

  const client: JsonClient = {
    get socket() {
      return socket;
    },
    close() {
      closed = true;
      failAllPending(new Error('client-closed'));
      if (socket && !socket.destroyed) socket.destroy();
      socket = null;
    },
    request<T = JsonResponse>(req: JsonRequest, options?: RequestOptions): Promise<T> {
      if (closed) return Promise.reject(new Error('client-closed'));
      const timeoutMs = options?.timeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
      const id = nextReqId++;
      return new Promise<T>((resolve, reject) => {
        const entry: PendingRequest = {
          op: req.op,
          timer: setTimeout(() => {
            if (!pending.delete(id)) return;
            reject(new Error(`request-timeout: ${req.op}`));
            // 超时即断连：卡死连接上的迟到应答随旧连接销毁，不会污染后续调用。
            recycleSocket(`request-timeout:${req.op}`);
          }, timeoutMs),
          fulfill: (line: string) => {
            clearTimeout(entry.timer);
            pending.delete(id);
            try {
              resolve(JSON.parse(line) as T);
            } catch (err) {
              reject(err instanceof Error ? err : new Error('bad-response-json'));
            }
          },
          reject: (err: Error) => {
            clearTimeout(entry.timer);
            pending.delete(id);
            reject(err);
          },
        };
        pending.set(id, entry);

        void openSocket()
          .then(() => {
            const sock = socket;
            if (!sock || sock.destroyed) throw new Error(`连接不可用: ${host}:${port}`);
            sendJson(sock, { ...req, reqId: id });
          })
          .catch((err: unknown) => {
            if (pending.has(id)) entry.reject(err instanceof Error ? err : new Error('connect-failed'));
          });
      });
    },
  };
  return client;
}

export function parseAddr(addr: string): { host: string; port: number } {
  const index = addr.lastIndexOf(':');
  if (index < 0) throw new Error(`地址格式应为 host:port，实际为 ${addr}`);
  return { host: addr.slice(0, index), port: Number(addr.slice(index + 1)) };
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
