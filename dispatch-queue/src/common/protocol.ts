import { createServer, connect, type Server, type Socket } from 'node:net';

/**
 * 队列 / 接收端 / worker 之间统一使用“换行分隔 JSON”的 TCP 协议。
 * 每行一个请求或响应，便于用任何语言编写客户端，也方便手工调试。
 *
 * 启停约束：
 *   - 服务端登记每个连接，停止时主动销毁，避免空闲 keep-alive 连接拖住 close；
 *   - 关闭后不再处理已排队 / 到达的请求，迟到响应也不会再写回；
 *   - 客户端的挂起请求在连接断开或 close 时立即以 `client-closed` 失败，
 *     不会把调用方挂住。
 */
export interface JsonRequest {
  op: string;
  [key: string]: unknown;
}
export interface JsonResponse {
  ok: boolean;
  error?: string;
  [key: string]: unknown;
}

export function sendJson(socket: Socket, obj: unknown): void {
  if (socket.destroyed || !socket.writable) return;
  socket.write(`${JSON.stringify(obj)}\n`);
}

type Handler = (req: JsonRequest, socket: Socket) => unknown | Promise<unknown>;

export interface JsonServer {
  readonly server: Server;
  listen(port: number, host: string): Promise<void>;
  /** 停止监听并销毁全部连接；已开始但未完成的 handler 结果不再写回。 */
  close(): Promise<void>;
}

/** 启动一个按行解析 JSON 的 TCP 服务，handler 的返回值会被序列化回写。 */
export function startJsonServer(handler: Handler): JsonServer {
  const sockets = new Set<Socket>();
  let closed = false;

  const server = createServer((socket) => {
    sockets.add(socket);
    let buffer = '';
    socket.setEncoding('utf8');
    socket.on('close', () => sockets.delete(socket));
    socket.on('data', (chunk: string) => {
      if (closed) return;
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
        Promise.resolve()
          .then(() => (closed ? undefined : handler(req, socket)))
          .then((res) => {
            // 服务已关闭：丢弃迟到结果，避免旧实例在停稳后触发写入/汇报/结案。
            if (res !== undefined && !closed) sendJson(socket, res);
          })
          .catch((err: unknown) => {
            if (!closed) sendJson(socket, { ok: false, error: err instanceof Error ? err.message : 'internal-error' });
          });
      }
    });
    socket.on('error', () => {
      /* 对端断开等错误无需抛出，避免进程崩溃 */
    });
  });

  return {
    server,
    listen(port: number, host: string): Promise<void> {
      return new Promise<void>((resolve, reject) => {
        const onError = (err: Error): void => reject(err);
        server.once('error', onError);
        server.listen(port, host, () => {
          server.off('error', onError);
          resolve();
        });
      });
    },
    close(): Promise<void> {
      closed = true;
      return new Promise<void>((resolve) => {
        let done = false;
        const finish = (): void => {
          if (done) return;
          done = true;
          resolve();
        };
        server.close(() => finish());
        for (const socket of sockets) socket.destroy();
        sockets.clear();
        // 极端情况下 close 回调仍可能延迟，给一个上限。
        setTimeout(finish, 500).unref();
      });
    },
  };
}

export interface JsonClient {
  request<T = JsonResponse>(req: JsonRequest): Promise<T>;
  close(): void;
  readonly socket: Socket | null;
}

/** 单连接 JSON 客户端：调用方需 await 上一个请求后再发下一个，响应按序返回。 */
export function jsonClient(host: string, port: number): JsonClient {
  let socket: Socket | null = null;
  let buffer = '';
  let waiters: Array<{ fulfill: (line: string) => void; fail: (err: Error) => void }> = [];
  let closed = false;
  let ready: Promise<void> = Promise.resolve();

  function failAll(err: Error): void {
    const pending = waiters;
    waiters = [];
    for (const w of pending) w.fail(err);
  }

  function attach(sock: Socket): void {
    sock.setEncoding('utf8');
    sock.on('data', (chunk: string) => {
      buffer += chunk;
      let newline: number;
      while ((newline = buffer.indexOf('\n')) >= 0) {
        const line = buffer.slice(0, newline);
        buffer = buffer.slice(newline + 1);
        waiters.shift()?.fulfill(line);
      }
    });
    // 连接错误不冒泡成未捕获异常：请求会立即失败，由上层重试。
    sock.on('error', () => failAll(new Error(`连接错误: ${host}:${port}`)));
    sock.on('close', () => {
      if (socket === sock) socket = null;
      failAll(new Error(closed ? 'client-closed' : `连接已断开: ${host}:${port}`));
    });
  }

  function connectOnce(): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const sock = connect(port, host);
      socket = sock;
      attach(sock);
      sock.once('ready', () => resolve());
      sock.once('error', (err) => reject(err));
    });
  }

  async function ensureConnected(): Promise<void> {
    if (closed) throw new Error('client-closed');
    if (socket && !socket.destroyed) return ready;
    buffer = '';
    ready = connectOnce().catch(async (err: unknown) => {
      // 对端尚未就绪时按退避重连，避免 worker 因瞬时 ECONNREFUSED 崩溃。
      for (let attempt = 1; attempt <= 50; attempt++) {
        if (closed) throw err;
        await new Promise((resolve) => setTimeout(resolve, Math.min(1000, 50 * attempt)));
        if (closed) throw new Error('client-closed');
        try {
          await connectOnce();
          return;
        } catch (retryErr) {
          if (attempt === 50) throw retryErr;
        }
      }
      throw err;
    });
    return ready;
  }

  const client: JsonClient = {
    get socket() {
      return socket;
    },
    close() {
      closed = true;
      failAll(new Error('client-closed'));
      const sock = socket;
      socket = null;
      sock?.destroy();
    },
    async request<T = JsonResponse>(req: JsonRequest): Promise<T> {
      await ensureConnected();
      if (closed) throw new Error('client-closed');
      return new Promise<T>((resolve, reject) => {
        const sock = socket;
        if (!sock || sock.destroyed) {
          reject(new Error(`连接不可用: ${host}:${port}`));
          return;
        }
        const timer = setTimeout(() => {
          const idx = waiters.findIndex((w) => w.fulfill === fulfill);
          if (idx >= 0) waiters.splice(idx, 1);
          reject(new Error(`request-timeout: ${req.op}`));
        }, 15000);
        const settle = (fn: () => void): void => {
          clearTimeout(timer);
          fn();
        };
        const fulfill = (line: string): void =>
          settle(() => {
            try {
              resolve(JSON.parse(line) as T);
            } catch (err) {
              reject(err);
            }
          });
        const fail = (err: Error): void => settle(() => reject(err));
        waiters.push({ fulfill, fail });
        sendJson(sock, req);
      });
    },
  };
  return client;
}

/** 带自动重连的客户端，供队列服务端长期连接接收端使用。 */
export function reconnectingClient(host: string, port: number): {
  request: JsonClient['request'];
  close: () => void;
} {
  let current: JsonClient | null = null;
  let closed = false;
  function ensure(): JsonClient {
    if (closed) throw new Error('client-closed');
    if (!current || current.socket === null || current.socket.destroyed) {
      current = jsonClient(host, port);
    }
    return current;
  }
  return {
    async request(req) {
      try {
        return await ensure().request(req);
      } catch (err) {
        if (closed) throw err;
        current?.close();
        current = jsonClient(host, port);
        return await current.request(req);
      }
    },
    close() {
      closed = true;
      current?.close();
      current = null;
    },
  };
}

export function parseAddr(addr: string): { host: string; port: number } {
  const index = addr.lastIndexOf(':');
  if (index < 0) throw new Error(`地址格式应为 host:port，实际为 ${addr}`);
  return { host: addr.slice(0, index), port: Number(addr.slice(index + 1)) };
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
