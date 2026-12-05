import { createServer, connect, type Server, type Socket } from 'node:net';

/**
 * 队列 / 接收端 / worker 之间统一使用“换行分隔 JSON”的 TCP 协议。
 * 每行一个请求或响应，便于用任何语言编写客户端，也方便手工调试。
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
        Promise.resolve()
          .then(() => handler(req, socket))
          .then((res) => {
            if (res !== undefined) sendJson(socket, res);
          })
          .catch((err: unknown) => {
            sendJson(socket, { ok: false, error: err instanceof Error ? err.message : 'internal-error' });
          });
      }
    });
    socket.on('error', () => {
      /* 对端断开等错误无需抛出，避免进程崩溃 */
    });
  });
  return server;
}

export interface JsonClient {
  request<T = JsonResponse>(req: JsonRequest): Promise<T>;
  close(): void;
  readonly socket: Socket | null;
  /** 是否已被显式关闭（关闭后不再自动重连）。 */
  readonly closed: boolean;
}

/** 单连接 JSON 客户端：调用方需 await 上一个请求后再发下一个，响应按序返回。 */
export function jsonClient(host: string, port: number): JsonClient {
  let socket: Socket | null = null;
  let buffer = '';
  let waiters: Array<(line: string) => void> = [];
  let closed = false;
  let ready: Promise<void> = Promise.resolve();

  function attach(sock: Socket): void {
    sock.setEncoding('utf8');
    sock.on('data', (chunk: string) => {
      buffer += chunk;
      let newline: number;
      while ((newline = buffer.indexOf('\n')) >= 0) {
        const line = buffer.slice(0, newline);
        buffer = buffer.slice(newline + 1);
        waiters.shift()?.(line);
      }
    });
    // 连接错误不冒泡成未捕获异常：request 会收到拒绝并由上层重试。
    sock.on('error', () => undefined);
  }

  function connectOnce(): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const sock = connect(port, host);
      socket = sock;
      attach(sock);
      sock.once('ready', () => resolve());
      sock.once('error', (err) => reject(err));
      sock.once('close', () => {
        if (socket === sock) socket = null;
      });
    });
  }

  async function ensureConnected(): Promise<void> {
    if (closed) throw new Error('client-closed');
    if (socket && !socket.destroyed) return ready;
    buffer = '';
    ready = connectOnce().catch(async (err: unknown) => {
      // 单次请求内只做有界快速重试（约 1.5s 内耗尽），避免长时间挂住请求；
      // 跨请求的长期重连交给 reconnectingClient：失败后下次请求用全新连接再试。
      for (let attempt = 1; attempt <= 5; attempt++) {
        if (closed) throw err;
        await sleep(100 * attempt);
        try {
          await connectOnce();
          return;
        } catch (retryErr) {
          if (attempt === 5) throw retryErr;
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
    get closed() {
      return closed;
    },
    close() {
      closed = true;
      waiters = [];
      socket?.destroy();
      socket = null;
    },
    async request<T = JsonResponse>(req: JsonRequest): Promise<T> {
      await ensureConnected();
      return new Promise<T>((resolve, reject) => {
        const sock = socket;
        if (!sock || sock.destroyed) {
          reject(new Error(`连接不可用: ${host}:${port}`));
          return;
        }
        const timer = setTimeout(() => {
          const idx = waiters.indexOf(fulfill);
          if (idx >= 0) waiters.splice(idx, 1);
          reject(new Error(`request-timeout: ${req.op}`));
        }, 15000);
        const fulfill = (line: string) => {
          clearTimeout(timer);
          try {
            resolve(JSON.parse(line) as T);
          } catch (err) {
            reject(err);
          }
        };
        waiters.push(fulfill);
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
  function fresh(): JsonClient {
    // 不缓存可能已耗尽重连次数（内部 closed）的客户端：每次按需新建，对端恢复后即可连上。
    current = jsonClient(host, port);
    return current;
  }
  function ensure(): JsonClient {
    if (closed) throw new Error('client-closed');
    if (!current || current.closed || current.socket === null || current.socket.destroyed) {
      return fresh();
    }
    return current;
  }
  return {
    async request(req) {
      try {
        return await ensure().request(req);
      } catch (err) {
        // 显式关闭才永久失败；否则丢弃可能已死的连接并重建一次，对端恢复后下个请求即成功。
        if (closed) throw err;
        current?.close();
        return await fresh().request(req);
      }
    },
    close() {
      closed = true;
      current?.close();
    },
  };
}

export function parseAddr(addr: string): { host: string; port: number } {
  const index = addr.lastIndexOf(':');
  if (index < 0) throw new Error(`地址格式应为 host:port，实际为 ${addr}`);
  return { host: addr.slice(0, index), port: Number(addr.slice(index + 1)) };
}

/**
 * 在 127.0.0.1 上监听，端口短暂处于 TIME_WAIT/未释放（EADDRINUSE）时退避重试。
 * 用于“用原库重启”场景：旧进程刚退出、监听句柄尚未完全释放时也能稳定拉起。
 */
export function listenWithRetry(
  server: Server,
  port: number,
  onReady: () => void,
  retries = 20,
  retryDelayMs = 100,
): void {
  let attempt = 0;
  const tryListen = (): void => {
    const onError = (err: NodeJS.ErrnoException): void => {
      server.off('listening', onListening);
      if (err.code === 'EADDRINUSE' && attempt < retries) {
        attempt += 1;
        setTimeout(tryListen, retryDelayMs).unref();
        return;
      }
      server.emit('error', err);
    };
    const onListening = (): void => {
      server.off('error', onError);
      onReady();
    };
    server.once('error', onError);
    server.once('listening', onListening);
    server.listen(port, '127.0.0.1');
  };
  tryListen();
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
