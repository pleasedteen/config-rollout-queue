/**
 * 进程内多实例复用的启停原语。
 *
 * 停止语义要求“已发出的请求一直没有响应也要在 1 秒内停稳”，
 * 因此所有等待（延迟、外部请求）都必须能被 abort 立即打断，
 * 而不是依赖对端超时。
 */

/** 在指定时间内等待 promise 结束；无论成功失败都返回是否在时限内完成。 */
export async function waitWithin(promise: Promise<unknown>, ms: number): Promise<boolean> {
  let timer: NodeJS.Timeout | undefined;
  const timeout = new Promise<boolean>((resolve) => {
    timer = setTimeout(() => resolve(false), ms);
  });
  const settled = promise.then(
    () => true,
    () => true,
  );
  const result = await Promise.race([settled, timeout]);
  if (timer !== undefined) clearTimeout(timer);
  return result;
}

/**
 * 可打断的 sleep：正常睡完返回 true；signal 触发 abort 时立即返回 false。
 * 调用方用返回值决定是否继续循环，避免 setTimeout 在停止后仍把角色唤醒。
 */
export function sleepUnlessAborted(ms: number, signal: AbortSignal): Promise<boolean> {
  if (signal.aborted) return Promise.resolve(false);
  return new Promise<boolean>((resolve) => {
    let done = false;
    const finish = (completed: boolean): void => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      signal.removeEventListener('abort', onAbort);
      resolve(completed);
    };
    const onAbort = (): void => finish(false);
    const timer = setTimeout(() => finish(true), ms);
    signal.addEventListener('abort', onAbort, { once: true });
  });
}
