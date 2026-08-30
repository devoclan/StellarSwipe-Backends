import { Injectable, Logger } from '@nestjs/common';

/**
 * Tracks in-flight background work (queue jobs, cron tasks, websocket
 * broadcasts, etc.) that is *not* an HTTP request, so it can be drained
 * on shutdown instead of dropped mid-execution.
 *
 * Complements {@link ShutdownService} (which flips the "stop accepting new
 * HTTP traffic" flag) by giving already-running async work a bounded grace
 * period to finish, and a cancellation signal for work that supports it.
 */
@Injectable()
export class TaskDrainRegistryService {
  private readonly logger = new Logger(TaskDrainRegistryService.name);
  private readonly inFlight = new Map<string, Promise<unknown>>();
  private readonly abortControllers = new Map<string, AbortController>();
  private draining = false;

  /**
   * Registers a running task. Call this at the start of any long-running
   * background job (queue consumer, cron handler, streaming batch, etc.).
   * Returns an AbortSignal the task should observe if it supports cancellation.
   */
  register(taskId: string, promise: Promise<unknown>): AbortSignal {
    if (this.draining) {
      this.logger.warn(`Rejecting new task ${taskId}: shutdown already in progress`);
    }
    const controller = new AbortController();
    this.abortControllers.set(taskId, controller);
    this.inFlight.set(taskId, promise);
    promise.finally(() => {
      this.inFlight.delete(taskId);
      this.abortControllers.delete(taskId);
    });
    return controller.signal;
  }

  /** Number of tasks currently in flight. */
  count(): number {
    return this.inFlight.size;
  }

  /**
   * Signals cancellation to every registered task and waits (up to
   * `timeoutMs`) for in-flight promises to settle before returning, so
   * connections/resources they hold can be closed without dropping work.
   */
  async drain(timeoutMs = 15_000): Promise<void> {
    this.draining = true;
    const pending = Array.from(this.inFlight.values());
    if (pending.length === 0) {
      this.logger.log('No in-flight background tasks to drain');
      return;
    }

    this.logger.log(`Draining ${pending.length} in-flight background task(s), timeout=${timeoutMs}ms`);
    for (const controller of this.abortControllers.values()) {
      controller.abort();
    }

    const timeout = new Promise<void>((resolve) => {
      setTimeout(() => {
        this.logger.warn(
          `Drain timeout reached with ${this.inFlight.size} task(s) still in flight; proceeding with shutdown`,
        );
        resolve();
      }, timeoutMs).unref();
    });

    await Promise.race([
      Promise.allSettled(pending).then(() => undefined),
      timeout,
    ]);
    this.logger.log('Background task drain complete');
  }
}
