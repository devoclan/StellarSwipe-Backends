# Graceful Shutdown: Background Task Draining

Extends the existing HTTP-level graceful shutdown (`src/common/shutdown/shutdown.service.ts`,
`ShutdownGuardMiddleware`) to cover **non-HTTP background work** — queue jobs, cron tasks,
streaming batches — so in-progress work isn't dropped when the process receives
SIGTERM/SIGINT.

See [`src/common/shutdown/task-drain-registry.service.ts`](../src/common/shutdown/task-drain-registry.service.ts).

## Usage

```ts
// at the start of a long-running background job:
const signal = taskDrainRegistry.register(jobId, jobPromise);
// job code checks `signal.aborted` (or passes it to fetch/db calls) to cancel early

// in the SIGTERM/SIGINT handler, before closing the HTTP server / DB / queues:
await taskDrainRegistry.drain(15_000);
```

## Behavior

- `register(taskId, promise)` tracks an in-flight task and returns an `AbortSignal`
  the task can observe to cancel cooperatively.
- `drain(timeoutMs)` signals abort to all in-flight tasks and waits (bounded by
  `timeoutMs`, default 15s) for them to settle before returning, so callers can
  then safely close DB/queue/socket connections without severing active work.
- If the timeout elapses with tasks still running, `drain()` logs a warning and
  returns anyway, so shutdown is never blocked indefinitely by a stuck task.

## Observability

Logs on drain start/complete/timeout via `Logger` (task count, timeout, and any
tasks still outstanding at timeout) so shutdown behavior is visible in
application logs during deploys/rollouts.
