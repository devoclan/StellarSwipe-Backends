import { TaskDrainRegistryService } from './task-drain-registry.service';

describe('TaskDrainRegistryService', () => {
  it('reports zero in-flight tasks initially', () => {
    const registry = new TaskDrainRegistryService();
    expect(registry.count()).toBe(0);
  });

  it('tracks a registered task until it settles', async () => {
    const registry = new TaskDrainRegistryService();
    let resolveTask: () => void;
    const task = new Promise<void>((resolve) => (resolveTask = resolve));

    registry.register('job-1', task);
    expect(registry.count()).toBe(1);

    resolveTask!();
    await task;
    await Promise.resolve();
    expect(registry.count()).toBe(0);
  });

  it('signals abort to in-flight tasks on drain', async () => {
    const registry = new TaskDrainRegistryService();
    let aborted = false;
    let resolveTask: () => void;
    const task = new Promise<void>((resolve) => (resolveTask = resolve));

    const signal = registry.register('job-2', task);
    signal.addEventListener('abort', () => (aborted = true));

    const drainPromise = registry.drain(1000);
    resolveTask!();
    await drainPromise;

    expect(aborted).toBe(true);
  });

  it('resolves after timeout even if a task never settles, so shutdown is not blocked forever', async () => {
    const registry = new TaskDrainRegistryService();
    const neverSettles = new Promise(() => {});
    registry.register('stuck-job', neverSettles);

    await expect(registry.drain(20)).resolves.toBeUndefined();
  });
});
