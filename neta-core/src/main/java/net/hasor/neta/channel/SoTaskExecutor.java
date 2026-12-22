/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.io.Closeable;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.locks.LockSupport;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.logging.Logger;

/**
 * Low-latency fixed-thread-pool task dispatcher used by {@link SoContextService} to execute all
 * Neta pipeline and transport tasks.
 * <h3>Architecture</h3>
 * <ul>
 *   <li>Workers share receive, encoding, subscription and channel tasks. A worker can run
 *       one notification drain after its current task, outside the pipeline lock.</li>
 *   <li>A waiting poller can take one submission. Further submissions each wake at most one idle worker.
 *       A worker registers before checking the queue again, so an enqueue cannot be lost between
 *       the empty check and parking. Busy workers, including blocking transport callbacks, are
 *       never selected instead of an available idle worker.</li>
 *   <li>Delayed tasks use a deadline scheduler which only queues work; task bodies run on
 *       their original worker or I/O executor. Cancellation removes pending work without interrupting a running body.</li>
 * </ul>
 * <h3>Shutdown</h3>
 * {@link #close()} stops new deadlines and clears the running flag, then wakes all worker threads, and waits up to
 * three seconds for each thread to drain gracefully. Workers drain accepted tasks on exit.
 * Pending delayed tasks are cancelled
 * and their futures fail without waiting for their deadlines.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-10-09
 * @see SoContextService
 */
class SoTaskExecutor implements Closeable {
    private static final Logger             logger       = Logger.getLogger(SoTaskExecutor.class);
    private final        NetConfig          config;
    final                SoTimer            timer;
    private final        Queue<Runnable>    tasks;
    private final        Set<TaskWorker<?>> delayedTasks = new HashSet<>();

    private final        AtomicBoolean                runTag;
    private final        Worker[]                     workers;
    private static final ThreadLocal<Worker>          CURRENT_WORKER = new ThreadLocal<>();
    private final        AtomicReferenceArray<Thread> idleWorkers;
    private volatile     int                          lastIdle;

    // Only one worker can offer to take the next submission without an unpark.
    private static final int           IDLE         = 0;
    private static final int           POLLING      = 1;
    private static final int           NOTIFIED     = 2;
    private static final long          POLL_NANOS   = TimeUnit.MICROSECONDS.toNanos(48);
    private final        AtomicInteger pollState    = new AtomicInteger(IDLE);
    private final        boolean       allowPolling = Runtime.getRuntime().availableProcessors() > 1;

    SoTaskExecutor(NetConfig config, ClassLoader classLoader, SoThreadFactory soThreadFactory, int taskThreads) {
        this.config = config;
        this.timer = new SoTimer(soThreadFactory.newFactory(classLoader, "Neta-Timer"), this);
        this.tasks = new ConcurrentLinkedQueue<>();
        this.runTag = new AtomicBoolean(false);
        this.workers = new Worker[taskThreads];
        this.idleWorkers = new AtomicReferenceArray<>(taskThreads);

        if (this.runTag.compareAndSet(false, true)) {
            ThreadFactory workerThreadFactory = soThreadFactory.newFactory(classLoader, "Neta-Worker-%s");
            for (int i = 0; i < taskThreads; i++) {
                this.workers[i] = new Worker(i, workerThreadFactory);
            }
            for (Worker worker : this.workers) {
                worker.thread.start();
            }
        }
    }

    public void close() {
        // stop() shares the timeout expiry lock. Accepted callbacks are queued before workers exit.
        this.timer.stop();
        List<TaskWorker<?>> delayed;
        synchronized (this.delayedTasks) {
            // A deadline either submits before the final worker drain or belongs to close().
            this.runTag.set(false);
            delayed = new ArrayList<>(this.delayedTasks);
            this.delayedTasks.clear();
        }

        for (TaskWorker<?> worker : delayed) {
            worker.timeout.cancel(false);
            worker.timeout = null;
        }
        this.timer.shutdownScheduler();
        // Future listeners may reenter the executor; never invoke them under the registry lock.
        for (TaskWorker<?> worker : delayed) {
            this.failTask(worker.future, this.rejectedTask());
        }

        // wake up workers without interrupting, let them drain remaining tasks gracefully
        for (Worker worker : this.workers) {
            LockSupport.unpark(worker.thread);
        }

        for (Worker worker : this.workers) {
            Thread thread = worker.thread;
            if (thread == Thread.currentThread()) {
                continue;
            }

            try {
                thread.join(3000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
            if (thread.isAlive()) {
                thread.interrupt();
                logger.info("wait workerThread close... (" + thread.getName() + ")");
            }
        }

        // A worker may close its own pool. Complete ready task futures before close
        // returns, but leave notification drains to the worker loop to avoid reentry.
        for (Runnable remaining : this.tasks) {
            if (remaining instanceof TaskWorker<?> && this.tasks.remove(remaining)) {
                this.runTask(remaining);
            }
        }

        if (this.config.isPrintLog()) {
            logger.info("workerThread closed.");
        }
    }

    boolean isWorker() {
        Worker current = CURRENT_WORKER.get();
        return current != null && current.owner() == this;
    }

    // A receive task can hand one drain to its own worker after the pipeline unwinds.
    // Nested publications and additional channels compete fairly on the shared queue.
    boolean scheduleNotifications(SoEventQueue drain, boolean inbound) {
        Worker worker = CURRENT_WORKER.get();
        if (inbound && worker != null && worker.owner() == this && worker.continuation == null && !worker.delivering) {
            if (!this.runTag.get()) {
                return false;
            }
            drain.lastWorker = worker.index;
            worker.continuation = drain;
            return true;
        }
        return this.tryExecute(drain);
    }

    // One-shot receive continuations own a buffer until they run. Never cancel an
    // accepted continuation, including when close races admission.
    boolean tryExecute(Runnable action) {
        return this.tryExecute(action, -1);
    }

    boolean tryExecute(Runnable action, int preferred) {
        if (!this.runTag.get()) {
            return false;
        }
        this.tasks.add(action);
        // Shutdown may have finished draining between admission and enqueue.
        if (!this.runTag.get() && this.tasks.remove(action)) {
            return false;
        }
        this.signalWorker(preferred);
        return true;
    }

    // The caller holds the deadline registry lock. close() takes the same lock before
    // stopping workers, so this path never needs to roll back an enqueue or scan the queue.
    void enqueueDue(Runnable action) {
        this.tasks.add(action);
        this.signalWorker(-1);
    }

    private void signalWorker(int preferred) {
        if (this.pollState.get() != POLLING || !this.pollState.compareAndSet(POLLING, NOTIFIED)) {
            this.wakeUp(preferred);
        }
    }

    private final class Worker implements Runnable {
        private final int    index;
        private final Thread thread;

        private SoEventQueue continuation;
        private boolean      delivering;
        private int          skipPolls;
        private int          backoff;

        Worker(int index, ThreadFactory factory) {
            this.thread = factory.newThread(this);
            this.index = index;
        }

        SoTaskExecutor owner() {
            return SoTaskExecutor.this;
        }

        @Override
        public void run() {
            CURRENT_WORKER.set(this);
            try {
                doWork(this);
            } finally {
                CURRENT_WORKER.remove();
            }
        }

    }

    private void runTask(Runnable action) {
        try {
            action.run();
        } catch (Throwable failure) {
            logger.error("Worker task failed", failure);
        }
    }

    private void runOnWorker(Worker worker, Runnable action) {
        worker.delivering = action instanceof SoEventQueue;
        this.runTask(action);
        SoEventQueue drain = worker.continuation;
        if (drain != null) {
            worker.continuation = null;
            worker.delivering = true;
            boolean externalSend = drain.externalSend;
            if (externalSend) {
                drain.externalSend = false;
            }
            this.runTask(drain);
            if (externalSend) {
                this.pollForWork(worker);
            }
        }
        worker.delivering = false;
    }

    // A response may unblock the application thread for its next send. Back off on
    // misses (skip 1, 3, ... 63 responses). Idle workers never poll periodically.
    private void pollForWork(Worker worker) {
        if (!this.allowPolling || !this.tasks.isEmpty()) {
            return;
        }
        if (worker.skipPolls > 0) {
            worker.skipPolls--;
            return;
        }
        if (!this.pollState.compareAndSet(IDLE, POLLING)) {
            return;
        }
        long deadline = System.nanoTime() + POLL_NANOS;
        while (this.pollState.get() == POLLING && this.tasks.isEmpty() && this.runTag.get() && System.nanoTime() - deadline < 0) {
            Thread.onSpinWait();
        }
        // Withdraw the offer before the worker loop checks the queue again.
        this.pollState.set(IDLE);
        if (this.tasks.isEmpty()) {
            worker.backoff = Math.min(63, worker.backoff * 2 + 1);
            worker.skipPolls = worker.backoff;
        } else {
            worker.backoff = 0;
        }
    }

    private void doWork(Worker state) {
        int workerIndex = state.index;
        while (this.runTag.get()) {
            Runnable poll = this.tasks.poll();
            if (poll != null) {
                this.runOnWorker(state, poll);
            } else {
                Thread worker = Thread.currentThread();
                this.idleWorkers.set(workerIndex, worker);
                this.lastIdle = workerIndex;
                try {
                    // Register before checking again: an enqueue either supplies work here or wakes this worker.
                    poll = this.tasks.poll();
                    if (poll != null) {
                        this.idleWorkers.set(workerIndex, null);
                        this.runOnWorker(state, poll);
                    } else if (this.runTag.get()) {
                        LockSupport.park();
                        if (worker.isInterrupted()) {
                            logger.warn("task thread interrupted, (" + worker.getName() + ")");
                            Thread.interrupted();
                        }
                    }
                } finally {
                    this.idleWorkers.set(workerIndex, null);
                }
            }
        }

        // graceful shutdown: drain and execute remaining tasks before exit
        Runnable poll;
        while ((poll = this.tasks.poll()) != null) {
            this.runOnWorker(state, poll);
        }

        if (this.config.isPrintLog()) {
            logger.info("task thread exit, (" + Thread.currentThread().getName() + ")");
        }
    }

    public <T> Future<T> submitSoTask(DefaultSoTask task, T result) {
        return this.submitSoTask(task, result, null);
    }

    <T> Future<T> submitSoTask(DefaultSoTask task, T result, SoIoExecutor io) {
        TaskWorker<T> worker = new TaskWorker<>(this, task, result, io);
        this.submitSoTask(worker);
        return worker.future;
    }

    private void submitSoTask(TaskWorker<?> worker) {
        if (worker.future.isDone()) {
            return;
        }
        // reject new submissions after shutdown to prevent infinite task chains(e.g. receiveLoop re-submitting itself via onFinal listener)
        if (!this.runTag.get()) {
            this.failTask(worker.future, this.rejectedTask());
            return;
        }

        int delayTime = worker.task.getDelayTime();
        if (delayTime > 0) {
            if (worker.future.isDone()) {
                return;
            }
            TimeUnit unit = worker.task.getDelayUnit();
            Throwable failure = null;
            synchronized (this.delayedTasks) {
                if (worker.future.isDone()) {
                    return;
                }
                if (!this.runTag.get()) {
                    failure = this.rejectedTask();
                } else {
                    this.delayedTasks.add(worker);
                    try {
                        worker.timeout = this.timer.schedule(() -> this.activateDelayed(worker), delayTime, unit);
                    } catch (Throwable error) {
                        this.delayedTasks.remove(worker);
                        failure = error;
                    }
                }
            }

            if (failure != null) {
                this.failTask(worker.future, failure);
            }
        } else {
            this.enqueue(worker);
        }
    }

    private void enqueue(TaskWorker<?> worker) {
        if (worker.io != null) {
            try {
                worker.io.execute(worker);
            } catch (RejectedExecutionException failure) {
                this.failTask(worker.future, failure);
            }
        } else if (!this.tryExecute(worker)) {
            this.failTask(worker.future, this.rejectedTask());
        } else if (worker.future.isCancelled()) {
            this.tasks.remove(worker);
        }
    }

    private void cancelTask(TaskWorker<?> worker) {
        synchronized (this.delayedTasks) {
            if (this.delayedTasks.remove(worker)) {
                worker.timeout.cancel(false);
                worker.timeout = null;
                return;
            }
        }
        // Keep the ready queue scan outside the deadline lock.
        this.tasks.remove(worker);
    }

    private void activateDelayed(TaskWorker<?> worker) {
        synchronized (this.delayedTasks) {
            if (!this.delayedTasks.remove(worker)) {
                return;
            }

            worker.timeout = null;
            if (worker.future.isDone()) {
                return;
            }

            // Keep admission atomic with close. The I/O pool queues writes and never runs
            // them inline. Future listeners may drain buffers or reenter the pipeline.
            if (worker.io != null) {
                try {
                    worker.io.execute(worker);
                    return;
                } catch (RuntimeException failure) {
                    worker.dispatchFailure = failure;
                }
            }
            this.enqueueDue(worker);
        }
    }

    private IllegalStateException rejectedTask() {
        return new IllegalStateException("Executor has been shut down, task rejected.");
    }

    private void failTask(Future<?> future, Throwable cause) {
        try {
            future.failed(cause);
        } catch (Throwable error) {
            logger.error("task failure listener failed.", error);
        }
    }

    private void wakeUp(int preferred) {
        // Prefer the channel's receive worker, then the most recently idle worker.
        // The shared FIFO stays available to every worker, even if the hint is stale.
        if (preferred >= 0 && this.wakeIdle(preferred)) {
            return;
        }
        int len = this.workers.length;
        int start = this.lastIdle;

        for (int offset = 0; offset < len; offset++) {
            int index = (start + offset) % len;
            if (this.wakeIdle(index)) {
                return;
            }
        }
    }

    private boolean wakeIdle(int index) {
        Thread idle = this.idleWorkers.get(index);
        if (idle != null && this.idleWorkers.compareAndSet(index, idle, null)) {
            LockSupport.unpark(idle);
            return true;
        }
        return false;
    }

    private static final class TaskFuture<T> extends BasicFuture<T> {
        private volatile TaskWorker<T> worker;

        private TaskFuture(TaskWorker<T> worker) {
            this.worker = worker;
        }

        @Override
        public boolean completed(T result) {
            try {
                return super.completed(result);
            } finally {
                if (isDone()) {
                    this.worker = null;
                }
            }
        }

        @Override
        public boolean failed(Throwable cause) {
            try {
                return super.failed(cause);
            } finally {
                if (isDone()) {
                    this.worker = null;
                }
            }
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            TaskWorker<T> pending = this.worker;
            try {
                return super.cancel(false);
            } finally {
                if (isDone()) {
                    this.worker = null;
                }
                if (isCancelled() && pending != null) {
                    pending.executor.cancelTask(pending);
                }
            }
        }
    }

    private static class TaskWorker<T> implements Runnable {
        private final SoTaskExecutor     executor;
        private final DefaultSoTask      task;
        private final Future<T>          future;
        private final T                  result;
        private       ScheduledFuture<?> timeout;

        private final SoIoExecutor     io;
        private       RuntimeException dispatchFailure;

        public TaskWorker(SoTaskExecutor executor, DefaultSoTask task, T result, SoIoExecutor io) {
            this.io = io;
            this.executor = executor;
            this.task = task;
            this.future = new TaskFuture<>(this);
            this.result = result;
        }

        @Override
        public void run() {
            if (this.future.isDone()) {
                return;
            }
            if (this.dispatchFailure != null) {
                this.executor.failTask(this.future, this.dispatchFailure);
                return;
            }
            try {
                this.task.run();
                if (this.future.isDone()) {
                    return;
                }

                switch (task.getStatus()) {
                    case Continue:
                        this.executor.submitSoTask(this);
                        break;
                    case Finish:
                        this.future.completed(this.result);
                        break;
                    case Failed:
                        this.future.failed(this.task.getCause());
                        break;
                }
            } catch (Throwable e) {
                this.executor.failTask(this.future, e);
            }
        }

    }
}
