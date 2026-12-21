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
 * Neta pipeline and subscription tasks.
 * <h3>Architecture</h3>
 * <ul>
 *   <li>Worker tasks are added to one lock-free {@link ConcurrentLinkedQueue} shared by all worker threads.</li>
 *   <li>When the queue is empty, workers suspend through {@link LockSupport#park}, avoiding the
 *       extra overhead of condition variables or blocking queues.</li>
 *   <li>When a task is submitted, the dispatcher claims and wakes at most <b>one idle</b> worker.
 *       A worker registers before checking the queue again, so an enqueue cannot be lost between
 *       the empty check and parking. Busy workers, including blocking transport callbacks, are
 *       never selected instead of an available idle worker.</li>
 *   <li>Delayed tasks use a deadline scheduler which only queues work; task bodies run on
 *       their original worker or I/O executor. Cancellation removes pending work without interrupting a running body.</li>
 * </ul>
 * <h3>Shutdown</h3>
 * {@link #close()} first clears the running flag, then wakes all worker threads, and waits up to
 * three seconds for each thread to drain gracefully. If tasks still remain, they continue running
 * on the calling thread so work is not silently dropped. Pending delayed tasks are cancelled
 * and their futures fail without waiting for their deadlines.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-10-09
 * @see SoContextService
 */
class SoTaskExecutor implements Closeable {
    private static final Logger                      logger       = Logger.getLogger(SoTaskExecutor.class);
    private final        NetConfig                   config;
    private final        ScheduledThreadPoolExecutor timer;
    private final        Queue<Runnable>             tasks;
    private final        Set<TaskWorker<?>>          delayedTasks = new HashSet<>();

    private final AtomicBoolean                runTag;
    private final Thread[]                     workerThreads;
    private final AtomicReferenceArray<Thread> idleWorkers;
    private final AtomicInteger                wakeIndex;

    SoTaskExecutor(NetConfig config, ClassLoader classLoader, SoThreadFactory soThreadFactory, int taskThreads) {
        this.config = config;
        this.timer = new ScheduledThreadPoolExecutor(1, soThreadFactory.newFactory(classLoader, "Neta-TaskTimer-%s"));
        this.timer.setRemoveOnCancelPolicy(true);
        this.timer.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);

        this.tasks = new ConcurrentLinkedQueue<>();
        this.runTag = new AtomicBoolean(false);
        this.workerThreads = new Thread[taskThreads];
        this.idleWorkers = new AtomicReferenceArray<>(taskThreads);
        this.wakeIndex = new AtomicInteger(0);

        if (this.runTag.compareAndSet(false, true)) {
            ThreadFactory workerThreadFactory = soThreadFactory.newFactory(classLoader, "Neta-Worker-%s");
            for (int i = 0; i < taskThreads; i++) {
                int workerIndex = i;
                this.workerThreads[i] = workerThreadFactory.newThread(() -> this.doWork(workerIndex));
                this.workerThreads[i].start();
            }
        }
    }

    public void close() {
        this.runTag.set(false);

        List<TaskWorker<?>> delayed;
        synchronized (this.delayedTasks) {
            delayed = new ArrayList<>(this.delayedTasks);
            this.delayedTasks.clear();
            for (TaskWorker<?> worker : delayed)
                worker.timeout.cancel(false);
        }

        this.timer.shutdown();
        // Future listeners may reenter the executor; never invoke them under the registry lock.
        for (TaskWorker<?> worker : delayed) {
            this.failTask(worker.future, this.rejectedTask());
        }

        // wake up workers without interrupting, let them drain remaining tasks gracefully
        for (Thread thread : this.workerThreads) {
            LockSupport.unpark(thread);
        }

        for (Thread thread : this.workerThreads) {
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

        // safety drain: run any tasks still remaining after workers exit
        Runnable remaining;
        while ((remaining = this.tasks.poll()) != null) {
            this.runTask(remaining);
        }

        if (this.config.isPrintLog()) {
            logger.info("workerThread closed.");
        }
    }

    // One-shot receive continuations own a buffer until they run. Never cancel an
    // accepted continuation, including when close races admission.
    boolean tryExecute(Runnable action) {
        if (!this.runTag.get()) {
            return false;
        }
        this.tasks.add(action);
        // Shutdown may have finished draining between admission and enqueue.
        if (!this.runTag.get() && this.tasks.remove(action)) {
            return false;
        }
        this.wakeUp();
        return true;
    }

    private void runTask(Runnable action) {
        try {
            action.run();
        } catch (Throwable failure) {
            logger.error("Receive continuation failed", failure);
        }
    }

    private void doWork(int workerIndex) {
        while (this.runTag.get()) {
            Runnable poll = this.tasks.poll();
            if (poll != null) {
                this.runTask(poll);
            } else {
                Thread worker = Thread.currentThread();
                this.idleWorkers.set(workerIndex, worker);
                try {
                    // Register before checking again: an enqueue either supplies work here or wakes this worker.
                    poll = this.tasks.poll();
                    if (poll != null) {
                        this.idleWorkers.set(workerIndex, null);
                        this.runTask(poll);
                    } else if (this.runTag.get()) {
                        LockSupport.park();
                        if (worker.isInterrupted()) {
                            logger.warn("task thread interrupted, (" + worker.getName() + ")");
                            return;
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
            this.runTask(poll);
        }

        if (this.config.isPrintLog()) {
            logger.info("task thread exit, (" + Thread.currentThread().getName() + ")");
        }
    }

    public <T> Future<T> submitSoTask(DefaultSoTask task, T result) {
        return this.submitSoTask(task, result, null);
    }

    <T> Future<T> submitSoTask(DefaultSoTask task, T result, Executor io) {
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
                        worker.timeout = this.timer.schedule(() -> this.activateDelayed(worker), delayTime, worker.task.getDelayUnit());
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
            }
            this.tasks.remove(worker);
        }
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
        }
        this.enqueue(worker);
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

    private void wakeUp() {
        int len = this.workerThreads.length;
        int start = (this.wakeIndex.getAndIncrement() & 0x7FFFFFFF) % len;

        for (int offset = 0; offset < len; offset++) {
            int index = (start + offset) % len;
            Thread idle = this.idleWorkers.get(index);
            if (idle != null && this.idleWorkers.compareAndSet(index, idle, null)) {
                LockSupport.unpark(idle);
                return;
            }
        }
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

        private final Executor io;

        public TaskWorker(SoTaskExecutor executor, DefaultSoTask task, T result, Executor io) {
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
