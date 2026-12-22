/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.timer.Timeout;
import net.hasor.cobble.concurrent.timer.Timer;
import net.hasor.cobble.concurrent.timer.TimerTask;
import net.hasor.cobble.logging.Logger;

/** One deadline queue for channel timeouts and delayed worker or I/O tasks. */
final class SoTimer implements Timer {
    private static final Logger                      logger  = Logger.getLogger(SoTimer.class);
    private final        ScheduledThreadPoolExecutor scheduler;
    private final        SoTaskExecutor              workers;
    private final        Set<Deadline>               pending = new HashSet<>();
    private              boolean                     stopped;

    SoTimer(ThreadFactory factory, SoTaskExecutor workers) {
        this.workers = workers;
        this.scheduler = new ScheduledThreadPoolExecutor(1, factory);
        this.scheduler.setRemoveOnCancelPolicy(true);
        this.scheduler.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    ScheduledFuture<?> schedule(Runnable dispatch, long delay, TimeUnit unit) {
        return this.scheduler.schedule(dispatch, delay, unit);
    }

    void shutdownScheduler() {
        this.scheduler.shutdown();
    }

    @Override
    public synchronized Timeout newTimeout(TimerTask task, long delay, TimeUnit unit) {
        if (this.stopped) {
            throw new IllegalStateException("Timer stopped");
        }
        Deadline deadline = new Deadline(Objects.requireNonNull(task, "task"));
        deadline.future = schedule(deadline::expire, delay, unit);
        this.pending.add(deadline);
        return deadline;
    }

    @Override
    public synchronized Set<Timeout> stop() {
        // Timeout.timer().stop() must not shut down transport retries on the shared scheduler.
        this.stopped = true;
        if (this.pending.isEmpty()) {
            return Set.of();
        }
        Set<Timeout> cancelled = new HashSet<>(this.pending);
        cancelled.forEach(Timeout::cancel);
        return cancelled;
    }

    private final class Deadline implements Timeout {
        private final    TimerTask          task;
        private          ScheduledFuture<?> future;
        private volatile boolean            expired;
        private volatile boolean            cancelled;

        Deadline(TimerTask task) {
            this.task = task;
        }

        void expire() {
            synchronized (SoTimer.this) {
                if (!pending.remove(this)) {
                    return;
                }
                this.future = null;
                this.expired = true;
                // close() stops deadlines under this lock before it stops accepting work.
                workers.enqueueDue(this::runTask);
            }
        }

        private void runTask() {
            try {
                this.task.run(this);
            } catch (Exception error) {
                logger.error("Scheduled task failed", error);
            }
        }

        @Override
        public boolean cancel() {
            synchronized (SoTimer.this) {
                if (!pending.remove(this)) {
                    return false;
                }
                this.cancelled = true;
                this.future.cancel(false);
                this.future = null;
                return true;
            }
        }

        @Override
        public Timer timer() {
            return SoTimer.this;
        }

        @Override
        public TimerTask task() {
            return this.task;
        }

        @Override
        public boolean isExpired() {
            return this.expired;
        }

        @Override
        public boolean isCancelled() {
            return this.cancelled;
        }
    }
}
