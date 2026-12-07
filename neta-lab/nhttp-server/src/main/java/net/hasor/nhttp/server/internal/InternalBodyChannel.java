/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.nhttp.server.internal;
import java.util.ArrayDeque;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import net.hasor.neta.channel.DefaultSoTask;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.codec.http.HttpContent;
import net.hasor.neta.codec.http.HttpProtocolException;
import net.hasor.neta.codec.http.LastHttpContent;
import net.hasor.nhttp.server.connector.BackpressureStrategy;
import net.hasor.nhttp.server.connector.BodyChannel;

/**
 * IO-thread to worker-thread body channel backed by a bounded queue.
 *
 * <h3>Threading model</h3>
 * <ul>
 *   <li><b>Producer</b> (IO thread): calls {@link #offer} for each incoming
 *       {@link HttpContent} chunk.</li>
 *   <li><b>Consumer</b> (worker thread): calls {@link #read} to receive chunks one
 *       at a time until {@link #isComplete()} is true or {@code null} is returned
 *       (timeout / channel closed).</li>
 * </ul>
 *
 * <h3>Back-pressure</h3>
 * When the queue is full the configured {@link BackpressureStrategy} is invoked.
 * Admission borrows the upstream chunk without taking ownership. Bounded waiting leaves
 * it in the protocol queue; consumption and deadline expiry wake the owning pipeline.
 * {@link #offer} only transfers an admitted chunk into this queue and never waits.
 *
 * @author 赵永春 (zyc@hasor.net)
 */
public class InternalBodyChannel implements BodyChannel {
    private final    int                     capacity;
    private final    BackpressureStrategy    strategy;
    private final    NetChannel              channel;
    private final    ReentrantLock           lock      = new ReentrantLock();
    private final    Condition               available = this.lock.newCondition();
    // Queue contents and terminal state share the same lock.
    private          ArrayDeque<HttpContent> queue;
    private          boolean                 complete;
    private          boolean                 closed;
    private volatile HttpProtocolException   failure;
    private          long                    waitDeadline;
    private          Runnable                resume;
    private          WaitDeadlineTask        deadlineTask;

    public enum Admission {
        READY,
        WAITING,
        REJECTED
    }

    public InternalBodyChannel(int capacity, BackpressureStrategy strategy, NetChannel channel) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be > 0");
        }

        this.capacity = capacity;
        this.queue = new ArrayDeque<>(capacity);
        this.strategy = Objects.requireNonNull(strategy, "strategy");
        this.channel = channel;
    }

    // -------------------------------------------------------------------------
    // Producer side (IO thread)
    // -------------------------------------------------------------------------

    /**
     * Enqueues an {@link HttpContent} chunk. Called by the IO thread.
     *
     * @param content the chunk to enqueue (ownership is transferred on success;
     *                the chunk is released on failure)
     * @return {@code true} if the chunk was accepted (or the channel is already
     *         closed, in which case the chunk is silently discarded);
     *         {@code false} if the queue is full. Streaming producers first call
     *         {@link #admit} while the chunk is still owned by their upstream queue.
     */
    public boolean offer(HttpContent content) {
        Objects.requireNonNull(content, "content");
        boolean accepted = false;
        this.lock.lock();
        try {
            if (this.closed) {
                return true;
            }
            if (this.queue.size() < this.capacity) {
                clearWait();
                enqueue(content);
                accepted = true;
                return true;
            }

            return false;
        } finally {
            this.lock.unlock();
            if (!accepted) {
                content.release();
            }
        }
    }

    private void enqueue(HttpContent content) {
        this.queue.addLast(content);
        if (content instanceof LastHttpContent) {
            this.complete = true;
        }
        this.available.signalAll();
    }

    // -------------------------------------------------------------------------
    // Consumer side (worker thread)
    // -------------------------------------------------------------------------

    /**
     * Retrieves the next chunk, waiting up to {@code timeout} {@link TimeUnit}s.
     * Returns {@code null} if the timeout expires, the channel is closed, or the
     * body is already complete. A connector rejection throws its original HTTP failure.
     */
    @Override
    public HttpContent read(long timeout, TimeUnit unit) throws InterruptedException {
        long remaining = unit.toNanos(timeout);
        Runnable wakeup = null;
        HttpContent content = null;
        this.lock.lockInterruptibly();
        try {
            while (!this.closed && !this.complete && this.queue.isEmpty()) {
                if (remaining <= 0) {
                    return null;
                }
                remaining = this.available.awaitNanos(remaining);
            }
            checkFailure();
            content = this.closed ? null : this.queue.pollFirst();
            if (content != null && this.resume != null) {
                wakeup = this.resume;
                clearWait();
            }
            return content;
        } finally {
            this.lock.unlock();
            if (wakeup != null) {
                try {
                    wakeup.run();
                } catch (RuntimeException | Error failure) {
                    if (content != null) {
                        try {
                            content.release();
                        } catch (RuntimeException | Error cleanup) {
                            if (cleanup != failure) {
                                failure.addSuppressed(cleanup);
                            }
                        }
                    }
                    throw failure;
                }
            }
        }
    }

    /**
     * Returns {@code true} when the terminal {@link LastHttpContent} has been
     * enqueued <em>and</em> the queue has been drained by the consumer.
     */
    @Override
    public boolean isComplete() {
        this.lock.lock();
        try {
            return this.complete && (this.closed || this.queue.isEmpty());
        } finally {
            this.lock.unlock();
        }
    }

    boolean isClosed() {
        this.lock.lock();
        try {
            return this.closed;
        } finally {
            this.lock.unlock();
        }
    }

    /** The connector's terminal rejection cause, also used to preserve response ownership. */
    public HttpProtocolException failure() {
        return this.failure;
    }

    /** Rejects the input and wakes its reader with the original HTTP status. */
    public void fail(HttpProtocolException failure) {
        close(Objects.requireNonNull(failure, "failure"));
    }

    private void checkFailure() {
        HttpProtocolException failure = this.failure;
        if (failure != null) {
            throw failure;
        }
    }

    /**
     * Closes this channel. Pending chunks are released. Subsequent {@link #read}
     * calls return {@code null} unless a rejection cause was recorded; subsequent {@link #offer} calls are silently
     * discarded (to avoid double-release on the IO thread).
     */
    @Override
    public void close() {
        close(null);
    }

    private void close(HttpProtocolException failure) {
        ArrayDeque<HttpContent> discarded;
        Runnable wakeup;
        this.lock.lock();
        try {
            if (failure != null && this.failure == null) {
                this.failure = failure;
            }
            if (this.closed) {
                return;
            }

            this.closed = true;
            wakeup = this.resume;
            clearWait();
            if (this.deadlineTask != null) {
                this.deadlineTask.owner = null;
                this.deadlineTask = null;
            }
            discarded = this.queue;
            this.queue = null;
            this.available.signalAll();
        } finally {
            this.lock.unlock();
        }

        // Releasing HTTP/2 content can return flow-control credit; do not hold the queue lock.
        Throwable cleanupFailure = null;
        HttpContent item;
        while ((item = discarded.pollFirst()) != null) {
            try {
                item.release();
            } catch (RuntimeException | Error thrown) {
                if (cleanupFailure == null) {
                    cleanupFailure = thrown;
                } else if (cleanupFailure != thrown) {
                    cleanupFailure.addSuppressed(thrown);
                }
            }
        }

        if (wakeup != null) {
            try {
                wakeup.run();
            } catch (RuntimeException | Error thrown) {
                if (cleanupFailure == null) {
                    cleanupFailure = thrown;
                } else if (cleanupFailure != thrown) {
                    cleanupFailure.addSuppressed(thrown);
                }
            }
        }
        if (cleanupFailure instanceof Error) {
            throw (Error) cleanupFailure;
        }
        if (cleanupFailure != null) {
            throw (RuntimeException) cleanupFailure;
        }
    }

    /**
     * Checks admission without consuming or releasing the borrowed chunk. The producer must
     * keep WAITING data in its bounded upstream queue. The callback factory is called once
     * per wait, and its callback runs when admission can be checked again.
     * There is one producer; a READY result remains valid until its subsequent offer.
     */
    public Admission admit(HttpContent content, Supplier<Runnable> onWait) {
        this.lock.lock();
        try {
            if (this.closed || this.queue.size() < this.capacity) {
                clearWait();
                return Admission.READY;
            }
            if (this.resume != null) {
                return System.nanoTime() - this.waitDeadline >= 0 ? Admission.REJECTED : Admission.WAITING;
            }
        } finally {
            this.lock.unlock();
        }

        // A custom strategy can call back into the channel. Recheck capacity under the lock afterwards.
        BackpressureStrategy.Decision decision = Objects.requireNonNull(this.strategy.onQueueFull(this.channel, content), "decision");
        WaitDeadlineTask schedule = null;
        this.lock.lock();
        try {
            if (this.closed || this.queue.size() < this.capacity) {
                return Admission.READY;
            }
            if (decision.maxWaitMillis() == 0) {
                return Admission.REJECTED;
            }

            this.resume = Objects.requireNonNull(onWait.get(), "resume");
            this.waitDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(decision.maxWaitMillis());
            if (this.deadlineTask != null && this.waitDeadline - this.deadlineTask.wakeDeadline < 0) {
                // A custom strategy may shorten its next wait; the old timer cannot wake earlier.
                this.deadlineTask.owner = null;
                this.deadlineTask = null;
            }
            if (this.deadlineTask == null) {
                schedule = new WaitDeadlineTask(this, (int) decision.maxWaitMillis());
                this.deadlineTask = schedule;
            }
        } finally {
            this.lock.unlock();
        }

        if (schedule != null) {
            WaitDeadlineTask task = schedule;
            ((SoContextService) this.channel.getContext()).submitSoTask(task, null).onFailed(f -> task.schedulingFailed());
        }
        return Admission.WAITING;
    }

    private void clearWait() {
        this.resume = null;
        this.waitDeadline = 0;
    }

    private static final class WaitDeadlineTask extends DefaultSoTask {
        private volatile InternalBodyChannel owner;
        private          long                wakeDeadline;

        private WaitDeadlineTask(InternalBodyChannel owner, int delayMillis) {
            this.owner = owner;
            this.wakeDeadline = owner.waitDeadline;
            delayTask(delayMillis, TimeUnit.MILLISECONDS);
        }

        private void schedulingFailed() {
            InternalBodyChannel body = this.owner;
            if (body == null) {
                return;
            }

            Runnable wakeup;
            body.lock.lock();
            try {
                if (body.deadlineTask != this) {
                    this.owner = null;
                    return;
                }

                body.waitDeadline = System.nanoTime();
                wakeup = body.resume;
                body.deadlineTask = null;
                this.owner = null;
            } finally {
                body.lock.unlock();
            }
            if (wakeup != null) {
                wakeup.run();
            }
        }

        @Override
        protected void doWork(int retryCnt) {
            InternalBodyChannel body = this.owner;
            if (body == null) {
                finishTask();
                return;
            }

            Runnable wakeup = null;
            body.lock.lock();
            try {
                if (body.deadlineTask != this) {
                    this.owner = null;
                    finishTask();
                    return;
                }

                if (!body.closed && body.resume != null) {
                    long remaining = body.waitDeadline - System.nanoTime();
                    if (remaining > 0) {
                        this.wakeDeadline = body.waitDeadline;
                        delayTask((int) Math.min(Integer.MAX_VALUE, Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining))), TimeUnit.MILLISECONDS);
                        return;
                    }

                    wakeup = body.resume;
                }
                body.deadlineTask = null;
                this.owner = null;
                finishTask();
            } finally {
                body.lock.unlock();
            }
            if (wakeup != null) {
                wakeup.run();
            }
        }
    }
}
