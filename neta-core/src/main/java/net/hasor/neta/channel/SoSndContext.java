/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.logging.Logger;

/**
 * Per-channel outbound queue that temporarily stores {@link SoSndData} waiting to be sent.
 * <h3>Thread model: multiple producers, single consumer</h3>
 * Application threads, any thread, enqueue through {@link #offer(SoSndData)}.
 * One I/O or completion-handler thread dequeues through {@link #peekData()} and {@link #popData()}.
 * The underlying {@link ConcurrentLinkedQueue} provides queue memory visibility.
 * <h3>Channel close</h3>
 * If data still remains in the queue when the channel is torn down, the framework calls
 * {@link #purge(Throwable)} to complete each entry's
 * {@link net.hasor.cobble.concurrent.future.Future} exceptionally, typically with
 * {@link SoUnfinishedSndException}, so callers do not lose send results silently.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 * @see SoSndData
 * @see SoUnfinishedSndException
 */
public class SoSndContext {
    private static final Logger           logger  = Logger.getLogger(SoSndContext.class);
    private final        Queue<SoSndData> wQueue  = new ConcurrentLinkedQueue<>();
    private final        AtomicInteger    pending = new AtomicInteger();
    private final        AtomicBoolean    writing = new AtomicBoolean();
    private              long             pendingBytes;
    private              long             lowWatermark;
    private              long             highWatermark;
    private volatile     boolean          backpressured;
    private              Runnable         onWritable;

    /** Acquire the single consumer without changing the caller's execution thread. */
    public boolean tryStartWrite() {
        return !this.isEmpty() && this.writing.compareAndSet(false, true);
    }

    public boolean isWriting() {
        return this.writing.get();
    }

    /** Release before rechecking so a concurrent enqueue cannot miss the next write. */
    public boolean finishWrite() {
        this.writing.set(false);
        return !this.isEmpty();
    }

    /** A concurrent close may already have purged the accepted head. */
    public void completeHead(SoSndData expected) {
        SoSndData removed = this.popData();
        if (removed == expected) {
            expected.completed();
        } else if (removed != null) {
            removed.failed(new SoUnfinishedSndException("channel closed before pending data was sent."));
        }
    }

    boolean isBackpressured() {
        return this.backpressured;
    }

    void setWatermarks(long low, long high, Runnable onWritable) {
        if (low < 0 || high < 0 || (high != 0 && low >= high) || (high == 0 && low != 0)) {
            throw new IllegalArgumentException("Expected 0 <= low < high, or (0, 0) to disable");
        }
        boolean resume;
        synchronized (this) {
            this.lowWatermark = low;
            this.highWatermark = high;
            this.onWritable = onWritable;
            boolean previous = this.backpressured;
            this.backpressured = high > 0 && (this.pendingBytes >= high || previous && this.pendingBytes > low);
            resume = previous && !this.backpressured;
        }
        if (resume) {
            onWritable.run();
        }
    }

    /**
     * Pop one data item from the send queue.
     */
    public SoSndData popData() {
        return this.wQueue.poll();
    }

    /** Purge data that has not been sent yet. */
    public void purge(Throwable e) {
        SoSndData data;
        do {
            data = this.wQueue.poll();
            if (data != null) {
                if (e == null) {
                    e = new SoUnfinishedSndException("channel closed before pending data was sent.");
                }

                try {
                    data.failed(e);
                } catch (Throwable error) {
                    logger.error("send shutdown listener failed.", error);
                }
            }
        } while (data != null);
    }

    /** Peek at the head element of the send queue without removing it. */
    public SoSndData peekData() {
        return this.wQueue.peek();
    }

    /** Add pending data to the send queue. */
    public void offer(SoSndData sndData) {
        sndData.queued(this);
        this.wQueue.offer(sndData);
    }

    synchronized void dataQueued(long bytes) {
        if (bytes < 0) {
            throw new IllegalArgumentException("negative send size");
        }

        this.pendingBytes = Math.addExact(this.pendingBytes, bytes);
        this.pending.incrementAndGet();
        if (this.highWatermark > 0 && this.pendingBytes >= this.highWatermark) {
            this.backpressured = true;
        }
    }

    void dataCompleted(long bytes) {
        Runnable resume;
        synchronized (this) {
            this.pendingBytes -= bytes;
            this.pending.decrementAndGet();
            if (!this.backpressured || this.pendingBytes > this.lowWatermark) {
                return;
            }
            this.backpressured = false;
            resume = this.onWritable;
        }
        resume.run();
    }

    synchronized long pendingBytes() {
        return this.pendingBytes;
    }

    boolean hasPendingData() {
        return this.pending.get() != 0;
    }

    /** Return whether the send queue is empty. */
    public boolean isEmpty() {
        return this.wQueue.isEmpty();
    }
}