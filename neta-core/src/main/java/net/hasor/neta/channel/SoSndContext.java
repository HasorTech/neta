/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.logging.Logger;

/**
 * Per-channel outbound queue that temporarily stores {@link SoSndData} waiting to be sent.
 * <h3>Thread model: multiple producers, single consumer</h3>
 * Application threads, any thread, enqueue through {@link #offer(SoSndData)}.
 * One I/O or completion-handler thread dequeues through {@link #peekData()} and {@link #popData()}.
 * The underlying {@link ConcurrentLinkedQueue} provides queue memory visibility. Byte accounting
 * and watermark waiters use this context's monitor; completion callbacks run outside that monitor.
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
    private static final Logger                        logger        = Logger.getLogger(SoSndContext.class);
    private final        Queue<SoSndData>              wQueue        = new ConcurrentLinkedQueue<>();
    private final        AtomicInteger                 pending       = new AtomicInteger();
    private final        NetChannel                    owner;
    private              long                          pendingBytes;
    private              long                          lowWatermark;
    private              long                          highWatermark = Long.MAX_VALUE;
    private              boolean                       writable      = true;
    private              boolean                       closed;
    private              List<BasicFuture<NetChannel>> writableWaiters;

    /** Creates an output queue with no channel-bound writable result. */
    public SoSndContext() {
        this(null);
    }

    SoSndContext(NetChannel owner) {
        this.owner = owner;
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
        if (this.pendingBytes >= this.highWatermark) {
            this.writable = false;
        }
    }

    void dataCompleted(long bytes) {
        List<BasicFuture<NetChannel>> ready;
        synchronized (this) {
            this.pendingBytes -= bytes;
            this.pending.decrementAndGet();
            if (this.pendingBytes <= this.lowWatermark) {
                this.writable = true;
            }
            ready = takeWritableWaiters();
        }
        completeWaiters(ready, null);
    }

    synchronized long pendingBytes() {
        return this.pendingBytes;
    }

    synchronized boolean isWritable() {
        return !this.closed && this.writable;
    }

    void setWatermarks(long low, long high) {
        if (low < 0 || high <= low) {
            throw new IllegalArgumentException("require 0 <= low < high");
        }

        List<BasicFuture<NetChannel>> ready;
        synchronized (this) {
            this.lowWatermark = low;
            this.highWatermark = high;
            if (this.pendingBytes >= high) {
                this.writable = false;
            } else if (this.pendingBytes <= low) {
                this.writable = true;
            }
            ready = takeWritableWaiters();
        }

        // A completion listener can re-enter the channel, so invoke it outside the watermark lock.
        completeWaiters(ready, null);
    }

    Future<NetChannel> whenWritable() {
        BasicFuture<NetChannel> result = new WritableFuture(this);
        boolean fail;
        synchronized (this) {
            fail = this.closed || this.owner != null && this.owner.isClose();
            if (!fail && !this.writable) {
                if (this.writableWaiters == null) {
                    this.writableWaiters = new ArrayList<>();
                }
                this.writableWaiters.add(result);
                return result;
            }
        }

        if (fail) {
            result.failed(new SoCloseException("the channel is closed."));
        } else {
            result.completed(this.owner);
        }
        return result;
    }

    void closeWritableWaiters() {
        List<BasicFuture<NetChannel>> waiting;
        synchronized (this) {
            this.closed = true;
            waiting = this.writableWaiters;
            this.writableWaiters = null;
        }
        completeWaiters(waiting, new SoCloseException("the channel is closed."));
    }

    private List<BasicFuture<NetChannel>> takeWritableWaiters() {
        if (this.closed || !this.writable) {
            return null;
        }

        List<BasicFuture<NetChannel>> ready = this.writableWaiters;
        this.writableWaiters = null;
        return ready;
    }

    private void completeWaiters(List<BasicFuture<NetChannel>> waiting, Throwable cause) {
        if (waiting == null) {
            return;
        }
        for (BasicFuture<NetChannel> future : waiting) {
            try {
                boolean isClosed;
                synchronized (this) {
                    isClosed = this.closed || this.owner != null && this.owner.isClose();
                }
                if (cause != null) {
                    future.failed(cause);
                } else if (isClosed) {
                    future.failed(new SoCloseException("the channel is closed."));
                } else {
                    future.completed(this.owner);
                }
            } catch (Throwable failure) {
                logger.error("send writable listener failed.", failure);
            }
        }
    }

    private static final class WritableFuture extends BasicFuture<NetChannel> {
        private volatile SoSndContext context;

        private WritableFuture(SoSndContext context) {
            this.context = context;
        }

        @Override
        public boolean completed(NetChannel result) {
            try {
                return super.completed(result);
            } finally {
                detach();
            }
        }

        @Override
        public boolean failed(Throwable cause) {
            try {
                return super.failed(cause);
            } finally {
                detach();
            }
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            try {
                return super.cancel(mayInterruptIfRunning);
            } finally {
                detach();
            }
        }

        private void detach() {
            // User listeners may throw Error before final listeners run.
            SoSndContext previous = this.context;
            this.context = null;
            if (previous != null) {
                synchronized (previous) {
                    if (previous.writableWaiters != null) {
                        previous.writableWaiters.remove(this);
                    }
                }
            }
        }
    }

    boolean hasPendingData() {
        return this.pending.get() != 0;
    }

    /** Return whether the send queue is empty. */
    public boolean isEmpty() {
        return this.wQueue.isEmpty();
    }
}
