/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.function.Function;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * One logical write request carrying one or more {@link ByteBuf} fragments plus a completion
 * {@link Future} used to notify the caller when sending finishes.
 * <p>Neta supports <em>gather I/O</em>: a single {@code SoSndData} can reference multiple
 * {@link ByteBuf} fragments and consume them sequentially through {@link #transferTo}. This avoids
 * extra copies when an application assembles multipart messages such as a fixed-length header plus
 * a variable-length payload.</p>
 * <p>A single transport consumer transfers the data. Completion and queue purge may race that
 * consumer: the first terminal result wins, and copying retains ownership until it returns.
 * Future callbacks and resource release run outside the lifecycle lock.</p>
 * <p>On success, the {@link Future} completes with the associated {@link NetChannel}. On failure,
 * it completes with a subtype of {@link SoSndException}, making it convenient to register send
 * completion callbacks:</p>
 * <pre>
 * channel.write(buf).onComplete(result -&gt; {
 *     if (result.isSuccess()) { log.debug("sent"); }
 *     else { log.error("send failed", result.cause()); }
 * });
 * </pre>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 * @see SoSndContext
 */
public class SoSndData {
    private final    long               dataSize;
    private final    Object[]           data;
    private final    Future<NetChannel> future;
    private final    NetChannel         result;
    private volatile int                readIdx;
    private          int                completionState;
    private          boolean            transferring;
    private          Throwable          failure;
    private          SoSndContext       queuedContext;

    SoSndData(long sendSize, Object[] data, Future<NetChannel> future, NetChannel result) {
        this.dataSize = sendSize;
        this.data = data;
        this.future = future;
        this.result = result;
        this.readIdx = 0;
    }

    synchronized void queued(SoSndContext context) {
        if (this.queuedContext != null || this.completionState != 0) {
            throw new IllegalStateException("send data is already queued or completed");
        }

        context.dataQueued(this.dataSize);
        this.queuedContext = context;
    }

    /**
     * Return the total size of the current data packet.
     */
    public long getDataSize() {
        return this.dataSize;
    }

    /**
     * Return whether the current data packet still contains readable data.
     */
    public synchronized boolean hasReadable() {
        return this.completionState == 0 && this.readIdx < this.data.length;
    }

    /**
     * Copy packet content into the destination buffer.
     */
    public int transferTo(ByteBuffer dst) {
        return this.transferTo(dst, null);
    }

    /** Borrow a transport-specific payload only while its enclosing message is protected from queue purge. */
    public int transferTo(ByteBuffer dst, Function<Object, ByteBuf> unwrap) {
        if (!this.beginTransfer()) {
            return 0;
        }

        try {
            int len = 0;
            do {
                Object raw = this.data[this.readIdx];
                ByteBuf srcBuf = raw instanceof ByteBuf buf ? buf : unwrap == null ? null : unwrap.apply(raw);
                if (srcBuf == null) {
                    throw new ClassCastException("SoSndData element at index " + this.readIdx + " is " + (raw == null ? "null" : raw.getClass().getName()) + ", expected ByteBuf. Ensure the protocol pipeline encodes all data to ByteBuf.");
                }

                len += srcBuf.readBuffer(dst);
                srcBuf.markReader();
                if (srcBuf.readableBytes() == 0) {
                    this.readIdx++;
                }
            } while (this.hasReadable() && dst.hasRemaining());

            return len;
        } finally {
            this.endTransfer();
        }
    }

    /**
     * Return the next data fragment as a raw byte array and advance the read cursor.
     * Returns {@code null} when all fragments have been consumed.
     */
    public byte[] transferPull() {
        if (!this.beginTransfer()) {
            return null;
        }

        try {
            Object raw = this.data[this.readIdx];
            if (!(raw instanceof ByteBuf srcBuf)) {
                throw new ClassCastException("SoSndData element at index " + this.readIdx + " is " + (raw == null ? "null" : raw.getClass().getName()) + ", expected ByteBuf. Ensure the protocol pipeline encodes all data to ByteBuf.");
            }

            byte[] bytes = srcBuf.asByteArray();

            srcBuf.skipReadableBytes(bytes.length);
            srcBuf.markReader();
            return bytes;
        } finally {
            this.readIdx++;
            this.endTransfer();
        }
    }

    /**
     * Return the next raw data element, usually a {@link ByteBuf}, without copying and advance the read cursor.
     * Returns {@code null} when all elements have been consumed. The returned object is borrowed;
     * it remains owned by this send request until completion or failure.
     */
    public Object transferTake() {
        return this.transferTake(false);
    }

    /** Transfer ownership of a fragment to the caller instead of releasing it on send completion. */
    public Object takeOwned() {
        return this.transferTake(true);
    }

    private Object transferTake(boolean detach) {
        if (!this.beginTransfer()) {
            return null;
        }

        try {
            Object fragment = this.data[this.readIdx];
            if (detach) {
                this.data[this.readIdx] = null;
            }
            return fragment;
        } finally {
            this.readIdx++;
            this.endTransfer();
        }
    }

    /**
     * Mark sending as successful, complete the callback Future, and release all {@link ByteBuf} fragments.
     */
    public void completed() {
        this.finish(1, null);
    }

    /**
     * Mark sending as failed, propagate {@code e} to the completion Future, and release all {@link ByteBuf} fragments.
     * @param e failure cause
     */
    public void failed(Throwable e) {
        this.finish(2, e);
    }

    private synchronized boolean beginTransfer() {
        if (!this.hasReadable()) {
            return false;
        }
        if (this.transferring) {
            throw new IllegalStateException("Concurrent send-data transfer");
        }

        this.transferring = true;
        return true;
    }

    private void endTransfer() {
        boolean complete;
        synchronized (this) {
            this.transferring = false;
            complete = this.completionState != 0;
        }
        if (complete) {
            this.completeAndRelease();
        }
    }

    private void finish(int state, Throwable error) {
        synchronized (this) {
            if (this.completionState != 0) {
                return;
            }

            this.completionState = state;
            this.failure = error;
            // Queue purge may race a copy, or be invoked reentrantly from it.
            if (this.transferring) {
                return;
            }
        }
        this.completeAndRelease();
    }

    private void completeAndRelease() {
        try {
            if (this.completionState == 1) {
                this.future.completed(this.result);
            } else {
                this.future.failed(this.failure);
            }
        } finally {
            try {
                for (Object buf : this.data) {
                    SoUtils.release(buf);
                }
            } finally {
                // A transport may dequeue before completing a multi-fragment delivery.
                if (this.queuedContext != null) {
                    this.queuedContext.dataCompleted(this.dataSize);
                }
            }
        }
    }

    @Override
    public String toString() {
        return "ChannelID " + this.result.getChannelId() + ", " + Arrays.toString(this.data);
    }
}
