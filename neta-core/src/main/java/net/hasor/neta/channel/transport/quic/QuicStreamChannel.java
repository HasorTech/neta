/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetMonitor;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SoSubChannel;
import net.hasor.neta.codec.ssl.SslContext;

/**
 * QUIC stream-level channel with an independent pipeline, created and managed by its parent {@link QuicChannel}.
 * @author 赵永春 (zyc@hasor.net)
 * @see QuicChannel
 */
public class QuicStreamChannel extends NetChannel implements SoSubChannel {
    private final    long        streamId;
    private final    QuicChannel parent;
    private final    AtomicLong  maxDataSize;
    private volatile int         priority = 3;
    private volatile Runnable    pendingPeerFin;

    /**
     * Constructs a stream-level channel from an already created async stream channel.
     * <p>The transport owns the stream ID, and the parent connection owns its listener and context.
     */
    QuicStreamChannel(QuicChannel parent, QuicStreamChannelAsync asyncChannel, ProtoInitializer initializer, long initMaxDataSize) {
        this(parent, asyncChannel, initializer, initMaxDataSize, new QuicPipelineInitialization());
    }

    private QuicStreamChannel(QuicChannel parent, QuicStreamChannelAsync asyncChannel, ProtoInitializer initializer, long initMaxDataSize, QuicPipelineInitialization pipeline) {
        super(asyncChannel.getChannelId(), new NetMonitor(), parent.getListen(), pipeline, asyncChannel, parent.asyncChannel().getContext());
        this.streamId = asyncChannel.getStreamId();
        this.parent = parent;
        this.maxDataSize = new AtomicLong(initMaxDataSize);
        pipeline.configure(initializer, parent.getSslContext());
    }

    void abortInitialization() {
        ((QuicStreamChannelAsync) this.getAsyncChannel()).abortInitialization();
    }

    boolean receiveAdmissionClosed() {
        return this.isInputAdmissionClosed();
    }

    @Override
    protected void checkPendingRead() {
        if (this.pendingPeerFin != null && (isClose() || isInputClosed())) {
            completePeerFin();
        }
        this.parent.asyncChannel().resumePendingReads();
    }

    void markPeerInputReset() {
        ((QuicStreamChannelAsync) this.getAsyncChannel()).markPeerInputReset();
    }

    void endPeerInput(Runnable delivered) throws Throwable {
        notifyInputClosed();
        if (isClose() || isInputClosed()) {
            delivered.run();
            return;
        }
        // A decoder deferred EOF. Keep the stream alive until that decoder finishes or its channel closes.
        this.pendingPeerFin = delivered;
        onClose(ignored -> completePeerFin());
        if (isClose() || isInputClosed()) {
            completePeerFin();
        }
    }

    private void completePeerFin() {
        Runnable delivered;
        synchronized (this) {
            delivered = this.pendingPeerFin;
            this.pendingPeerFin = null;
        }
        if (delivered != null) {
            delivered.run();
        }
    }

    /**
     * Returns the QUIC stream ID bound to this channel.
     */
    public long getStreamId() {
        return this.streamId;
    }

    /** Sets this child channel's relative send priority (0 highest, 7 lowest). */
    public void setPriority(int priority) {
        if (priority < 0 || priority > 7) {
            throw new IllegalArgumentException("QUIC stream priority must be in 0..7");
        }
        this.priority = priority;
        this.parent.asyncChannel().updateStreamPriority(this.streamId, priority);
    }

    /** Returns this child channel's relative send priority. */
    public int getPriority() {
        return this.priority;
    }

    /**
     * Returns the effective data limit for the current stream.
     * <p>This value only increases through {@link #sendMaxDataSize(long)} or MAX_STREAM_DATA received from the peer.
     */
    public long getMaxDataSize() {
        return this.maxDataSize.get();
    }

    /**
     * Updates the stream data limit when the peer sends a MAX_STREAM_DATA frame.
     * <p>Smaller values are ignored silently.
     */
    void updateMaxDataSize(long newMaxDataSize) {
        this.maxDataSize.accumulateAndGet(newMaxDataSize, Math::max);
    }

    /**
     * Returns the parent connection channel that owns this stream.
     */
    @Override
    public QuicChannel getParent() {
        return this.parent;
    }

    /**
     * Returns the SSL context from the parent QUIC connection.
     * @return returns null when SSL is not enabled
     */
    public SslContext getSslContext() {
        return this.parent.getSslContext();
    }

    /**
     * Returns whether this stream is bidirectional.
     */
    public boolean isBidi() {
        return (this.streamId & 0x02) == 0;
    }

    /**
     * Returns whether this stream is unidirectional.
     */
    public boolean isUni() {
        return (this.streamId & 0x02) != 0;
    }

    /**
     * Sends a RESET_STREAM frame to terminate the current stream immediately with the given error code and final size.
     */
    public Future<QuicChannel> sendReset(long errorCode, long finalSize) {
        BasicFuture<QuicChannel> future = new BasicFuture<>();
        try {
            this.parent.asyncChannel().resetStreamSend(this.streamId, errorCode, finalSize, future);
        } catch (Throwable e) {
            future.failed(e);
        }
        return future;
    }

    /**
     * Sends a STOP_SENDING frame to request that the peer stop sending more data on this stream.
     */
    public Future<QuicChannel> sendStop(long errorCode) {
        BasicFuture<QuicChannel> future = new BasicFuture<>();
        try {
            this.parent.asyncChannel().stopStreamReceive(this.streamId, errorCode, future);
        } catch (Throwable e) {
            future.failed(e);
        }
        return future;
    }

    /**
     * Sends raw bytes directly to this QUIC stream through its transport queue.
     * <p>This method bypasses the upper-layer protocol pipeline.
     */
    public Future<QuicChannel> sendRawData(byte[] data) {
        BasicFuture<QuicChannel> future = new BasicFuture<>();
        try {
            this.sendEncoded(new Object[] { data.clone() }).onFinal(sent -> {
                if (sent.isCancelled()) {
                    future.cancel();
                } else if (sent.getCause() != null) {
                    future.failed(sent.getCause());
                } else {
                    future.completed(this.parent);
                }
            });
        } catch (Throwable e) {
            future.failed(e);
        }
        return future;
    }

    /**
     * Sends a MAX_STREAM_DATA frame to raise the receive-side flow-control limit for this stream.
     * <p>The new value must be greater than or equal to the current value.
     */
    public Future<QuicChannel> sendMaxDataSize(long newMaxDataSize) {
        long currentDataSize = this.parent.asyncChannel().streamReceiveLimitForUpdate(this);
        if (newMaxDataSize < currentDataSize) {
            throw new IllegalArgumentException("maxDataSize can only increase: current=" + currentDataSize + ", requested=" + newMaxDataSize);
        }

        BasicFuture<QuicChannel> future = new BasicFuture<>();
        try {
            byte[] frame = QuicFlowControl.buildMaxStreamDataFrame(this.streamId, newMaxDataSize);
            this.parent.asyncChannel().sendControlFrame(frame, future);
            future.onCompleted(f -> updateMaxDataSize(newMaxDataSize));
        } catch (Throwable e) {
            future.failed(e);
        }
        return future;
    }
}
