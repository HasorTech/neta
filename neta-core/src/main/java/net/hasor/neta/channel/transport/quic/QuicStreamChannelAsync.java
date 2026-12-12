/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.io.IOException;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicDataFrames;

/**
 * Stream-level {@link AsyncChannel} implementation.
 * <p>This type wraps write requests into STREAM frames for the corresponding stream ID and delegates
 * transmission to the parent {@link QuicChannel}.
 * @author 赵永春 (zyc@hasor.net)
 */
class QuicStreamChannelAsync implements AsyncChannel {
    private static final Logger           logger  = Logger.getLogger(QuicStreamChannelAsync.class);
    private final        long             channelId;
    private final        long             streamId;
    private final        QuicChannel      quicChannel;
    private final        SoContextService context;
    //
    private final        AtomicBoolean    closed  = new AtomicBoolean(false);
    private volatile     boolean          inputShutdown;
    private final        AtomicBoolean    writing = new AtomicBoolean(false);
    private final        AtomicBoolean    finSent = new AtomicBoolean(false);

    QuicStreamChannelAsync(long channelId, long streamId, QuicChannel quicChannel, SoContextService context) {
        this.channelId = channelId;
        this.streamId = streamId;
        this.quicChannel = quicChannel;
        this.context = context;
    }

    long getStreamId() {
        return this.streamId;
    }

    @Override
    public long getChannelId() {
        return this.channelId;
    }

    /**
     * Returns the associated configuration object.
     */
    @Override
    public SoConfig getSoConfig() {
        return this.quicChannel.getConfig();
    }

    /**
     * Returns the local address.
     */
    @Override
    public SocketAddress getLocalAddress() {
        return this.quicChannel.getLocalAddr();
    }

    /**
     * Returns the remote address.
     */
    @Override
    public SocketAddress getRemoteAddress() {
        return this.quicChannel.getRemoteAddr();
    }

    /**
     * Returns whether the channel is still open.
     */
    @Override
    public boolean isOpen() {
        return !this.closed.get() && !this.quicChannel.isClose();
    }

    @Override
    public boolean isInputShutdown() {
        return this.inputShutdown;
    }

    void markPeerInputReset() {
        this.inputShutdown = true;
    }

    @Override
    public boolean isOutputShutdown() {
        return this.finSent.get() || this.quicChannel.asyncChannel().isStreamFinSent(this.streamId) || this.quicChannel.asyncChannel().isStreamSendResetOrRetired(this.streamId);
    }

    @Override
    public boolean supportsInputShutdown() {
        QuicChannelAsync connection = this.quicChannel.asyncChannel();
        return connection.getHandshake().isSslEnabled() && ((this.streamId & 2) == 0 || connection.isReceiveOnlyStream(this.streamId));
    }

    @Override
    public Future<Void> shutdownInput() throws IOException {
        if (!supportsInputShutdown()) {
            throw new UnsupportedOperationException("Input shutdown is not supported");
        }
        BasicFuture<Void> stopped = new BasicFuture<>();
        BasicFuture<QuicChannel> control = new BasicFuture<>();
        control.onFinal(sent -> {
            if (sent.getCause() != null) {
                stopped.failed(sent.getCause());
            } else if (sent.isCancelled()) {
                stopped.cancel(false);
            } else {
                this.inputShutdown = true;
                stopped.completed(null);
            }
        });
        this.quicChannel.asyncChannel().stopStreamReceive(this.streamId, 0, control);
        return stopped;
    }

    @Override
    public boolean supportsOutputShutdown() {
        QuicChannelAsync connection = this.quicChannel.asyncChannel();
        return !connection.isReceiveOnlyStream(this.streamId);
    }

    @Override
    public void shutdownOutput() throws IOException {
        if (!supportsOutputShutdown()) {
            throw new UnsupportedOperationException("Output shutdown is not supported");
        }
        Exception failure = sendFin();
        if (failure != null) {
            throw new IOException("Failed to submit QUIC stream FIN", failure);
        }
    }

    /**
     * Closes the current async stream channel and attempts to send FIN.
     */
    @Override
    public void close() throws IOException {
        if (!this.closed.compareAndSet(false, true)) {
            return;
        }

        var connection = this.quicChannel.asyncChannel();
        if (this.writing.get()) {
            connection.wakeClosedStreamWriter(this.streamId);
        } else if (connection.isOpen()) {
            sendFin();
        }
    }

    void abortInitialization() {
        this.finSent.set(true);
        this.closed.set(true);
    }

    private Exception sendFin() {
        if (!this.finSent.compareAndSet(false, true)) {
            return null;
        }
        if (this.context.getConfig().isPrintLog()) {
            logger.info("[QUIC-SND] stream=" + this.streamId + " close (FIN)");
        }
        Exception failure = this.quicChannel.asyncChannel().sendStreamFin(this.streamId);
        if (failure != null) {
            logger.error("Failed to send FIN on QUIC stream " + this.streamId, failure);
        }
        return failure;
    }

    /**
     * Stream subchannels do not support additional connectTo operations.
     */
    @Override
    public void connectTo(ProtoInitializer initializer, Future<NetChannel> future) {
        throw new UnsupportedOperationException("Stream channels do not support connectTo.");
    }

    /**
     * Submits stream data for sending.
     */
    @Override
    public void write(NetChannel channel, SoSndContext wContext) {
        if (this.closed.get()) {
            SoUnfinishedSndException err = new SoUnfinishedSndException("QUIC stream " + this.streamId + " is closed.");
            try {
                this.context.notifySndChannelException(this.channelId, true, err);
            } finally {
                wContext.purge(err);
            }
            return;
        }
        if (wContext.isEmpty()) {
            return;
        }

        if (this.writing.compareAndSet(false, true)) {
            this.asyncWrite(channel, wContext);
        }
    }

    /**
     * Executes the write task asynchronously.
     */
    protected void asyncWrite(NetChannel channel, SoSndContext wContext) {
        this.quicChannel.asyncChannel().registerStreamWriter(this.streamId, ((QuicStreamChannel) channel).getPriority());
        QuicStreamWriteTask task = new QuicStreamWriteTask(channel, wContext);
        task.submit(this.context, this, f -> {
            task.releaseContent();
            this.quicChannel.asyncChannel().unregisterStreamWriter(this.streamId);
            this.writing.set(false);
            if (f.getCause() != null) {
                wContext.purge(f.getCause());
            }
            if (closed.get()) {
                sendFin();
            } else if (isOpen() && !wContext.isEmpty()) {
                write(channel, wContext);
            }
        });
    }

    private final class QuicStreamWriteTask extends QuicCreditWriteTask {
        private final NetChannel                   channel;
        private final SoSndContext                 queue;
        private final ByteBuffer                   chunk  = ByteBuffer.allocate(QuicDataFrames.STREAM_CHUNK_SIZE);
        private       ByteBuf                      content;
        private       boolean                      fragmentPending;
        private       boolean                      fin;
        private final QuicChannelAsync.PacingRetry pacing = new QuicChannelAsync.PacingRetry();
        private       SoSndData                    current;
        private       int                          chunkOffset;
        private       int                          payloadSize;

        private QuicStreamWriteTask(NetChannel channel, SoSndContext queue) {
            this.channel = channel;
            this.queue = queue;
        }

        private void releaseContent() {
            if (this.content != null) {
                this.content.release();
                this.content = null;
            }
        }

        @Override
        protected void doWork(int retry) {
            try {
                if (!isOpen()) {
                    this.queue.purge(new SoCloseException("QUIC stream closed before send"));
                    this.payloadSize = 0;
                    this.current = null;
                    finishTask();
                    return;
                }

                if (this.current == null) {
                    this.current = this.queue.peekData();
                    this.pacing.offeredBytes = this.current == null ? 0 : this.current.getDataSize();
                }

                if (this.current == null || this.queue.peekData() != this.current) {
                    this.payloadSize = 0;
                    this.current = null;
                    finishTask();
                    return;
                }

                if (!this.fragmentPending && this.current.hasReadable()) {
                    synchronized (this.current) {
                        Object value = this.current.transferTake();
                        ByteBuf content;
                        if (value instanceof QuicMessage message) {
                            if (message.streamId() != -1 && message.streamId() != streamId) {
                                throw new SoSndException("Message belongs to a different stream");
                            }
                            content = message.content();
                            this.fin = message.isFin();
                        } else if (value instanceof ByteBuf raw) {
                            content = raw;
                            this.fin = false;
                        } else {
                            throw new SoSndException("Unsupported QUIC stream write");
                        }
                        this.content = content == null ? null : content.retain();
                        this.fragmentPending = true;
                    }

                    if (this.content != null) {
                        this.pacing.offeredBytes = this.content.readableBytes();
                    }
                }
                if (this.fragmentPending) {
                    if (this.payloadSize == 0 && this.content != null) {
                        this.chunk.clear();
                        this.payloadSize = this.content.readBuffer(this.chunk);
                        this.chunkOffset = 0;
                    }

                    boolean lastChunk = this.content == null || this.content.readableBytes() == 0;
                    int committed = quicChannel.asyncChannel().sendStreamBytes(this.channel, streamId, this.chunk.array(), this.chunkOffset, this.payloadSize - this.chunkOffset, this.fin && lastChunk, this.pacing);
                    if (committed == QuicChannelAsync.FLOW_BLOCKED) {
                        awaitCredit(quicChannel.asyncChannel(), streamId, QuicStreamChannelAsync.this::isOpen);
                        return;
                    }

                    if (committed < 0) {
                        if (this.pacing.delayNanos > 0) {
                            delayTask(this.pacing.retryNanos(), TimeUnit.NANOSECONDS);
                        } else {
                            delayTask(1, TimeUnit.MILLISECONDS);
                        }
                        return;
                    }

                    this.pacing.offeredBytes -= committed;
                    this.chunkOffset += committed;
                    if (this.chunkOffset == this.payloadSize) {
                        if (lastChunk) {
                            if (this.fin) {
                                finSent.set(true);
                            }
                            releaseContent();
                            this.fragmentPending = false;
                        }
                        this.chunkOffset = 0;
                        this.payloadSize = 0;
                    }
                }

                if (!this.fragmentPending && !this.current.hasReadable()) {
                    SoSndData completed = this.queue.popData();
                    this.current = null;
                    if (completed != null) {
                        try {
                            completed.completed();
                        } catch (Throwable callbackFailure) {
                            logger.error("QUIC stream send completion listener threw", callbackFailure);
                        }
                    }
                }
                continueTask();
            } catch (Throwable failure) {
                this.payloadSize = 0;
                this.current = null;
                this.queue.purge(failure);
                if (!quicChannel.asyncChannel().isStreamSendResetOrRetired(streamId)) {
                    context.notifySndChannelException(channelId, true, new SoSndException("QUIC stream send failed", failure));
                }
                finishTask();
            }
        }
    }
}
