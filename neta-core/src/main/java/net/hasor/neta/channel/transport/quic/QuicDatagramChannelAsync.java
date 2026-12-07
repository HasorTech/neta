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
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicDataFrames;

/**
 * DATAGRAM-level {@link AsyncChannel} implementation.
 * <p>This type wraps write requests into unreliable DATAGRAM frames defined by RFC 9221 and sends them through the parent {@link QuicChannel}.
 * @author 赵永春 (zyc@hasor.net)
 */
class QuicDatagramChannelAsync implements AsyncChannel {
    private static final Logger           logger          = Logger.getLogger(QuicDatagramChannelAsync.class);
    private final        long             channelId;
    private final        QuicChannel      quicChannel;
    private final        SoContextService context;
    //
    private final        AtomicBoolean    closed          = new AtomicBoolean(false);
    private final        AtomicBoolean    writing         = new AtomicBoolean(false);
    private volatile     int              defaultPriority = 3;

    QuicDatagramChannelAsync(long channelId, QuicChannel quicChannel, SoContextService context) {
        this.channelId = channelId;
        this.quicChannel = quicChannel;
        this.context = context;
    }

    void setPriority(int priority) {
        if (priority < 0 || priority > 7) {
            throw new IllegalArgumentException("QUIC DATAGRAM priority must be in 0..7");
        }
        this.defaultPriority = priority;
    }

    /**
     * Builds QUIC DATAGRAM frame data that can be sent directly.
     */
    /**
     * Returns the current async channel ID.
     */
    @Override
    public long getChannelId() {
        return this.channelId;
    }

    /**
     * Returns the associated socket configuration.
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
        return false;
    }

    @Override
    public boolean isOutputShutdown() {
        return false;
    }

    @Override
    public boolean supportsInputShutdown() {
        return false;
    }

    @Override
    public Future<Void> shutdownInput() throws IOException {
        throw new UnsupportedOperationException("Input shutdown is not supported");
    }

    @Override
    public boolean supportsOutputShutdown() {
        return false;
    }

    @Override
    public void shutdownOutput() throws IOException {
        throw new UnsupportedOperationException("Output shutdown is not supported");
    }

    /**
     * Closes the DATAGRAM async channel.
     */
    @Override
    public void close() throws IOException {
        this.closed.compareAndSet(false, true);
    }

    /**
     * DATAGRAM subchannels do not support additional connectTo operations.
     */
    @Override
    public void connectTo(ProtoInitializer initializer, Future<NetChannel> future) {
        throw new UnsupportedOperationException("Datagram channels do not support connectTo.");
    }

    /**
     * Submits DATAGRAM data for sending.
     */
    @Override
    public void write(NetChannel channel, SoSndContext wContext) {
        if (this.closed.get()) {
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
        QuicDatagramWriteTask task = new QuicDatagramWriteTask(channel, wContext);
        this.context.submitSoTask(task, this).onFinal(f -> {
            Throwable failure = f.getCause();
            if (failure == null && f.isCancelled()) {
                failure = new SoCloseException("QUIC DATAGRAM write task cancelled");
            }
            if (failure != null) {
                task.failPending(failure);
                wContext.purge(failure);
            }

            this.writing.set(false);
            // A write may have arrived after the task's empty check while it still owned the writer.
            write(channel, wContext);
        });
    }

    private class QuicDatagramWriteTask extends DefaultSoTask {
        private static final int                          MAX_READY = 1024;
        private final        NetChannel                   channel;
        private final        SoSndContext                 writes;
        private final        PriorityQueue<Entry>         ready     = new PriorityQueue<>(Comparator.comparingInt((Entry entry) -> entry.priority).thenComparingLong(entry -> entry.sequence));
        private final        QuicChannelAsync.PacingRetry pacing    = new QuicChannelAsync.PacingRetry();
        private              long                         nextSequence;

        QuicDatagramWriteTask(NetChannel channel, SoSndContext writes) {
            this.channel = channel;
            this.writes = writes;
        }

        @Override
        protected void doWork(int retryCnt) {
            if (!isOpen()) {
                SoCloseException failure = new SoCloseException("QUIC DATAGRAM channel is closed");
                failPending(failure);
                this.writes.purge(failure);
                finishTask();
                return;
            }

            drainWrites();
            Entry entry = this.ready.peek();
            if (entry == null) {
                quicChannel.asyncChannel().clearDatagramPriority();
                finishTask();
                return;
            }

            quicChannel.asyncChannel().registerDatagramPriority(entry.priority);
            this.pacing.delayNanos = 0;
            try {
                if (entry.frame.length > quicChannel.getDatagramFrameSize()) {
                    throw new IOException("DATAGRAM exceeds peer max_datagram_frame_size");
                }

                int sent = quicChannel.asyncChannel().sendDataFrame(entry.frame, null, this.pacing, entry.priority);
                if (sent == 0) {
                    delayTask(this.pacing.delayNanos > 0 ? this.pacing.retryNanos() : 1, this.pacing.delayNanos > 0 ? TimeUnit.NANOSECONDS : TimeUnit.MILLISECONDS);
                    return;
                }

                this.channel.getMonitor().updateSndCounter(sent);
            } catch (Throwable error) {
                this.ready.poll();
                SoSndException failure = error instanceof SoSndException sendError ? sendError : new SoSndException(error.getMessage(), error);
                try {
                    context.notifySndChannelException(QuicDatagramChannelAsync.this.channelId, false, failure);
                } finally {
                    entry.batch.finish(failure);
                }

                continueTask();
                return;
            }

            this.ready.poll();
            entry.batch.finish(null);
            continueTask();
        }

        private void drainWrites() {
            while (this.ready.size() < MAX_READY) {
                SoSndData data = this.writes.peekData();
                if (data == null) {
                    return;
                }

                List<Entry> entries = new ArrayList<>();
                Throwable failure = null;
                while (data.hasReadable()) {
                    try {
                        if (entries.size() == MAX_READY - this.ready.size()) {
                            throw new SoSndException("Too many queued QUIC DATAGRAM fragments");
                        }

                        Object value = data.transferTake();
                        ByteBuf body;
                        int priority;
                        if (value instanceof QuicDatagramMessage message) {
                            body = message.content();
                            priority = message.priority();
                        } else if (value instanceof ByteBuf buf) {
                            body = buf;
                            priority = defaultPriority;
                        } else {
                            throw new SoSndException("QUIC DATAGRAM writes require ByteBuf or QuicDatagramMessage");
                        }

                        entries.add(new Entry(QuicDataFrames.encodeDatagram(body.asByteArray()), priority, this.nextSequence++));
                    } catch (Throwable error) {
                        failure = error;
                        break;
                    }
                }

                this.writes.popData();
                if (failure != null) {
                    data.failed(failure);
                    continue;
                }

                if (entries.isEmpty()) {
                    data.completed();
                    continue;
                }

                Batch batch = new Batch(data, entries.size());
                for (Entry entry : entries) {
                    entry.batch = batch;
                    this.ready.add(entry);
                }
            }
        }

        void failPending(Throwable failure) {
            quicChannel.asyncChannel().clearDatagramPriority();
            Entry entry;
            while ((entry = this.ready.poll()) != null) {
                try {
                    entry.batch.finish(failure);
                } catch (Throwable callbackFailure) {
                    logger.error("QUIC DATAGRAM failure listener threw during cleanup", callbackFailure);
                }
            }
        }
    }

    private static final class Entry {
        final byte[] frame;
        final int    priority;
        final long   sequence;
        Batch batch;

        Entry(byte[] frame, int priority, long sequence) {
            this.frame = frame;
            this.priority = priority;
            this.sequence = sequence;
        }
    }

    private static final class Batch {
        private final SoSndData data;
        private       int       remaining;
        private       Throwable failure;

        Batch(SoSndData data, int remaining) {
            this.data = data;
            this.remaining = remaining;
        }

        void finish(Throwable cause) {
            if (cause != null && this.failure == null) {
                this.failure = cause;
            }

            if (--this.remaining == 0) {
                if (this.failure == null) {
                    this.data.completed();
                } else {
                    this.data.failed(this.failure);
                }
            }
        }
    }
}
