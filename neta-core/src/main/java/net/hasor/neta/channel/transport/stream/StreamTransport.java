/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.stream;
import java.io.Closeable;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.concurrent.future.Futures;
import net.hasor.cobble.io.IOUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.AbstractTransferChannel;

/** Only the two blocking calls run on the supplied executor. Pipelines and completions run on Neta. */
final class StreamTransport extends AbstractTransferChannel<StreamSoConfig> {
    private final    StreamSocketAddress address;
    private final    Operation           read;
    private final    Operation           write;
    private volatile boolean             inputClosed;
    private volatile boolean             outputClosed;

    StreamTransport(long id, SoContext context, StreamSocketAddress address, StreamSoConfig soConfig) {
        super(id, context, soConfig);
        this.address = address;
        this.inputClosed = address.getInputStream() == null;
        this.outputClosed = address.getOutputStream() == null;
        this.read = new Operation(address.getInputStream(), soConfig.getSoRcvBuf());
        this.write = new Operation(address.getOutputStream(), soConfig.getSoSndBuf());
    }

    @Override
    public StreamSocketAddress getRemoteAddress() {
        return this.address;
    }

    @Override
    public StreamSocketAddress getLocalAddress() {
        return this.address;
    }

    @Override
    public boolean isInputShutdown() {
        return this.inputClosed;
    }

    @Override
    public boolean isOutputShutdown() {
        return this.outputClosed;
    }

    @Override
    public boolean supportsOutputShutdown() {
        return true;
    }

    @Override
    public boolean supportsInputShutdown() {
        return true;
    }

    @Override
    public void connectTo(ProtoInitializer initializer, Future<NetChannel> future) throws Throwable {
        this.activate(new StreamChannel(this, initializer, this.context), future);
        if (this.inputClosed) {
            this.channel.notifyInputClosed();
        }
    }

    @Override
    protected void transfer() throws Throwable {
        if (!this.outputClosed && this.queue != null) {
            try {
                this.writeNext();
            } catch (Throwable error) {
                this.context.notifySndChannelException(this.channelId, true, new SoSndException("Stream write failed", error));
                return;
            }
        }
        if (this.inputClosed || this.channel.isReadBackpressured() || this.read.pending) {
            return;
        }

        this.read.checkFailure();
        int count = this.read.result;
        if (count < 0) {
            this.inputClosed = true;
            this.read.stop();
            this.channel.notifyInputClosed();
        } else if (count > 0) {
            this.read.result = 0;
            this.channel.getMonitor().updateRcvCounter(count);
            this.channel.notifyRcvSingle(ByteBuf.wrap(Arrays.copyOf(this.read.buffer, count)));
        } else {
            this.read.start();
        }
    }

    private void writeNext() throws Throwable {
        SoSndData data = this.queue.peekData();
        if (data == null || this.write.pending) {
            return;
        }
        this.write.checkFailure();
        if (this.write.result > 0) {
            this.channel.getMonitor().updateSndCounter(this.write.result);
        }
        this.write.result = 0;
        if (data.hasReadable()) {
            this.write.length = data.transferTo(ByteBuffer.wrap(this.write.buffer));
            this.write.flush = !data.hasReadable();
            this.write.start();
        } else {
            this.queue.completeHead(data);
            this.resume();
        }
    }

    @Override
    public Future<Void> shutdownInput() {
        this.inputClosed = true;
        this.read.stop();
        return Futures.buildCompleted(null);
    }

    @Override
    public void shutdownOutput() {
        this.outputClosed = true;
        this.write.stop();
    }

    @Override
    protected void release() {
        this.read.stop();
        this.write.stop();
    }

    /** A stopped operation may still return, but can never publish a late result or resubmit. */
    private final class Operation {
        private final    Closeable resource;
        private final    byte[]    buffer;
        private          Thread    running;
        private          long      started;
        private volatile boolean   stopped;
        private volatile boolean   pending;
        private          Throwable failure;
        private          int       result;
        private          int       length;
        private          boolean   flush;

        Operation(Closeable resource, Integer size) {
            this.resource = resource;
            this.buffer = new byte[resource == null ? 0 : size == null || size <= 0 ? 16384 : size];
        }

        void checkFailure() throws Throwable {
            if (this.failure != null) {
                throw this.failure;
            }
        }

        void start() {
            Thread caller = Thread.currentThread();
            this.pending = true;
            soConfig.getExecutor().execute(() -> {
                synchronized (this) {
                    if (this.stopped || !isOpen()) {
                        return;
                    }
                    if (Thread.currentThread() == caller) {
                        throw new RejectedExecutionException("Stream I/O requires an asynchronous executor");
                    }
                    this.running = Thread.currentThread();
                    this.started = System.nanoTime();
                }
                try {
                    if (this == read) {
                        this.result = address.getInputStream().read(this.buffer);
                    } else {
                        address.getOutputStream().write(this.buffer, 0, this.length);
                        // A borrowed stream may return from write long after the channel was closed.
                        if (this.flush && !this.stopped && isOpen()) {
                            address.getOutputStream().flush();
                        }
                        this.result = this.length;
                    }
                } catch (Throwable error) {
                    this.failure = error;
                } finally {
                    boolean notify;
                    synchronized (this) {
                        this.running = null;
                        this.pending = false;
                        notify = !this.stopped;
                    }
                    if (notify) {
                        resume();
                    }
                }
            });
        }

        void stop() {
            synchronized (this) {
                if (this.stopped || this.resource == null) {
                    return;
                }
                this.stopped = true;
                if (this.running != null) {
                    this.running.interrupt();
                    if (soConfig.getOnInterrupt() != null) {
                        try {
                            long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - this.started);
                            soConfig.getOnInterrupt().accept(new StreamInterruptContext((StreamChannel) channel, this.running, this.resource, elapsed));
                        } catch (RuntimeException error) {
                            Logger.getLogger(StreamTransport.class).warn("Stream interrupt hook failed", error);
                        }
                    }
                }
            }
            if (soConfig.isAutoClose()) {
                try {
                    soConfig.getExecutor().execute(() -> IOUtils.closeQuietly(this.resource));
                } catch (RejectedExecutionException rejected) {
                    IOUtils.closeQuietly(this.resource);
                }
            }
        }
    }
}
