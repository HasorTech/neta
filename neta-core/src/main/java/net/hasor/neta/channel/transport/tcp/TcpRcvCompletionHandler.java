/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.tcp;
import java.io.Closeable;
import java.io.IOException;
import java.nio.Buffer;
import java.nio.channels.*;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;

/**
 * TCP receive-side {@link CompletionHandler} that continuously maintains the asynchronous read loop
 * for a single {@link TcpAsyncChannel}.
 * <p>After a read completes, it copies the bytes from the reusable swap buffer into a fresh
 * {@link ByteBuf}, forwards that data into the channel pipeline, and arms the next read when
 * the receive path has capacity.
 * <p><b>Read flow:</b>
 * <pre>
 *   TcpAsyncChannel.read(rcvSwapBuffer, ...)
 *                  ▼
 *       completed(bytesRead, ctx)
 *       ┌──────────┼──────────────┐
 *       ▼          ▼              ▼
 *   result > 0   result == 0   result < 0
 *       │          │              └── local shutdownInput or remote EOF
 *       │          │                     -> SoInputCloseEvent -> final drain
 *       │          └── emit ByteBuf.EMPTY
 *       │              -> continue read()
 *       ├── swapBuffer -> ByteBuf
 *       ├── update receive metrics
 *       ├── notifyRcvSingle(...) / notifyRcvChannelData(...)
 *       └── continue read()
 * </pre>
 * <p><b>Error handling:</b> this handler normalizes read timeout,
 * connect timeout, and channel-close edge cases into Neta's {@link SoException} hierarchy before
 * reporting them to {@link SoContextService}.
 * <p><b>Buffer management:</b> the swap buffer is allocated once per channel. Closing prevents
 * new operations; release waits for outstanding native reads and their callbacks.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 * @see TcpAsyncChannel
 * @see SoRcvException
 * @see SoReadTimeoutException
 * @see SoInputCloseException
 */
class TcpRcvCompletionHandler implements CompletionHandler<Integer, SoContextService>, Closeable {
    private static final Logger           logger = Logger.getLogger(TcpRcvCompletionHandler.class);
    private final        long             channelId;
    private final        TcpAsyncChannel  channel;
    private final        SoContextService context;
    private final        NetMonitor       monitor;

    private final    ReadIdleTask     readIdleTask;
    private final    ByteBufAllocator allocator;
    private final    TcpIoBuffer      swap;
    private final    int              connectTimeoutMs;
    private          TcpChannel       netChannel; // Direct reference used by the fast path.
    private          boolean          idleTaskStarted;
    private volatile boolean          closed;
    private final    Object           readControl = new Object();
    private volatile boolean          readDeferred;
    private          boolean          readActive;
    private          boolean          readEnded;
    private          Future<Void>     inputShutdownFuture;

    /**
     * Create a TCP read-completion handler.
     * @param channel the underlying asynchronous channel
     * @param context the runtime context
     * @param monitor the channel metrics monitor
     */
    public TcpRcvCompletionHandler(TcpAsyncChannel channel, SoContext context, NetMonitor monitor) {
        this.channelId = channel.getChannelId();
        this.channel = channel;
        this.context = (SoContextService) context;
        this.monitor = monitor;

        this.connectTimeoutMs = Math.max(10, channel.getSoConfig().getConnectTimeoutMs());
        Integer readTimeoutMs = channel.getSoConfig().getSoReadTimeoutMs();
        this.readIdleTask = readTimeoutMs != null && readTimeoutMs > 0 ? new ReadIdleTask(this, readTimeoutMs) : null;
        this.allocator = context.getByteBufAllocator();
        this.swap = channel.newIoBuffer(this.allocator.jvmBuffer(channel.getSoConfig().getSwapRcvBuf()));
    }

    /**
     * Set the direct {@link NetChannel} reference for the fast receive path.
     * <p>This bypasses the ConcurrentHashMap lookup.
     * @param netChannel the framework-level channel
     */
    void setNetChannel(TcpChannel netChannel) {
        this.netChannel = netChannel;
    }

    /**
     * Start one read operation and place the bytes from the current channel into the swap buffer.
     */
    public void read() {
        if (this.closed || !this.channel.isOpen() || this.channel.isReadShutdownRequested()) {
            this.stopIdleTask();
            return;
        }

        // Check the final pipeline state and reserve the buffer under the channel monitor.
        // Submit the native read after leaving that monitor.
        long operation;
        Object admissionLock = this.netChannel != null ? this.netChannel : this.readControl;
        synchronized (admissionLock) {
            if (this.netChannel != null && this.netChannel.isShutdownInput()) {
                this.stopIdleTask();
                return;
            }
            synchronized (this.readControl) {
                if (this.closed || this.readActive || this.readEnded) {
                    return;
                }

                this.readDeferred = this.netChannel != null && this.netChannel.isReadBackpressured();
                if (this.readDeferred) {
                    return;
                }

                operation = this.swap.beginIo();
                this.readActive = operation != 0;
            }
        }

        if (operation == 0) {
            return;
        }

        try {
            if (this.readIdleTask != null && !this.idleTaskStarted) {
                this.idleTaskStarted = true;
                long now = System.nanoTime();
                this.readIdleTask.lastReadNanos = now;
                this.readIdleTask.lastNotificationNanos = now;
                this.context.submitSoTask(this.readIdleTask, null);
            }

            ((Buffer) this.swap.buffer).clear();
            // Idle notifications must not cancel the native read or poison its buffer.
            this.channel.read(this.swap.buffer, this.context, this, 0, TimeUnit.MILLISECONDS);
        } catch (Throwable e) {
            if (!this.swap.abortIo(operation)) {
                throw net.hasor.cobble.ExceptionUtils.toRuntime(e);
            }

            synchronized (this.readControl) {
                this.readActive = false;
                this.readEnded = true;
            }
            this.stopIdleTask();
            if (!this.context.isClose(this.channelId)) {
                this.context.notifyRcvChannelException(this.channelId, true, new SoRcvException(e.getMessage(), e));
            }
            this.finishInputShutdown(e);
        }
    }

    boolean isInputShutdown() {
        synchronized (this.readControl) {
            return this.readEnded && !this.readActive;
        }
    }

    Future<Void> shutdownInput() throws IOException {
        Future<Void> future;
        boolean complete;
        synchronized (this.readControl) {
            if (this.inputShutdownFuture != null) {
                return this.inputShutdownFuture;
            }

            this.channel.shutdownNativeInput();
            future = new BasicFuture<>();
            this.inputShutdownFuture = future;
            this.readEnded = true;
            this.readDeferred = false;
            complete = !this.readActive;
        }

        this.stopIdleTask();
        if (complete) {
            future.completed(null);
        }
        return future;
    }

    /** Complete outside readControl: listeners may enter the channel's protocol lock. */
    private void finishInputShutdown(Throwable failure) {
        Future<Void> future;
        synchronized (this.readControl) {
            future = this.inputShutdownFuture;
        }
        if (future != null) {
            if (failure == null) {
                future.completed(null);
            } else {
                future.failed(failure);
            }
        }
    }

    void readIfReady() {
        if (!this.readDeferred) {
            return;
        }

        boolean canRead;
        synchronized (this.netChannel) {
            if (!this.readDeferred || this.netChannel.isReadBackpressured()) {
                return;
            }

            this.readDeferred = false;
            canRead = !this.closed && !this.netChannel.isClose() && !this.netChannel.isShutdownInput();
        }

        if (canRead) {
            // Read rechecks admission after any enclosing pipeline call has left the channel lock.
            this.context.submitSoTask(new SimpleTask(this::read), null).onFailed(failure -> this.netChannel.closeNow());
        }
    }

    /**
     * Process the result after data has been read successfully and arm the next read.
     * @param result the number of bytes read this time
     * @param context the runtime context
     */
    @Override
    public void completed(Integer result, SoContextService context) {
        if (!this.swap.completeIo()) {
            return;
        }

        boolean nextRead = false;
        try {
            if (!this.closed) {
                this.readCompleted(result, context);
                nextRead = result >= 0;
            }
        } catch (Throwable e) {
            this.stopIdleTask();
            this.context.notifyRcvChannelException(this.channelId, true, new SoRcvException(e.getMessage(), e));
        } finally {
            this.swap.release();
            synchronized (this.readControl) {
                this.readActive = false;
                this.readEnded = !nextRead || this.channel.isReadShutdownRequested();
            }
        }

        if (this.channel.isReadShutdownRequested()) {
            this.finishInputShutdown(this.closed ? new SoCloseException("Transport closed during input shutdown") : null);
        } else if (result < 0 && !this.closed) {
            // EOF is published only after the callback has released its native buffer ownership.
            try {
                this.netChannel.notifyInputClosed();
            } catch (Throwable e) {
                this.context.notifyRcvChannelException(this.channelId, true, new SoInputCloseException("Input close failed", e));
            }
        }
        if (nextRead) {
            this.read();
        }
    }

    private void readCompleted(int result, SoContextService context) {
        boolean printLog = this.context.getConfig().isPrintLog();
        if (result > 0) {
            if (this.readIdleTask != null) {
                this.readIdleTask.lastReadNanos = System.nanoTime();
            }
            if (printLog) {
                logger.info("rcv(" + this.channelId + ") [TCP-READ] bytes=" + result);
            }

            // Copy the data from the swap buffer into the receive buffer.
            ((Buffer) this.swap.buffer).flip();
            ByteBuf byteBuf = this.allocator.buffer(result);
            try {
                byteBuf.writeBuffer(this.swap.buffer);
                byteBuf.markWriter();
            } catch (Throwable e) {
                byteBuf.release();
                throw e;
            }
            if (this.closed) {
                byteBuf.release();
                return;
            }

            this.monitor.updateRcvCounter(result);

            // Fast path: direct call that bypasses ConcurrentHashMap lookup and varargs allocation.
            if (this.netChannel != null) {
                try {
                    this.netChannel.notifyRcvSingle(byteBuf);
                } catch (Throwable e) {
                    SoException ee = e instanceof SoException ? (SoException) e : new SoRcvException(e.getMessage(), e);
                    this.context.notifyRcvChannelException(this.channelId, true, ee);
                }
            } else {
                this.context.notifyRcvChannelData(this.channelId, byteBuf);
            }

        } else if (result == 0) {
            if (printLog) {
                logger.info("rcv(" + this.channelId + ") empty");
            }

            this.context.notifyRcvChannelData(this.channelId, ByteBuf.EMPTY);
        } else {
            this.stopIdleTask();
        }
    }

    /**
     * Normalize and report exceptions when reading fails.
     * @param e the failure cause
     * @param context the runtime context
     */
    @Override
    public void failed(Throwable e, SoContextService context) {
        if (e instanceof IOException && this.netChannel != null && this.netChannel.isClose() && !this.channel.isReadShutdownRequested()) {
            // Wait only for TCP shutdownOutput to commit FIN. An onClose callback may
            // hold the pipeline lock while waiting for this read buffer to be released.
            boolean drainingPeer;
            synchronized (this.channel) {
                drainingPeer = this.channel.isOpen() && this.channel.isOutputShutdown();
            }
            if (drainingPeer) {
                this.completed(-1, context);
                return;
            }
        }

        if (!this.swap.completeIo()) {
            return;
        }

        boolean nextRead = false;
        try {
            if (!this.closed) {
                nextRead = this.readFailed(e, context);
            }
        } finally {
            this.swap.release();
            synchronized (this.readControl) {
                this.readActive = false;
                this.readEnded = !nextRead || this.channel.isReadShutdownRequested();
            }
        }

        if (!nextRead || this.channel.isReadShutdownRequested()) {
            this.finishInputShutdown(e);
        }
        if (nextRead) {
            this.read();
        }
    }

    private boolean readFailed(Throwable e, SoContextService context) {
        if (e instanceof NotYetConnectedException) {
            long costTimeMs = System.currentTimeMillis() - this.monitor.getCreatedTime();
            if (costTimeMs < this.connectTimeoutMs) {
                if (this.context.getConfig().isPrintLog()) {
                    logger.info("rcv(" + this.channelId + ") NotYetConnected, read try again later.");
                }
                return true;
            } else {
                SoConnectTimeoutException cause = SoUtils.newConnectTimeout(false, this.channelId, this.context, e);
                context.notifyRcvChannelException(this.channelId, true, cause);
            }
            return false;
        }

        this.stopIdleTask();
        if (e instanceof ShutdownChannelGroupException || e instanceof ClosedChannelException) {
            if (context.isClose(this.channelId)) {
                return false;
            }

            SoCloseException err = new SoCloseException("channel is closed " + e.getMessage());
            context.notifyRcvChannelException(this.channelId, true, err);
        } else if (e instanceof InterruptedByTimeoutException) {
            // A native timeout is not recoverable; logical read-idle notifications are delivered separately.
            SoReadTimeoutException err = new SoReadTimeoutException(e.getMessage(), e);
            context.notifyRcvChannelException(this.channelId, true, err);
        } else {
            SoRcvException err = new SoRcvException(e.getMessage(), e);
            context.notifyRcvChannelException(this.channelId, true, err);
        }
        return false;
    }

    /**
     * Stop new reads and release the swap buffer after outstanding reads and callbacks exit.
     * @throws IOException if an I/O error occurs while closing
     */
    @Override
    public void close() throws IOException {
        synchronized (this.readControl) {
            if (this.closed) {
                return;
            }

            this.closed = true;
            this.readDeferred = false;
        }

        this.stopIdleTask();
        this.swap.close();
        this.finishInputShutdown(new SoCloseException("Transport closed during input shutdown"));
    }

    private void stopIdleTask() {
        if (this.readIdleTask != null) {
            this.readIdleTask.owner = null;
        }
    }

    private static final class ReadIdleTask extends DefaultSoTask {
        private volatile TcpRcvCompletionHandler owner;
        private volatile long                    lastReadNanos;
        private final    long                    timeoutNanos;
        private          long                    lastNotificationNanos;

        private ReadIdleTask(TcpRcvCompletionHandler owner, int timeoutMs) {
            this.owner = owner;
            this.timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
            this.delayTask(timeoutMs, TimeUnit.MILLISECONDS);
        }

        @Override
        protected void doWork(int retryCnt) {
            TcpRcvCompletionHandler handler = this.owner;
            // Stop when the transport cannot accept another read.
            if (handler == null || handler.closed || !handler.channel.isOpen() || handler.channel.isReadShutdownRequested() ||
                    // A bound channel can also stop reads at the pipeline boundary.
                    (handler.netChannel != null && (handler.netChannel.isClose() || handler.netChannel.isShutdownInput()))) {
                this.owner = null;
                this.finishTask();
                return;
            }

            long now = System.nanoTime();

            // Reads and timeout callbacks independently restart the idle interval.
            long idleNanos = Math.min(now - this.lastReadNanos, now - this.lastNotificationNanos);
            long remaining = this.timeoutNanos - idleNanos;
            if (remaining <= 0) {
                this.lastNotificationNanos = now;
                remaining = this.timeoutNanos;
                handler.context.notifyRcvChannelException(handler.channelId, false, new SoReadTimeoutException("no data was received within " + TimeUnit.NANOSECONDS.toMillis(this.timeoutNanos) + " milliseconds."));
            }

            if (this.owner == null) {
                this.finishTask();
            } else {
                long delayMs = Math.max(1, (remaining + 999999) / 1000000);
                this.delayTask((int) Math.min(Integer.MAX_VALUE, delayMs), TimeUnit.MILLISECONDS);
            }
        }
    }
}
