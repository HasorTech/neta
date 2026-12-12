/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.io.PrintStream;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.ShutdownChannelGroupException;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.cobble.ArrayUtils;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.concurrent.future.Futures;
import net.hasor.cobble.concurrent.timer.Timeout;
import net.hasor.cobble.concurrent.timer.TimerTask;
import net.hasor.cobble.io.IOUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;

/**
 * Connected socket channel bound to an application-layer protocol stack.
 * Supports asynchronous {@link #sendData} and {@link #flush} operations, as well as waiting for
 * read timeouts.
 * <pre>
 *  Remote ──► [ByteBuf] ──► Decoder(n) ──► … ──► Decoder(0) ──► Application
 *  Remote ◄── [ByteBuf] ◄── Encoder(n) ◄── … ◄── Encoder(0) ◄── Application
 * </pre>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 */
public class NetChannel extends SoAttrChannel<NetChannel> implements SoChannel<NetChannel> {
    private static final Logger             logger              = Logger.getLogger(NetChannel.class);
    private static final ByteBuf[]          EMPTY_BYTEBUF_ARRAY = new ByteBuf[0];
    protected final      AsyncChannel       asyncChannel;
    protected final      NetListen          forListen;
    protected final      SoSndContext       wContext;
    protected final      SoContextService   soContext;
    protected final      NetMonitor         monitor;
    protected final      ProtoStackChain    protoStack;
    protected final      AtomicBoolean      closeStatus;
    protected final      Future<NetChannel> closeFuture;
    protected final      Object             readTimeoutSyncObj;

    private final      ProtoContextService protoCtx;
    private final      AtomicBoolean       closeCleanupStarted = new AtomicBoolean();
    private final      long                channelId;
    private final      Object[]            singleRcvBuf        = new Object[1]; // reusable 1-element array for single RCV
    protected volatile int                 readWaiters;
    private            long                readGeneration; // guarded by readTimeoutSyncObj
    private            boolean             inputClosePublished;
    private            boolean             outputCloseNotified; // Protocol event delivery, not transport state.
    private volatile   Future<NetChannel>  outputShutdownFuture;
    private            Future<NetChannel>  inputShutdownFuture;
    private            boolean             closeTaskStarted;
    private            boolean             initializing;

    /**
     * Create a logical channel bound to the underlying asynchronous transport channel and protocol stack.
     * @param channelId unique channel identifier
     * @param monitor channel monitor
     * @param forListen owning listener, or {@code null} for client channels
     * @param initializer protocol stack initializer
     * @param asyncChannel underlying asynchronous channel
     * @param soContext owning network context
     */
    protected NetChannel(long channelId, NetMonitor monitor, NetListen forListen, ProtoInitializer initializer, AsyncChannel asyncChannel, SoContextService soContext) {
        this.channelId = channelId;
        this.asyncChannel = asyncChannel;
        this.forListen = forListen;
        this.monitor = monitor;

        this.readTimeoutSyncObj = new Object();
        this.wContext = new SoSndContext(this);
        this.soContext = soContext;

        this.protoCtx = new ProtoContextService(this, soContext);
        this.protoStack = this.protoCtx.getChainRoot();

        this.closeStatus = new AtomicBoolean(false);
        this.closeFuture = new BasicFuture<>();

        initializer.config(this.protoCtx);
    }

    /** Return true when the current thread is executing inside the pipeline call chain of any NetChannel. */
    public static boolean isCurrentThreadInPipeline() {
        return ProtoContextService.isInPipeline(null);
    }

    /** True for a Neta-managed I/O executor thread, independent of custom thread names. */
    public static boolean isCurrentThreadInIoThread() {
        return SoContextService.isIoThread();
    }

    /** Return true when the current thread is executing inside the pipeline call chain of the target channel. */
    public static boolean isCurrentThreadInPipeline(NetChannel channel) {
        Objects.requireNonNull(channel, "channel is null.");
        return ProtoContextService.isInPipeline(channel);
    }

    /** {@inheritDoc} */
    @Override
    public long getChannelId() {
        return this.channelId;
    }

    /** {@inheritDoc} */
    @Override
    public boolean isListen() {
        return false;
    }

    /** {@inheritDoc} */
    @Override
    public long getCreatedTime() {
        return this.monitor.getCreatedTime();
    }

    /** {@inheritDoc} */
    @Override
    public long getLastActiveTime() {
        return this.monitor.getLastActiveTime();
    }

    /** Return the time when data was last sent. */
    public long getLastSndTime() {
        return this.monitor.getLastSndTime();
    }

    /** Return the time when data was last received. */
    public long getLastRcvTime() {
        return this.monitor.getLastRcvTime();
    }

    /** {@inheritDoc} */
    @Override
    public boolean isServer() {
        return this.forListen != null;
    }

    /** {@inheritDoc} */
    @Override
    public boolean isClient() {
        return this.forListen == null;
    }

    /** {@inheritDoc} */
    @Override
    public SocketAddress getLocalAddr() {
        return this.asyncChannel.getLocalAddress();
    }

    /** {@inheritDoc} */
    @Override
    public SocketAddress getRemoteAddr() {
        return this.asyncChannel.getRemoteAddress();
    }

    /** {@inheritDoc} */
    @Override
    public SoContext getContext() {
        return this.soContext;
    }

    /** Return the underlying asynchronous socket channel implementation. */
    protected AsyncChannel getAsyncChannel() {
        return this.asyncChannel;
    }

    /** Return whether the pipeline entrance has no receive slot. */
    public final boolean isReadBackpressured() {
        synchronized (this) {
            return !this.isClose() && !this.isInputAdmissionClosed() && this.protoStack.rcvUpSlotSize() == 0;
        }
    }

    /** Recheck transport input. A nested pipeline still holds the channel lock. */
    protected void checkPendingRead() {
    }

    /** Return the traffic and timing monitor attached to this channel. */
    public NetMonitor getMonitor() {
        return this.monitor;
    }

    /** {@inheritDoc} */
    @Override
    public SoConfig getConfig() {
        return this.asyncChannel.getSoConfig();
    }

    /** {@inheritDoc} */
    @Override
    public <T> T findProtoContext(Class<T> serviceType) {
        return this.protoCtx.context(serviceType);
    }

    /**
     * Navigate the routing tree by path and retrieve an attachment from the target branch context.
     * <p>{@code path} is a sequence of {@code (routerStackName, branchName)} pairs. Each pair
     * identifies which router node to enter and which branch to follow. Because a pipeline may
     * contain multiple router nodes chained or nested together, the caller must provide the full
     * path explicitly.</p>
     * <pre>
     *   Main: [A] → [router1] → [Z]
     *                   │
     *         Branch "tls": [SslDuplex] → [router2]
     *                                           │
     *                                  Branch "http2": [Http2Handler]
     *   // Read the SslContext stored in the "tls" branch context:
     *   findProtoContextByPath(SslContext.class, "router1", "tls")
     *   // Read the Http2Context stored in the nested "http2" branch context:
     *   findProtoContextByPath(Http2Context.class, "router1", "tls", "router2", "http2")
     * </pre>
     * @param type attachment type to retrieve from the target context
     * @param path alternating {@code (routerStackName, branchName)} pairs; must be non-empty and even-length
     * @return attachment value, or {@code null} if the path cannot be resolved or the target context has no matching value
     * @throws IllegalArgumentException if {@code path} is null, empty, or has odd length
     */
    public <T> T findProtoContextByPath(Class<T> type, String... path) {
        if (ArrayUtils.isEmpty(path) || path.length % 2 != 0) {
            throw new IllegalArgumentException("path must be a non-empty even-length sequence of (routerStackName, branchName) pairs");
        }

        ProtoContextService ctx = this.protoCtx;
        for (int i = 0; i < path.length; i += 2) {
            String routerName = path[i];
            String branchName = path[i + 1];
            Object router = ctx.getHandler(routerName);
            if (!(router instanceof ProtoRoutingDuplex)) {
                return null;
            }

            ctx = ((ProtoRoutingDuplex<?, ?>) router).getBranchCtx(branchName);
            if (ctx == null) {
                return null;
            }
        }

        return ctx.context(type);
    }

    /** Return the {@link NetListen} that accepted this channel. */
    public NetListen getListen() {
        return this.forListen;
    }

    /** {@inheritDoc} */
    @Override
    public boolean isClose() {
        return !this.asyncChannel.isOpen() || this.closeStatus.get();
    }

    /** {@inheritDoc} */
    @Override
    public Future<NetChannel> close() {
        if (this.closeStatus.compareAndSet(false, true)) {
            this.wContext.closeWritableWaiters();
            if (this.soContext.getConfig().isPrintLog()) {
                logger.info("[NET] ch=" + this.channelId + " close()");
            }
            if (this.asyncChannel.isOpen()) {
                this.startCloseTask();
            } else {
                this.soContext.notifyChannelClose(this.channelId, false);
            }
        }
        return this.closeFuture;
    }

    @Override
    public boolean isInputClosed() {
        return this.isTransportInputClosed() || this.protoStack.isInputComplete();
    }

    @Override
    public boolean isOutputClosed() {
        return this.asyncChannel.isOutputShutdown() || !this.asyncChannel.isOpen();
    }

    /** Stop admitting transport reads while allowing reads already in flight to be delivered. */
    protected final synchronized boolean isInputAdmissionClosed() {
        return this.inputShutdownFuture != null || this.protoStack.isInputEnding() || this.isTransportInputClosed();
    }

    private boolean isTransportInputClosed() {
        return this.asyncChannel.isInputShutdown() || !this.asyncChannel.isOpen();
    }

    @Override
    public Future<NetChannel> shutdownInput() {
        synchronized (this) {
            if (this.inputShutdownFuture != null) {
                return this.inputShutdownFuture;
            }
            if (this.isInputAdmissionClosed()) {
                return Futures.buildCompleted(this);
            }
            if (!this.asyncChannel.supportsInputShutdown()) {
                return Futures.buildFailed(new UnsupportedOperationException("Input shutdown is not supported"));
            }

            Future<NetChannel> future = new BasicFuture<>();
            this.inputShutdownFuture = future;
            try {
                // A transport listener may reenter this channel while holding its future's lock.
                // Register once so there is no second registration racing with that listener.
                this.asyncChannel.shutdownInput().onFinal(f -> {
                    if (f.isCancelled()) {
                        return;
                    }

                    synchronized (this) {
                        Throwable cause = f.getCause();
                        if (cause == null) {
                            this.scheduleInputClose();
                        } else if (!this.closeCleanupStarted.get()) {
                            if (this.inputShutdownFuture == future) {
                                this.inputShutdownFuture = null;
                            }
                            future.failed(cause);
                        }
                    }
                });
            } catch (Exception e) {
                this.inputShutdownFuture = null;
                future.failed(e);
                return future;
            }
            return future;
        }
    }

    private void scheduleInputClose() {
        // Transport completion guarantees that the final received bytes have reached the pipeline.
        // Dispatch outside activation and the caller's pipeline lock.
        Future<NetChannel> future = this.inputShutdownFuture;
        if (this.initializing || future == null || future.isDone()) {
            return;
        }

        this.soContext.submitSoTask(new SimpleTask(() -> {
            if (future.isDone()) {
                return;
            }
            try {
                this.notifyInputClosed();
            } catch (Throwable e) {
                future.failed(e);
                this.soContext.notifyRcvChannelException(this.channelId, true, new SoInputCloseException("Input shutdown failed", e));
            }
        }), this).onFailed(f -> {
            future.failed(f.getCause());
            this.closeNow();
        });
    }

    private boolean rejectsInput() {
        if (this.closeCleanupStarted.get() || this.asyncChannel.isInputShutdown()) {
            return true;
        }
        if (this.protoStack.isInputClosed() || this.protoStack.isInputComplete()) {
            return true;
        }

        // A full close can also stop input once the transport output has shut down.
        return this.closeStatus.get() && this.asyncChannel.isOutputShutdown();
    }

    /** Serialize directional shutdown notifications after all activation callbacks. */
    void initPipeline() throws Throwable {
        synchronized (this) {
            this.initializing = true;
        }
        boolean initialized = false;
        try {
            this.protoStack.onInit(this.protoCtx);
            if (!this.isClose()) {
                this.protoStack.onActive(this.protoCtx);
            }
            initialized = true;
        } catch (Throwable failure) {
            this.finishShutdownFutures(failure);
            throw failure;
        } finally {
            synchronized (this) {
                this.initializing = false;
                if (initialized) {
                    if (this.inputShutdownFuture != null && !this.inputShutdownFuture.isDone() && this.asyncChannel.isInputShutdown()) {
                        this.scheduleInputClose();
                    }
                    if (this.closeStatus.get() || this.outputShutdownFuture != null) {
                        this.startCloseTask();
                    }
                }
            }
        }
    }

    @Override
    public Future<NetChannel> shutdownOutput() {
        synchronized (this) {
            if (this.outputShutdownFuture != null) {
                return this.outputShutdownFuture;
            }
            if (this.isOutputClosed()) {
                return Futures.buildCompleted(this);
            }
            if (!this.asyncChannel.supportsOutputShutdown()) {
                return Futures.buildFailed(new UnsupportedOperationException("Output shutdown is not supported"));
            }

            this.outputShutdownFuture = new BasicFuture<>();
            this.wContext.closeWritableWaiters();
            this.startCloseTask();
            return this.outputShutdownFuture;
        }
    }

    private void startCloseTask() {
        synchronized (this) {
            if (this.initializing || this.closeTaskStarted) {
                return;
            }

            this.closeTaskStarted = true;
            this.soContext.submitSoTask(new CloseTask(), this).onFailed(f -> {
                try {
                    if (this.outputShutdownFuture != null) {
                        this.outputShutdownFuture.failed(f.getCause());
                    }
                } finally {
                    this.closeNow();
                }
            });
        }
    }

    /** {@inheritDoc} */
    @Override
    public void closeNow() {
        this.closeStatus.set(true);
        this.wContext.closeWritableWaiters();
        if (!this.closeCleanupStarted.get()) {
            if (this.soContext.getConfig().isPrintLog()) {
                logger.info("channel(" + this.channelId + ") closeNow");
            }
            this.soContext.doCloseChannel(this, "closed from local", null);
        }
    }

    /** Release this connection once; the context only removes its registry entries. */
    void dispose(Throwable cause) {
        this.dispose(cause, false);
    }

    private void dispose(Throwable cause, boolean outputDrained) {
        if (!this.closeCleanupStarted.compareAndSet(false, true)) {
            return;
        }

        this.closeStatus.set(true);
        this.wContext.closeWritableWaiters();
        IOUtils.closeQuietly(this.asyncChannel);
        this.wContext.purge(cause);
        if (outputDrained) {
            try {
                this.notifyOutputClosed();
            } catch (Throwable error) {
                logger.error("channel(" + this.channelId + ") output-close listener failed.", error);
            }
        }
        this.finishShutdownFutures(cause);

        try {
            this.protoStack.onClose(this.protoCtx);
        } catch (Exception ignore) {
            // Protocol close callbacks have their own error reporting.
        } finally {
            this.soContext.unregisterChannel(this);
        }

        try {
            this.closeFuture.completed(this);
        } catch (Throwable error) {
            logger.error("channel(" + this.channelId + ") close listener failed.", error);
        }
    }

    /** {@inheritDoc} */
    @Override
    public void onClose(SoChannelListener<SoChannel<?>> listener) {
        this.closeFuture.onCompleted(f -> listener.onEvent(this));
    }

    /** Return the number of bytes received. */
    public long getRcvBytes() {
        return this.monitor.getRcvCounterBytes();
    }

    /** Return the number of bytes sent. */
    public long getSndBytes() {
        return this.monitor.getSndCounterBytes();
    }

    /**
     * Configures encoded-output watermarks in bytes. Reaching high makes this channel
     * unwritable until owned output falls to low. Defaults do not limit sending.
     * These are cooperative backpressure signals, not rejection limits: already encoded
     * output remains ordered and may exceed high. Protocol-owned input, allocator capacity
     * and socket buffers are not included. Requires {@code 0 <= low < high}.
     */
    public void setSendBufferWatermarks(long low, long high) {
        this.wContext.setWatermarks(low, high);
    }

    /**
     * Encoded bytes owned by queued and in-flight send batches. A batch's original byte
     * count remains charged until all its buffer references are released, even after
     * partial transmission or Future completion. This is not retained heap size.
     */
    public long getPendingSendBytes() {
        return this.wContext.pendingBytes();
    }

    /** Returns whether the channel is open and its encoded-output watermarks permit more writes. */
    public boolean isWritable() {
        return !this.isSendClosed() && this.wContext.isWritable();
    }

    /**
     * Completes when the channel is writable, or fails on closure. Cancellation removes
     * only this wait. This notification does not reserve capacity; callers must recheck
     * before admission. Callbacks may run on a transport thread and must not block.
     * Do not wait synchronously inside a channel/pipeline callback or while holding its lock.
     */
    public Future<NetChannel> whenWritable() {
        return this.wContext.whenWritable();
    }

    /** Feed raw received data into the protocol stack; must be called from a single thread. */
    protected void notifyRcv(Object[] rcvBytes) throws Throwable {
        if (this.readWaiters > 0) {
            synchronized (this.readTimeoutSyncObj) {
                this.readGeneration++;
                this.readTimeoutSyncObj.notifyAll();
            }
        }

        try {
            synchronized (this) {
                boolean cleanupStarted = this.closeCleanupStarted.get();
                // Outside close cleanup, a progress pass with no payload can still drain the pipeline.
                if (cleanupStarted || (this.rejectsInput() && rcvBytes != null && rcvBytes.length > 0)) {
                    if (rcvBytes != null) {
                        for (Object input : rcvBytes) {
                            SoUtils.release(input);
                        }
                    }
                    return;
                }

                ChainResult cr = this.protoStack.onRcv(this.protoCtx, null, rcvBytes, null);
                if (cr.dataSize() > 0) {
                    appendSoSndTask(toSoSndData(Futures.buildNoop(), cr.takeData()));
                }
                this.finishInputClose(cr);
            }
        } finally {
            this.flushPendingIo();
        }
    }

    /** Retry protocol input without signaling fresh transport activity. Caller holds this channel's lock. */
    void resumeRcv() throws Throwable {
        if (this.closeCleanupStarted.get()) {
            return;
        }

        ChainResult cr = this.protoStack.onRcv(this.protoCtx, null, null, null);
        if (cr.dataSize() > 0) {
            appendSoSndTask(toSoSndData(Futures.buildNoop(), cr.takeData()));
        }

        this.finishInputClose(cr);
    }

    /** Single-element fast path for {@link #notifyRcv}; reuses a cached array to avoid allocation. */
    public void notifyRcvSingle(Object rcvByte) throws Throwable {
        if (this.readWaiters > 0) {
            synchronized (this.readTimeoutSyncObj) {
                this.readGeneration++;
                this.readTimeoutSyncObj.notifyAll();
            }
        }

        try {
            synchronized (this) {
                // A transport callback can acquire this lock after close has drained the stack.
                if (this.rejectsInput()) {
                    SoUtils.release(rcvByte);
                    return;
                }

                this.singleRcvBuf[0] = rcvByte;
                try {
                    ChainResult cr = this.protoStack.onRcv(this.protoCtx, null, this.singleRcvBuf, null);
                    if (cr.dataSize() > 0) {
                        appendSoSndTask(toSoSndData(Futures.buildNoop(), cr.takeData()));
                    }
                    this.finishInputClose(cr);
                } finally {
                    this.singleRcvBuf[0] = null;
                }
            }
        } finally {
            this.flushPendingIo();
        }
    }

    /** Deliver remote transport EOF after the last receive callback, without discarding queued output. */
    public void notifyInputClosed() throws Throwable {
        try {
            synchronized (this) {
                if (this.closeStatus.get()) {
                    if (this.asyncChannel.isOutputShutdown() && this.gracefulPeerDrainMillis() > 0) {
                        this.dispose(null, true);
                    }
                    return;
                }

                if (this.protoStack.isInputClosed()) {
                    return;
                }

                ChainResult cr = this.protoStack.endInput(this.protoCtx);
                if (cr.dataSize() > 0) {
                    appendSoSndTask(toSoSndData(Futures.buildNoop(), cr.takeData()));
                }
                this.finishInputClose(cr);
            }
        } finally {
            this.flushPendingIo();
        }
    }

    private void finishInputClose(ChainResult result) {
        if (this.protoStack.isInputFailed() || this.protoStack.isInputClosed() && result.getError() != null) {
            if (this.inputShutdownFuture != null) {
                this.inputShutdownFuture.failed(result.getError() != null ? result.getError() : new SoInputCloseException("Input processing failed"));
            }
            this.close();
        } else if (this.protoStack.isInputComplete()) {
            boolean publish = !this.inputClosePublished;
            this.inputClosePublished = true;
            SoInputCloseEvent inputClosed = this.inputCloseEvent();
            if (this.inputShutdownFuture != null) {
                this.inputShutdownFuture.completed(this);
            }
            if (publish) {
                this.soContext.publishEvent(SoEventObject.of(this, SoInputCloseEvent.class, inputClosed));
            }
            if (this.isOutputClosed()) {
                this.close();
            }
        }
    }

    /**
     * Route an inbound or outbound exception into the error handling flow of the matching pipeline direction.
     * @param isRcv when {@code true}, handle it on the receive side; otherwise on the send side
     * @param e exception to handle
     * @throws Throwable thrown when pipeline error handling itself fails
     */
    protected void notifyError(boolean isRcv, Throwable e) throws Throwable {
        try {
            synchronized (this) {
                ChainResult cr = isRcv ?//
                        this.protoStack.onRcv(this.protoCtx, null, null, e) ://
                        this.protoStack.onSnd(this.protoCtx, null, null, e);
                if (cr.dataSize() > 0) {
                    appendSoSndTask(toSoSndData(Futures.buildNoop(), cr.takeData()));
                }
            }
        } finally {
            this.flushPendingIo();
        }
    }

    /** Fire a network event from the current channel into the inbound pipeline. */
    public <T> void fireEvent(Class<T> eventType, T event) {
        this.notifyEvent(true, null, eventType, event);
    }

    /**
     * Deliver a network event toward the specified direction and starting handler.
     * @param isRcv when {@code true}, propagate from the receive side; otherwise from the send side
     * @param stackName starting handler name; when {@code null}, use the default entry for the current direction
     * @param eventType event type
     * @param event event object
     * @param <T> event type
     */
    protected <T> void notifyEvent(boolean isRcv, String stackName, Class<T> eventType, T event) {
        if (isRcv) {
            this.soContext.notifyRcvEvent(this.channelId, stackName, SoEventObject.of(this, eventType, event));
        } else {
            this.soContext.notifySndEvent(this.channelId, stackName, SoEventObject.of(this, eventType, event));
        }
    }

    /** Own event execution and its queued recovery, regardless of the event's entry point. */
    void dispatchEvent(boolean isRcv, String stackName, SoEvent event) {
        try {
            if (isRcv && event.getData() instanceof SoInputCloseEvent) {
                this.notifyInputClosed();
            } else {
                boolean reachedBoundary = isRcv ? this.protoStack.onRcvEvent(this.protoCtx, stackName, event) : this.protoStack.onSndEvent(this.protoCtx, stackName, event);
                if (reachedBoundary) {
                    this.soContext.publishEvent(event);
                }
            }
        } catch (Throwable error) {
            SoException failure = error instanceof SoException ? (SoException) error : isRcv ? new SoRcvException(error.getMessage(), error) : new SoSndException(error.getMessage(), error);
            if (isRcv) {
                this.soContext.notifyRcvChannelException(this.channelId, false, failure);
            } else {
                this.soContext.notifySndChannelException(this.channelId, false, failure);
            }
        } finally {
            this.protoCtx.drainRecoveryIfIdle();
            this.flushPendingIo();
        }
    }

    /**
     * Send data to the remote peer. Network I/O transmission runs asynchronously.
     * <p>The data passes through the application-layer protocol stack.</p>
     */
    public Future<?> sendData(Object writeData) {
        Objects.requireNonNull(writeData, "the send data is null.");
        return this.sendOrFlush(new Object[] { writeData }, null);
    }

    /**
     * Send data to the remote peer. Network I/O transmission runs asynchronously.
     * <p>The data passes through the application-layer protocol stack.</p>
     */
    public Future<NetChannel> sendData(Object writeData, String stackName) {
        Objects.requireNonNull(writeData, "the send data is null.");
        return this.sendOrFlush(new Object[] { writeData }, stackName);
    }

    /**
     * Send data to the remote peer. Network I/O transmission runs asynchronously.
     * <p>The data passes through the application-layer protocol stack.</p>
     */
    public Future<?> sendData(Object[] writeData) {
        Objects.requireNonNull(writeData, "the send data is null.");
        return this.sendOrFlush(writeData, null);
    }

    /**
     * Send data to the remote peer. Network I/O transmission runs asynchronously.
     * <p>The data passes through the application-layer protocol stack.</p>
     */
    public Future<NetChannel> sendData(Object[] writeData, String stackName) {
        Objects.requireNonNull(writeData, "the send data is null.");
        return this.sendOrFlush(writeData, stackName);
    }

    /** Flush all pending outbound data through the full protocol stack. */
    public Future<NetChannel> flush() {
        return this.sendOrFlush(null, null);
    }

    /**
     * Flush outbound data toward the remote peer. Network I/O transmission runs asynchronously.
     * <p>The data passes through the application-layer protocol stack.</p>
     */
    public Future<?> flush(String stackName) {
        return this.sendOrFlush(null, stackName);
    }

    /** Queue already encoded data for transport, bypassing the protocol pipeline. */
    protected Future<NetChannel> sendEncoded(Object[] writeData) {
        return this.sendEncoded(writeData, false);
    }

    /** An admitted send may initiate graceful closure while its encoder is still running. */
    Future<NetChannel> sendEncoded(Object[] writeData, boolean admitted) {
        Future<NetChannel> future = new BasicFuture<>();
        SoSndData sndData = null;

        try {
            synchronized (this) {
                if (this.isOutputClosed() || (!admitted && this.rejectsPipelineOutput(true))) {
                    releaseEncodedData(writeData);
                    future.failed(new SoCloseException("the channel is closed."));
                    return future;
                }

                sndData = toSoSndData(future, writeData);
                appendSoSndTask(sndData);
            }

            this.flushPendingIo();
        } catch (Throwable e) {
            logger.error("snd(" + this.channelId + ") sendEncoded failed, " + e.getMessage(), e);
            if (sndData != null) {
                sndData.failed(e);
            } else {
                future.failed(e);
            }
        }
        return future;
    }

    /**
     * Run the RCV pipeline on the caller thread and return its produced output directly,
     * bypassing the transport and the {@code PlayLoad} subscription dispatch.
     * @param rcvData the data to feed into the RCV pipeline
     * @return the output produced by the RCV pipeline
     * @throws Throwable thrown when pipeline execution fails
     */
    protected Object[] receiveDataDirect(Object[] rcvData) throws Throwable {
        try {
            ChainResult cr = this.protoStack.onRcvDirect(this.protoCtx, null, rcvData, null);
            return cr.takeData();
        } finally {
            this.flushPendingIo();
        }
    }

    /**
     * Run the SND pipeline on the caller thread and return its produced output directly,
     * bypassing the transport send queue.
     * @param sndData the data to feed into the SND pipeline
     * @return the output produced by the SND pipeline
     * @throws Throwable thrown when pipeline execution fails
     */
    protected Object[] sendDataDirect(Object[] sndData) throws Throwable {
        try {
            ChainResult cr = this.protoStack.onSnd(this.protoCtx, null, sndData, null);
            return cr.takeData();
        } finally {
            this.flushPendingIo();
        }
    }

    private Future<NetChannel> sendOrFlush(Object[] writeData, String stackName) {
        Future<NetChannel> future = newFutureForSend(writeData != null);
        if (future.isDone()) {
            return future;
        }

        if (NetChannel.isCurrentThreadInPipeline(this)) {
            IllegalStateException ex = new IllegalStateException("snd(" + this.channelId + ") channel.send()/flush() is not allowed while current thread is in this channel's pipeline call chain.");
            logger.error("snd(" + this.channelId + ") illegal reentrant send detected.", ex);
            future.failed(ex);
            return future;
        }

        SoSndData sndData = null;
        Future<NetChannel> result = future;

        try {
            synchronized (this) {
                boolean outputClosed = this.isClose() || this.isOutputClosed();
                if (outputClosed || writeData != null && this.outputShutdownFuture != null) {
                    future.failed(new SoCloseException("the channel output is closed."));
                    return future;
                }

                ChainResult cr = this.protoStack.onSnd(this.protoCtx, stackName, writeData, null);
                result = cr.completeSend(future);
                // Stateful encoders (including TLS) require transport order to match encoding order.
                sndData = toSoSndData(future, cr.takeData());
                appendSoSndTask(sndData);
                this.finishInputClose(cr);
            }
            this.flushPendingIo();
        } catch (Throwable e) {
            logger.error("snd(" + this.channelId + ") failed, " + e.getMessage(), e);
            if (sndData != null) {
                sndData.failed(e);
            } else {
                future.failed(e);
            }
        }
        return result;
    }

    private SoSndData toSoSndData(Future<NetChannel> future, Object[] dataArray) {
        Object[] wrap = dataArray;
        try {
            if (dataArray.length == 0) {
                return new SoSndData(0, EMPTY_BYTEBUF_ARRAY, future, this);
            }

            // Fast path: when all elements are ByteBuf, reuse dataArray directly.
            boolean allByteBuf = true;
            long sendSize = 0;

            for (int i = 0; i < dataArray.length; i++) {
                Object buf = dataArray[i];
                if (buf instanceof ByteBuf tmpBuf) {
                    sendSize += tmpBuf.readableBytes();
                    tmpBuf.markWriter();
                } else {
                    allByteBuf = false;
                    break;
                }
            }
            if (allByteBuf) {
                return new SoSndData(sendSize, dataArray, future, this);
            }

            // Slow path: only byte[] and ByteBuffer elements require replacement.
            sendSize = 0;
            for (int i = 0; i < dataArray.length; i++) {
                Object buf = dataArray[i];
                if (buf instanceof byte[]) {
                    if (wrap == dataArray) {
                        wrap = dataArray.clone();
                    }
                    wrap[i] = ByteBuf.wrap((byte[]) buf);
                    sendSize = sendSize + ((byte[]) buf).length;
                } else if (buf instanceof ByteBuffer) {
                    if (wrap == dataArray) {
                        wrap = dataArray.clone();
                    }
                    wrap[i] = ByteBuf.wrap((ByteBuffer) buf);
                    sendSize = sendSize + ((ByteBuffer) buf).remaining();
                } else if (buf instanceof ByteBuf tmpBuf) {
                    sendSize = sendSize + tmpBuf.readableBytes();
                    tmpBuf.markWriter();
                }
            }

            return new SoSndData(sendSize, wrap, future, this);
        } catch (Throwable failure) {
            // Dropped encoded bytes cannot be retried on a stateful connection.
            this.closeStatus.set(true);
            releaseEncodedData(wrap);
            try {
                this.soContext.doCloseChannel(this, "encoded output conversion failed", failure);
            } catch (Throwable cleanupFailure) {
                logger.error("channel(" + this.channelId + ") conversion failure cleanup failed.", cleanupFailure);
            }
            throw failure;
        }
    }

    private Future<NetChannel> newFutureForSend(boolean sending) {
        Future<NetChannel> future = new BasicFuture<>();
        if (this.protoStack.getSndSlotSize() == 0) {
            logger.info("snd(" + this.channelId + ") the ProtoStackChain slot is full.");
            future.failed(ProtoFullException.INSTANCE);
            return future;
        }

        boolean outputClosed = this.isClose() || this.isOutputClosed();
        if (outputClosed || sending && this.outputShutdownFuture != null) {
            future.failed(new SoCloseException("the channel is closed."));
            return future;
        }

        return future;
    }

    private void appendSoSndTask(SoSndData wTask) {
        if (this.soContext.getConfig().isPrintLog()) {
            logger.info("snd(" + this.channelId + ") appendSoSndTask, dataSize is " + wTask.getDataSize() + ", closeStatus is " + this.closeStatus.get());
        }

        if (this.isOutputClosed()) {
            wTask.failed(new SoCloseException("the channel is closed."));
            return;
        }

        this.wContext.offer(wTask);
        // Close may have purged the queue between the first check and this offer.
        if (this.isOutputClosed()) {
            this.wContext.purge(new SoCloseException("the channel is closed."));
        }
    }

    void flushPendingIo() {
        this.checkPendingRead();
        // Nested pipeline sends only enqueue. Transport callbacks must not hold the pipeline lock.
        if (!this.wContext.isEmpty() && !Thread.holdsLock(this)) {
            this.asyncChannel.write(this, this.wContext);
        }
    }

    SoInputCloseEvent inputCloseEvent() {
        return this.inputShutdownFuture != null ? SoInputCloseEvent.LOCAL : SoInputCloseEvent.INSTANCE;
    }

    private boolean isSendClosed() {
        return this.isClose() || this.outputShutdownFuture != null || this.isOutputClosed();
    }

    /**
     * Called after accepted output and farewell data have drained.
     * Maximum time this transport allows for peer EOF after graceful output shutdown.
     */
    protected int gracefulPeerDrainMillis() {
        return 0;
    }

    private int finishOutputClose(boolean waitingForPeer) throws Exception {
        synchronized (this) {
            if (this.closeCleanupStarted.get()) {
                return 0;
            }

            if (this.closeStatus.get() || this.outputShutdownFuture == null) {
                int peerDrainMillis = this.gracefulPeerDrainMillis();
                if (!waitingForPeer && peerDrainMillis > 0 && !this.isTransportInputClosed()) {
                    if (!this.asyncChannel.isOutputShutdown()) {
                        this.asyncChannel.shutdownOutput();
                    }
                    this.notifyOutputClosed();
                    // A fast peer may already have answered the FIN.
                    if (!this.isTransportInputClosed()) {
                        return peerDrainMillis;
                    }
                }
                this.dispose(null, true);
                return 0;
            }

            if (!this.asyncChannel.isOutputShutdown()) {
                this.asyncChannel.shutdownOutput();
            }
            this.notifyOutputClosed();
            this.closeTaskStarted = false;
            if (this.closeStatus.get() || this.protoStack.isInputComplete()) {
                this.soContext.notifyChannelClose(this.channelId, false);
            }
            return 0;
        }
    }

    private void notifyOutputClosed() {
        if (this.outputCloseNotified) {
            return;
        }

        this.outputCloseNotified = true;
        this.dispatchEvent(false, null, SoEventObject.of(this, SoOutputCloseEvent.class, SoOutputCloseEvent.INSTANCE));

        if (this.outputShutdownFuture != null) {
            this.outputShutdownFuture.completed(this);
        }
    }

    /** Full closure must not leave a pending directional operation waiting forever. */
    private void finishShutdownFutures(Throwable cause) {
        synchronized (this) {
            Throwable failure = cause != null ? cause : new SoCloseException("The channel closed before directional shutdown finished");
            if (this.inputShutdownFuture != null && !this.inputShutdownFuture.isDone()) {
                this.inputShutdownFuture.failed(failure);
            }
            if (this.outputShutdownFuture != null && !this.outputShutdownFuture.isDone()) {
                if (this.outputCloseNotified) {
                    this.outputShutdownFuture.completed(this);
                } else {
                    this.outputShutdownFuture.failed(failure);
                }
            }
        }
    }

    /** Apply output admission for application writes and flushes called from the pipeline. */
    boolean rejectsPipelineOutput(boolean sending) {
        boolean outputStopping = this.isClose() || this.isOutputClosed() || (sending && this.outputShutdownFuture != null);
        return outputStopping && !this.protoCtx.isClosingOutput();
    }

    private boolean hasPendingOutput() {
        synchronized (this) {
            return this.wContext.hasPendingData() || this.protoStack.hasQueuedSend();
        }
    }

    private boolean fireCloseEvent() {
        synchronized (this) {
            if (this.isOutputClosed()) {
                return true;
            }
            if (this.hasPendingOutput()) {
                return false;
            }

            SoEvent event = SoEventObject.of(this, SoCloseEvent.class, SoCloseEvent.INSTANCE);
            this.protoCtx.runClosingOutput(() -> this.dispatchEvent(false, null, event));
            return true;
        }
    }

    /**
     * Run the full SND pipeline and enqueue the resulting bytes for sending while bypassing the
     * {@code closeStatus} guard. The close task uses it so farewell
     * frames such as TLS {@code close_notify} can still be flushed after the close flow has started.
     */
    private void flushForClose() {
        try {
            synchronized (this) {
                this.protoCtx.runClosingOutput(this::enqueueCloseOutput);
            }
        } finally {
            try {
                this.flushPendingIo();
            } catch (Throwable e) {
                if (isExpectedCloseDuringFlush(e)) {
                    this.wContext.purge(new SoCloseException("the channel is closed.", e));
                } else {
                    logger.error("snd(" + this.channelId + ") flushForClose failed, " + e.getMessage(), e);
                    this.wContext.purge(e);
                }
                this.failOutputShutdown(e);
            }
        }
    }

    /** Drain accepted output, publish farewell data, then finish directional or full closure. */
    private final class CloseTask extends DefaultSoTask {
        private boolean eventFired;
        private boolean waitingForPeer;

        @Override
        protected void doWork(int retryCnt) {
            if (closeCleanupStarted.get()) {
                this.finishTask();
                return;
            }

            if (isOutputClosed() && hasPendingOutput()) {
                SoCloseException failure = new SoCloseException("Transport output closed before pending data drained");
                soContext.doCloseChannel(NetChannel.this, "output closed with pending data", failure);
                this.finishTask();
                return;
            }

            flushForClose();
            boolean needWaiting = hasPendingOutput();
            if (soContext.getConfig().isPrintLog()) {
                logger.info("channel(" + channelId + ") graceful close" + (needWaiting ? ", waiting for output." : "."));
            }
            if (needWaiting) {
                this.delayTask(1, TimeUnit.MILLISECONDS);
                return;
            }

            if (!this.eventFired) {
                this.eventFired = fireCloseEvent();
                flushForClose();
                this.continueTask();
                return;
            }

            try {
                int peerDrainMillis = finishOutputClose(this.waitingForPeer);
                if (peerDrainMillis > 0) {
                    this.waitingForPeer = true;
                    this.delayTask(peerDrainMillis, TimeUnit.MILLISECONDS);
                } else {
                    this.finishTask();
                }
            } catch (Exception error) {
                this.failedTask(error);
            }
        }
    }

    private void enqueueCloseOutput() {
        SoSndData sndData = null;
        Object[] closeData = null;

        try {
            // Close retries must not turn bounded protocol output into an unbounded transport backlog.
            if (this.isOutputClosed() || this.wContext.hasPendingData()) {
                return;
            }

            ChainResult cr = this.protoStack.onSnd(this.protoCtx, null, null, null);
            closeData = cr.takeData();
            if (cr.getError() != null) {
                throw cr.getError();
            }
            if (cr.getStatus() == ProtoStatus.Abort) {
                throw new SoSndException("Output processing aborted");
            }
            if (closeData.length == 0) {
                return;
            }
            if (!this.asyncChannel.isOpen()) {
                releaseEncodedData(closeData);
                return;
            }

            Future<NetChannel> completion = Futures.buildNoop();
            Object[] output = closeData;
            closeData = null;
            sndData = toSoSndData(completion, output);

            if (!this.asyncChannel.isOpen()) {
                sndData.failed(new SoCloseException("the channel is closed."));
                return;
            }

            appendSoSndTask(sndData);
        } catch (Throwable e) {
            if (isExpectedCloseDuringFlush(e)) {
                SoCloseException closeError = new SoCloseException("the channel is closed.", e);
                if (sndData != null) {
                    if (!this.wContext.isEmpty()) {
                        this.wContext.purge(closeError);
                    } else {
                        sndData.failed(closeError);
                    }
                } else {
                    releaseEncodedData(closeData);
                }
                this.failOutputShutdown(e);
                return;
            }

            logger.error("snd(" + this.channelId + ") flushForClose failed, " + e.getMessage(), e);
            if (sndData != null) {
                if (!this.wContext.isEmpty()) {
                    this.wContext.purge(e);
                } else {
                    sndData.failed(e);
                }
            } else {
                releaseEncodedData(closeData);
            }
            this.failOutputShutdown(e);
        }
    }

    private void failOutputShutdown(Throwable failure) {
        Future<NetChannel> pending = this.outputShutdownFuture;
        if (pending != null && !pending.isDone()) {
            try {
                pending.failed(failure);
            } finally {
                this.closeNow();
            }
        }
    }

    private static void releaseEncodedData(Object[] closeData) {
        if (closeData == null) {
            return;
        }
        for (Object item : closeData) {
            SoUtils.release(item);
        }
    }

    private static boolean isExpectedCloseDuringFlush(Throwable error) {
        for (Throwable current = error; current != null; current = current.getCause()) {
            if (current instanceof SoCloseException || current instanceof ClosedChannelException || current instanceof ShutdownChannelGroupException) {
                return true;
            }
        }
        return false;
    }

    /** Schedules a flush through the channel pipeline after a protocol deadline. */
    public Timeout scheduleFlush(String stackName, long delay, TimeUnit unit) {
        return this.soContext.scheduleTimeout(timeout -> {
            if (!this.isClose()) {
                this.flush(stackName);
            }
        }, delay, unit);
    }

    /**
     * Install a timer that triggers a read timeout if no network data is received within the configured period.
     * @see SoConfig#getSoReadTimeoutMs()
     */
    public void setReadTimeout() {
        NetListen listen = this.getListen();
        SoConfig config = listen != null ? listen.getConfig() : this.getConfig();
        if (config.getSoReadTimeoutMs() > 0) {
            this.setReadTimeout(config.getSoReadTimeoutMs(), TimeUnit.MILLISECONDS);
        } else {
            this.setReadTimeout(6, TimeUnit.SECONDS);
        }
    }

    /**
     * Install a timer that triggers a read timeout if no network data is received within the specified period.
     */
    public void setReadTimeout(int timeout, TimeUnit unit) {
        final class CheckTimeout implements TimerTask {
            private final long lastRcvTime;
            private final long waitTimeMs;

            public CheckTimeout(long lastRcvTime, long waitTimeMs) {
                this.lastRcvTime = lastRcvTime;
                this.waitTimeMs = waitTimeMs;
            }

            @Override
            public void run(Timeout timeout) {
                if (getLastRcvTime() <= this.lastRcvTime) {
                    SoReadTimeoutException readTimeout = new SoReadTimeoutException("no data was received with " + this.waitTimeMs + " milliseconds.");
                    soContext.notifyRcvChannelException(channelId, false, readTimeout);
                }
            }
        }

        long waitTimeMs = unit.toMillis(timeout);
        this.soContext.newTimeout(new CheckTimeout(this.monitor.getLastRcvTime(), waitTimeMs), timeout, unit);
    }

    /**
     * Wait for new data to arrive within the configured SoReadTimeoutMs interval.
     * @see SoConfig#getSoReadTimeoutMs()
     */
    public void waitReceive() throws InterruptedException, SoReadTimeoutException {
        NetListen listen = this.getListen();
        SoConfig config = listen != null ? listen.getConfig() : this.getConfig();
        if (config.getSoReadTimeoutMs() > 0) {
            this.waitReceive(config.getSoReadTimeoutMs(), TimeUnit.MILLISECONDS);
        } else {
            this.waitReceive(6, TimeUnit.SECONDS);
        }
    }

    /**
     * Wait for new data to arrive within the specified timeout.
     * @param timeout maximum wait; zero expires immediately
     * @param unit timeout unit
     * @throws IllegalArgumentException if timeout is negative
     * @see SoConfig#getSoReadTimeoutMs()
     */
    public void waitReceive(int timeout, TimeUnit unit) throws InterruptedException, SoReadTimeoutException {
        Objects.requireNonNull(unit, "unit is null.");
        if (timeout < 0) {
            throw new IllegalArgumentException("timeout must not be negative.");
        }

        long waitNanos = unit.toNanos(timeout);
        long startTime = System.nanoTime();

        synchronized (this.readTimeoutSyncObj) {
            long generation = this.readGeneration;
            this.readWaiters++;
            try {
                while (generation == this.readGeneration) {
                    long remaining = waitNanos - (System.nanoTime() - startTime);
                    if (remaining <= 0) {
                        throw new SoReadTimeoutException("no data was received with " + timeout + " " + unit + ".");
                    }

                    TimeUnit.NANOSECONDS.timedWait(this.readTimeoutSyncObj, remaining);
                }
            } finally {
                this.readWaiters--;
            }
        }
    }

    /**
     * Print the current pipeline state and its backtrace to System.out.
     */
    public void printStackTrace() {
        printStackTrace(System.out);
    }

    /**
     * Print the current pipeline state and its backtrace to the specified stream.
     * @param s {@code PrintStream} used for output
     */
    public void printStackTrace(PrintStream s) {
        SoUtils.printStackTrace(s, this, this.protoStack);
    }
}
