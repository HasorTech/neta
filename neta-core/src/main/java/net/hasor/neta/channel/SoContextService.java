/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel;
import java.io.Closeable;
import java.io.IOException;
import java.net.SocketAddress;
import java.nio.channels.SelectableChannel;
import java.nio.channels.SelectionKey;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import net.hasor.cobble.concurrent.ThreadUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.concurrent.timer.HashedWheelTimer;
import net.hasor.cobble.concurrent.timer.Timeout;
import net.hasor.cobble.concurrent.timer.TimerTask;
import net.hasor.cobble.function.Release;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ReferenceHolder;

/**
 * Default implementation of {@link SoContext} and the shared runtime container for a single
 * {@link NetManager}.
 * <p>It owns transport-agnostic shared resources such as the byte buffer allocator, I/O executor,
 * worker executor, timer wheel, active channel registry, and the subscription list used to
 * dispatch {@link PlayLoad} events.</p>
 * <p>It is also responsible for coordinating channel lifecycle operations, error reporting, and
 * shutdown ordering.</p>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 * @see SoContext
 * @see SoTaskExecutor
 * @see NetManager
 */
public class SoContextService implements SoContext {
    private static final ThreadLocal<Boolean> IO_THREAD = new ThreadLocal<>();
    private static final Logger               logger    = Logger.getLogger(SoContextService.class);
    private final        AtomicLong           nextID    = new AtomicLong(0);
    private final        NetConfig            config;
    private final        NetManager           manager;
    private final        ByteBufAllocator     allocator;

    private final Queue<SubscriptionEntry> listeners      = new ConcurrentLinkedQueue<>();
    private final Queue<SubscriptionEntry> eventListeners = new ConcurrentLinkedQueue<>();

    private final    HashedWheelTimer        globalTimer;
    private final    SoIoExecutor            ioExecutor;
    private final    SoTaskExecutor          eventExecutor;
    private final    ReentrantReadWriteLock  closeSyncLock;
    private final    Map<Long, SoChannel<?>> channelMap;
    private final    Queue<NetListen>        listenList;
    private volatile boolean                 closeStatus;

    SoContextService(NetConfig netConf, NetManager manager) {
        this.manager = manager;
        this.allocator = netConf.getBufAllocator() == null ? ByteBufAllocator.DEFAULT : netConf.getBufAllocator();
        this.config = Objects.requireNonNull(netConf);
        ClassLoader classLoader = this.config.getClassLoader();
        if (classLoader == null) {
            classLoader = SoContextService.class.getClassLoader();
        }

        SoThreadFactory threadFactory = netConf.getThreadFactory();
        if (threadFactory == null) {
            threadFactory = (loader, nameTemplate) -> ThreadUtils.threadFactory(loader, nameTemplate, true);
        }

        // timer
        ThreadFactory timerThread = ThreadUtils.daemonThreadFactory(classLoader, "Neta-Timer");
        this.globalTimer = new HashedWheelTimer(timerThread, 50, TimeUnit.MILLISECONDS);
        this.globalTimer.start();

        // io exec
        int defaultProcess = this.config.getIoThreads();
        if (defaultProcess < 1) {
            defaultProcess = Math.max(Runtime.getRuntime().availableProcessors() / 4, 1);
        }
        ThreadFactory ioThreadFactory = threadFactory.newFactory(classLoader, "Neta-IO-%s");
        this.ioExecutor = new SoIoExecutor(defaultProcess, task -> ioThreadFactory.newThread(() -> {
            IO_THREAD.set(Boolean.TRUE);
            try {
                task.run();
            } finally {
                IO_THREAD.remove();
            }
        }));

        // task exec
        int taskWorkSize = netConf.getTaskThreads();
        if (taskWorkSize < 1) {
            taskWorkSize = Runtime.getRuntime().availableProcessors();
        }
        this.eventExecutor = new SoTaskExecutor(this.config, classLoader, threadFactory, taskWorkSize);

        this.closeStatus = false;
        this.closeSyncLock = new ReentrantReadWriteLock(true);
        this.channelMap = new ConcurrentHashMap<>();
        this.listenList = new ConcurrentLinkedQueue<>();
    }

    static boolean isIoThread() {
        return Boolean.TRUE.equals(IO_THREAD.get());
    }

    private static void doCloseChannel(boolean now, SoChannel<?> channel, List<Future<?>> waitFinish) {
        if (now) {
            channel.closeNow();
        } else {
            waitFinish.add(channel.close());
        }
    }

    /** Generate a unique channel ID using a monotonically increasing sequence. */
    public long nextID() {
        return nextID.incrementAndGet();
    }

    /** {@inheritDoc} */
    @Override
    public NetConfig getConfig() {
        return this.config;
    }

    /** {@inheritDoc} */
    @Override
    public ByteBufAllocator getByteBufAllocator() {
        return this.allocator;
    }

    /** {@inheritDoc} */
    @Override
    public SocketAddress getRemoteAddress(long channelId) {
        SoChannel<?> channel = this.channelMap.get(channelId);
        if (channel == null) {
            return null;
        } else {
            return channel.getRemoteAddr();
        }
    }

    /** Return the I/O executor. Its transport owner controls shutdown; callers must not stop it independently. */
    public ExecutorService getIoExecutor() {
        return this.ioExecutor;
    }

    /** Return whether new connection sockets may currently be accepted. */
    public boolean acceptChannel(SocketAddress remoteAddress) {
        return !this.closeStatus;
    }

    /** Return whether the specified channel has already closed. */
    @Override
    public boolean isClose(long channelId) {
        SoChannel<?> channel = this.channelMap.get(channelId);
        return channel == null || channel.isClose();
    }

    /** Return whether the context itself has entered the closed state. */
    public boolean isClose() {
        return this.closeStatus;
    }

    /** {@inheritDoc} */
    @Override
    public SoChannel<?> findChannel(long channelId) {
        return this.channelMap.get(channelId);
    }

    /** Register a channel or listener and trigger init/active lifecycle callbacks when needed. */
    public void initChannel(SoChannel<?> channel, boolean init) throws Throwable {
        long channelId = channel.getChannelId();
        try {
            this.closeSyncLock.readLock().lock();

            if (this.closeStatus) {
                throw new SoException("context is closed, cannot init channel.");
            }

            if (this.channelMap.putIfAbsent(channelId, channel) != null) {
                throw new SoException("channelId already exists.");
            }

            if (channel instanceof NetListen listen) {
                this.listenList.add(listen);
            }
        } finally {
            this.closeSyncLock.readLock().unlock();
        }

        // init
        if (init && channel instanceof NetChannel netChannel) {
            try {
                netChannel.initPipeline();
            } catch (Throwable e) {
                // Roll back registration if initialization fails.
                this.channelMap.remove(channelId, channel);
                throw e;
            }

            if (!channel.isClose() && netChannel.getListen() != null) {
                netChannel.getListen().notifyAccept(netChannel);
            }
        }
    }

    @Override
    public SubscribeHolder subscribe(long channelId, PlayLoadListener listener) {
        return this.subscribe(channelId, SubscribeMode.ASYNC, listener);
    }

    /** {@inheritDoc} */
    @Override
    public SubscribeHolder subscribe(long channelId, SubscribeMode mode, PlayLoadListener listener) {
        return this.subscribe(p -> p.getSource().getChannelId() == channelId, mode, listener);
    }

    /** {@inheritDoc} */
    @Override
    public SubscribeHolder subscribe(final Predicate<PlayLoad> select, final PlayLoadListener listener) {
        return this.subscribe(select, SubscribeMode.ASYNC, listener);
    }

    /** {@inheritDoc} */
    @Override
    public SubscribeHolder subscribe(final Predicate<PlayLoad> select, SubscribeMode mode, final PlayLoadListener listener) {
        if (listener == null) {
            return null;
        }

        mode = (mode == null) ? SubscribeMode.ASYNC : mode;
        SubscriptionEntry subscription = new SubscriptionEntry(this.listeners, select, mode, listener, SoContextService::retainMessage, SoContextService::releaseMessage);
        this.listeners.add(subscription);
        return subscription;
    }

    @Override
    public SubscribeHolder subscribeEvent(long channelId, PlayLoadListener listener) {
        return this.subscribeEvent(channelId, SubscribeMode.ASYNC, listener);
    }

    @Override
    public SubscribeHolder subscribeEvent(long channelId, SubscribeMode mode, PlayLoadListener listener) {
        return this.subscribeEvent(payload -> payload.getSource().getChannelId() == channelId, mode, listener);
    }

    @Override
    public SubscribeHolder subscribeEvent(Predicate<PlayLoad> select, PlayLoadListener listener) {
        return this.subscribeEvent(select, SubscribeMode.ASYNC, listener);
    }

    @Override
    public SubscribeHolder subscribeEvent(Predicate<PlayLoad> select, SubscribeMode mode, PlayLoadListener listener) {
        if (listener == null) {
            return null;
        }

        SubscribeMode delivery = mode == null ? SubscribeMode.ASYNC : mode;
        SubscriptionEntry subscription = new SubscriptionEntry(this.eventListeners, select, delivery, listener, SoContextService::retainEvent, SoContextService::releaseEvent);
        this.eventListeners.add(subscription);
        return subscription;
    }

    void publishEvent(SoEvent event) {
        // The close task sends this signal before draining pending protocol output.
        if (this.eventListeners.isEmpty() || event.getData() == SoCloseEvent.INSTANCE) {
            return;
        }

        Object payload = event.getData();
        boolean syncOnly = !(payload instanceof ReferenceHolder) && (payload instanceof Release || payload instanceof Closeable);
        PlayLoad notification = PlayLoadObject.ofEvent(event);
        for (SubscriptionEntry listener : this.eventListeners) {
            try {
                if ((!syncOnly || listener.getSubscribeMode() == SubscribeMode.SYNC) && listener.matches(notification)) {
                    listener.dispatch(notification);
                }
            } catch (Exception e) {
                logger.error("event(" + event.getSource().getChannelId() + ") dispatch failed", e);
            }
        }
    }

    private static PlayLoad retainEvent(PlayLoad payload) {
        SoEvent event = payload.getEvent();
        if (event.getData() instanceof ReferenceHolder holder) {
            SoEvent retainedEvent = SoEventObject.of(event.getSource(), event.getEventType(), holder.retain());
            return PlayLoadObject.ofEvent(retainedEvent);
        }
        return payload;
    }

    private static void releaseEvent(PlayLoad payload) {
        SoEvent event = payload.getEvent();
        if (event.getData() instanceof ReferenceHolder holder) {
            holder.release();
        }
    }

    private void deliverPayload(PlayLoadListener listener, PlayLoad payload) {
        try {
            listener.onEvent(payload);
        } catch (Exception e) {
            String direction = payload.isInbound() ? "rcv" : payload.isOutbound() ? "snd" : "event";
            logger.error(direction + "(" + payload.getSource().getChannelId() + ") trigger " + listener.getClass().getName() + " has error " + e.getMessage(), e);
        }
    }

    private static PlayLoad retainMessage(PlayLoad payload) {
        if (payload.isSuccess() && payload.getData() instanceof ByteBuf byteBuf) {
            return PlayLoadObject.of(payload.getSource(), byteBuf.retain(), payload.isInbound(), payload.isOutbound());
        }
        return payload;
    }

    private static void releaseMessage(PlayLoad payload) {
        if (payload.isSuccess() && payload.getData() instanceof ByteBuf byteBuf) {
            byteBuf.release();
        }
    }

    /** Trigger an event. */
    @Deprecated
    public void trigger(PlayLoad data) {
        String prefix;
        if (data.isInbound()) {
            prefix = "rcv";
        } else if (data.isOutbound()) {
            prefix = "snd";
        } else {
            prefix = "event";
        }

        boolean hasDelivered = false;
        try {
            for (SubscriptionEntry listener : this.listeners) {
                try {
                    if (listener.matches(data)) {
                        // Ownership is delivered even if the callback subsequently throws.
                        hasDelivered = true;
                        listener.dispatch(data);
                    }
                } catch (Exception e) {
                    logger.error(prefix + "(" + data.getSource().getChannelId() + ") dispatch failed: " + e.getMessage(), e);
                }
            }

            if (!hasDelivered && logger.isDebugEnabled()) {
                String msg = prefix + "(" + data.getSource().getChannelId() + ") There are no program at the tail of the ProtoStackChain, Skipping event: ";
                logger.debug(msg + data.getData());
            }
        } finally {
            // Inbound queues transfer ownership; virtual outbound events borrow send-request data.
            if (!hasDelivered && data.isSuccess() && data.isInbound()) {
                SoUtils.release(data.getData());
            }
        }
    }

    /** {@inheritDoc} */
    @Override
    public NetManager getNetManager() {
        return this.manager;
    }

    void foreachListen(Consumer<NetListen> consumer) {
        this.listenList.forEach(consumer);
    }

    /**
     * Close all listeners and channels owned by the current context.
     * <p>This method executes mutually exclusively with {@link #initChannel(SoChannel, boolean)}.</p>
     * @param now when {@code true}, close immediately; otherwise use the normal asynchronous close flow
     */
    public void closeAll(boolean now) {
        // Mark the context as closed.
        try {
            this.closeSyncLock.writeLock().lock();
            this.closeStatus = true;
        } finally {
            this.closeSyncLock.writeLock().unlock();
        }

        List<Future<?>> waitFinish = new LinkedList<>();

        // Close all NetListen instances.
        while (!this.listenList.isEmpty()) {
            NetListen listen = this.listenList.poll();
            if (listen != null) {
                if (now) {
                    listen.closeNow();
                } else {
                    waitFinish.add(listen.close());
                }
            }
        }

        // Registration has stopped. Closing a parent can also unregister its children.
        for (SoChannel<?> endpoint : this.channelMap.values()) {
            if (!(endpoint instanceof NetChannel channel)) {
                continue;
            }

            if (channel instanceof SoSubChannel subChannel) {
                SoChannel<?> parent = subChannel.getParent();
                if (parent != null && this.channelMap.get(parent.getChannelId()) == parent) {
                    doCloseChannel(now, parent, waitFinish);
                }
            }

            if (this.channelMap.get(channel.getChannelId()) == channel) {
                doCloseChannel(now, channel, waitFinish);
            }
        }

        // Wait for all close operations to finish.
        for (Future<?> future : waitFinish) {
            try {
                future.get(3, java.util.concurrent.TimeUnit.SECONDS);
            } catch (Exception e) {
                // Timeout or other error; continue with the next future.
            }
        }
    }

    /**
     * Shut down all thread pools and the global timer wheel.
     * <p>This method may be called repeatedly. Resources that are already closed are skipped.</p>
     */
    public void shutdown() {
        this.shutdown(true);
    }

    void shutdown(boolean shutdownIoExecutor) {
        if (this.ioExecutor != null) {
            if (shutdownIoExecutor) {
                this.ioExecutor.shutdown();
            }
            try {
                if (!this.ioExecutor.awaitTermination(3, TimeUnit.SECONDS)) {
                    logger.warn("IO executor is still draining completion callbacks.");
                }
            } catch (InterruptedException ie) {
                // Queued native completions own buffers and must not be discarded.
                Thread.currentThread().interrupt();
            }
            if (this.config.isPrintLog() && this.ioExecutor.isTerminated()) {
                logger.info("shutdown ioExecutor done.");
            }
        }

        if (this.eventExecutor != null) {
            try {
                this.eventExecutor.close();
            } catch (Exception e) {
                logger.error("shutdown eventExecutor failed.", e);
            }
        }

        if (this.globalTimer != null) {
            this.globalTimer.stop();
        }
    }

    /** Register a non-blocking socket with the manager's shared I/O selector. */
    public void watchIo(SelectableChannel socket, int operations, Consumer<SelectionKey> ready) throws IOException {
        this.ioExecutor.watch(socket, operations, ready);
    }

    /** Keep socket write retries on the I/O executor, including after a timer delay. */
    public <T> Future<T> submitWrite(DefaultSoTask task, T result) {
        return this.eventExecutor.submitSoTask(task, result, this.ioExecutor);
    }

    /** Transfer one receive operation to a worker. On rejection the caller retains ownership. */
    public boolean dispatchReceive(Runnable receive) {
        return this.eventExecutor.tryExecute(receive);
    }

    /**
     * Submit an event-loop task to the shared executor for asynchronous execution.
     * @param task task to execute
     * @param result value returned by the Future when the task completes successfully
     * @param <T> Future result type
     * @return the corresponding asynchronous result
     */
    public <T> Future<T> submitSoTask(DefaultSoTask task, T result) {
        return this.eventExecutor.submitSoTask(task, result);
    }

    /**
     * Register a timed task on the shared timer wheel.
     * @param task timer task
     * @param delay delay duration
     * @param unit time unit of the delay
     */
    protected void newTimeout(TimerTask task, long delay, TimeUnit unit) {
        this.scheduleTimeout(task, delay, unit);
    }

    Timeout scheduleTimeout(TimerTask task, long delay, TimeUnit unit) {
        return this.globalTimer.newTimeout(task, delay, unit);
    }

    /**
     * Deliver a network event into the inbound pipeline of the specified channel.
     * @param channelId target channel ID
     * @param stackName starting handler name; when {@code null}, delivery starts from the chain head
     * @param event network event to deliver
     */
    public void notifyRcvEvent(long channelId, String stackName, SoEvent event) {
        SoChannel<?> channel = this.channelMap.get(channelId);
        if (channel == null) {
            logger.error("notifyRcvEvent, channel not found. channelId : " + channelId);
            return;
        }

        if (!(channel instanceof NetChannel netChannel)) {
            logger.error("only NetChannel can notifyRcvEvent. channelId : " + channelId);
            return;
        }

        netChannel.dispatchEvent(true, stackName, event);
    }

    /**
     * Deliver a network event into the outbound pipeline of the specified channel.
     * @param channelId target channel ID
     * @param stackName starting handler name; when {@code null}, delivery starts from the chain tail
     * @param event network event to deliver
     */
    public void notifySndEvent(long channelId, String stackName, SoEvent event) {
        SoChannel<?> channel = this.channelMap.get(channelId);
        if (channel == null) {
            logger.error("notifySndEvent, channel not found. channelId : " + channelId);
            return;
        }

        if (!(channel instanceof NetChannel netChannel)) {
            logger.error("only NetChannel can notifySndEvent. channelId : " + channelId);
            return;
        }

        netChannel.dispatchEvent(false, stackName, event);
    }

    /**
     * Handle a listener bind failure and close the corresponding listening channel.
     * @param channelId listening channel ID
     * @param e bind exception
     */
    public void notifyBindChannelException(long channelId, SoBindException e) {
        SoChannel<?> channel = this.channelMap.get(channelId);
        if (channel == null) {
            logger.error("channel not found. channelId : " + channelId, e);
            return;
        }

        if (channel instanceof NetListen) {
            logger.error("ERROR: bindFailed, " + e.getMessage(), e);
            this.doCloseChannel(channel, "bindFailed, " + e.getMessage(), e);
        } else {
            logger.error("only NetChannel can notifyBindException. channelId : " + channelId);
        }
    }

    /**
     * Handle a failure while establishing an outbound connection.
     * @param channelId target channel ID
     * @param doClose when {@code true}, close the channel after delivering the error
     * @param e connection exception
     */
    public void notifyConnectChannelException(long channelId, boolean doClose, SoConnectException e) {
        SoChannel<?> channel = this.channelMap.get(channelId);
        if (channel == null) {
            logger.error("channel not found. channelId : " + channelId, e);
            return;
        }

        if (channel instanceof NetChannel) {
            this.doNotifyError(true, doClose, e, channel);
        } else {
            logger.error("only NetChannel can notifyConnectException. channelId : " + channelId);
        }
    }

    /**
     * Notify the specified channel that new inbound data has arrived.
     * @param channelId target channel ID
     * @param rcvData received data
     */
    public void notifyRcvChannelData(long channelId, Object... rcvData) {
        SoChannel<?> channel = this.channelMap.get(channelId);
        if (!(channel instanceof NetChannel)) {
            if (channel == null) {
                logger.error("notifyRcvFailed, channel not found. channelId : " + channelId);
            } else {
                logger.error("only NetChannel can notifyData. channelId : " + channelId);
            }
            if (rcvData != null) {
                for (Object input : rcvData)
                    SoUtils.release(input);
            }
            return;
        }

        try {
            ((NetChannel) channel).notifyRcv(rcvData);
        } catch (Throwable e) {
            SoException ee = e instanceof SoException ? (SoException) e : new SoRcvException(e.getMessage(), e);
            this.notifyRcvChannelException(channelId, true, ee);
        }
    }

    /**
     * Handle an exception raised by the inbound pipeline.
     * @param channelId target channel ID
     * @param doClose when {@code true}, close the channel after delivering the error
     * @param e pipeline exception
     */
    public void notifyRcvChannelException(long channelId, boolean doClose, SoException e) {
        SoChannel<?> channel = this.channelMap.get(channelId);
        if (channel == null) {
            logger.error("channel not found. channelId : " + channelId, e);
            return;
        }

        if (channel instanceof NetChannel) {
            this.doNotifyError(true, doClose, e, channel);
        } else {
            logger.error("only NetChannel can notifyRcvException. channelId : " + channelId);
        }
    }

    /**
     * Reports a receive error to a channel from a transport's connection-wide notification.
     * The channel may have already unregistered while the transport was traversing its children.
     */
    public void notifyRcvChannelException(NetChannel channel, SoException e) {
        if (this.channelMap.get(channel.getChannelId()) == channel) {
            this.doNotifyError(true, false, e, channel);
        }
    }

    /**
     * Handle an exception raised by the outbound pipeline.
     * @param channelId target channel ID
     * @param doClose when {@code true}, close the channel after delivering the error
     * @param e pipeline exception
     */
    public void notifySndChannelException(long channelId, boolean doClose, SoException e) {
        SoChannel<?> channel = this.channelMap.get(channelId);
        if (channel == null) {
            logger.error("channel not found. channelId : " + channelId, e);
            return;
        }

        if (channel instanceof NetChannel) {
            this.doNotifyError(false, doClose, e, channel);
        } else {
            logger.error("only NetChannel can notifySendException. channelId : " + channelId);
        }
    }

    /** A late transport notification must not target a disposed or replaced child channel. */
    public void notifySndChannelException(NetChannel channel, SoException e) {
        if (this.channelMap.get(channel.getChannelId()) == channel) {
            this.doNotifyError(false, false, e, channel);
        }
    }

    private void doNotifyError(boolean isRcv, boolean doClose, SoException e, SoChannel<?> channel) {
        try {
            ((NetChannel) channel).notifyError(isRcv, e);
            if (doClose) {
                this.doCloseChannel(channel, "close channel for exception " + e.getMessage(), e);
            }
        } catch (Throwable ee) {
            String errorMsg = "close channel for unhandled exception " + ee.getMessage();
            logger.error(errorMsg, ee);
            this.doCloseChannel(channel, errorMsg, ee);
        }
    }

    /**
     * Handle a channel close event.
     * @param channelId target channel ID
     * @param remote when {@code true}, the close was initiated by the remote side
     */
    public void notifyChannelClose(long channelId, boolean remote) {
        SoChannel<?> channel = this.channelMap.get(channelId);
        if (channel != null) {
            this.doCloseChannel(channel, "closed from " + (remote ? "remote" : "local"), null);
        }
    }

    void doCloseChannel(SoChannel<?> channel, String message, Throwable e) {
        if (e == null) {
            if (this.config.isPrintLog()) {
                logger.info("channel(" + channel.getChannelId() + ") " + message);
            }
        } else {
            logger.error(message, e);
        }

        if (channel instanceof NetChannel netChannel) {
            netChannel.dispose(e);
        } else {
            ((NetListen) channel).dispose();
        }
    }

    /** Remove a disposed endpoint and update listener accounting before close listeners run. */
    void unregisterChannel(SoChannel<?> channel) {
        if (channel instanceof NetChannel netChannel) {
            NetListen forListen = netChannel.getListen();
            if (forListen != null) {
                forListen.notifyClose(netChannel);
            }
        } else {
            this.listenList.remove(channel);
        }
        this.channelMap.remove(channel.getChannelId(), channel);
    }

    private final class SubscriptionEntry implements SubscribeHolder {
        private final Queue<SubscriptionEntry> owner;
        private final Predicate<PlayLoad>      select;
        private final SubscribeMode            mode;
        private final PlayLoadListener         listener;
        private final UnaryOperator<PlayLoad>  retain;
        private final Consumer<PlayLoad>       release;
        private final Queue<PlayLoad>          eventQueue;
        private final AtomicBoolean            draining;
        private final AtomicBoolean            active;

        private SubscriptionEntry(Queue<SubscriptionEntry> owner, Predicate<PlayLoad> select, SubscribeMode mode, PlayLoadListener listener, UnaryOperator<PlayLoad> retain, Consumer<PlayLoad> release) {
            this.owner = owner;
            this.select = select;
            this.mode = mode;
            this.listener = listener;
            this.retain = retain;
            this.release = release;
            this.eventQueue = mode == SubscribeMode.ASYNC ? new ConcurrentLinkedQueue<>() : null;
            this.draining = mode == SubscribeMode.ASYNC ? new AtomicBoolean(false) : null;
            this.active = new AtomicBoolean(true);
        }

        @Override
        public SubscribeMode getSubscribeMode() {
            return this.mode;
        }

        @Override
        public void unSubscribe() {
            this.active.set(false);
            if (this.eventQueue != null) {
                this.discardQueuedEvents();
            }
            this.owner.remove(this);
        }

        private boolean matches(PlayLoad data) {
            return this.active.get() && (this.select == null || this.select.test(data));
        }

        private void dispatch(PlayLoad data) {
            if (this.mode == SubscribeMode.SYNC) {
                SoContextService.this.deliverPayload(this.listener, data);
                return;
            }

            this.eventQueue.offer(this.retain.apply(data));
            if (this.active.get()) {
                this.scheduleDrain();
            } else {
                this.discardQueuedEvents();
            }
        }

        private void discardQueuedEvents() {
            PlayLoad next;
            while ((next = this.eventQueue.poll()) != null) {
                this.release.accept(next);
            }
        }

        private void scheduleDrain() {
            if (!this.draining.compareAndSet(false, true)) {
                return;
            }
            SoContextService.this.submitSoTask(new DefaultSoTask() {
                @Override
                protected void doWork(int retryCnt) {
                    drainQueue();
                    finishTask();
                }
            }, this).onFailed(f -> this.unSubscribe());
        }

        private void drainQueue() {
            while (this.active.get()) {
                PlayLoad next = this.eventQueue.poll();
                if (next == null) {
                    this.draining.set(false);
                    if (!this.active.get() || this.eventQueue.isEmpty() || !this.draining.compareAndSet(false, true)) {
                        return;
                    }

                    continue;
                }

                try {
                    SoContextService.this.deliverPayload(this.listener, next);
                } finally {
                    this.release.accept(next);
                }
            }
            this.discardQueuedEvents();
            this.draining.set(false);
        }
    }
}
