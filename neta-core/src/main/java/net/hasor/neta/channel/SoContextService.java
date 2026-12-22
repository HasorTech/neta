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
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.Predicate;
import net.hasor.cobble.concurrent.ThreadUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.concurrent.timer.Timeout;
import net.hasor.cobble.concurrent.timer.TimerTask;
import net.hasor.cobble.function.Release;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ReferenceHolder;

/**
 * Default implementation of {@link SoContext} and the shared runtime container for a single
 * {@link NetManager}.
 * <p>It owns transport-agnostic shared resources such as the byte buffer allocator, I/O executor,
 * worker executor, deadline scheduler, active channel registry and global subscriptions.</p>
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

    private final SoSubscriptions listeners      = new SoSubscriptions();
    private final SoSubscriptions eventListeners = new SoSubscriptions();

    private final    SoEventQueue            externalNotifications = new SoEventQueue();
    private final    SoIoExecutor            ioExecutor;
    private final    SoTaskExecutor          taskExecutor;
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
        this.taskExecutor = new SoTaskExecutor(this.config, classLoader, threadFactory, taskWorkSize);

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
                netChannel.closeSubscriptions();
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
        SoChannel<?> channel = this.findChannel(channelId);
        return channel == null ? null : channel.subscribe(listener);
    }

    @Override
    public SubscribeHolder subscribe(Predicate<PlayLoad> select, PlayLoadListener listener) {
        return this.listeners.add(select, listener);
    }

    @Override
    public SubscribeHolder subscribeEvent(long channelId, PlayLoadListener listener) {
        SoChannel<?> channel = this.findChannel(channelId);
        return channel == null ? null : channel.subscribeEvent(listener);
    }

    @Override
    public SubscribeHolder subscribeEvent(Predicate<PlayLoad> select, PlayLoadListener listener) {
        return this.eventListeners.add(select, listener);
    }

    void publishEvent(SoEvent event) {
        Object payload = event.getData();
        // Borrowed resources with no retain operation can only be inspected in the pipeline.
        if (payload == SoCloseEvent.INSTANCE || !(payload instanceof ReferenceHolder) && (payload instanceof Release || payload instanceof Closeable)) {
            return;
        }
        this.publish(PlayLoadObject.ofEvent(event), this.eventListeners);
    }

    /** Deliver a pipeline message to its channel, then to matching context subscriptions. */
    @Deprecated
    public void trigger(PlayLoad data) {
        this.publish(data, this.listeners);
    }

    /** Takes ownership of the detached virtual send fragment until its last observer returns. */
    public void publishVirtualOutput(PlayLoad data) {
        this.publish(data, this.listeners, true);
    }

    private void publish(PlayLoad data, SoSubscriptions global) {
        this.publish(data, global, false);
    }

    private void publish(PlayLoad data, SoSubscriptions global, boolean ownedOutput) {
        SoAttrChannel<?> source = data.getSource() instanceof SoAttrChannel<?> ch ? ch : null;
        SoSubscriptions local = source == null ? null : data.isEvent() ? source.eventListeners : source.listeners;
        SoEventQueue queue = source == null ? this.externalNotifications : source.notifications;
        queue.publish(this.taskExecutor, data, local, global, this.config.getPendingEventLimit(), ownedOutput);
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
     * Shut down all thread pools and the shared deadline scheduler.
     * <p>This method may be called repeatedly. Resources that are already closed are skipped.</p>
     */
    public void shutdown() {
        this.shutdown(true);
    }

    void shutdown(boolean shutdownIoExecutor) {
        this.listeners.close();
        this.eventListeners.close();
        if (shutdownIoExecutor && this.ioExecutor != null) {
            this.ioExecutor.shutdown();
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

        if (this.taskExecutor != null) {
            try {
                this.taskExecutor.close();
            } catch (Exception e) {
                logger.error("shutdown taskExecutor failed.", e);
            }
        }
    }

    /** Register a non-blocking socket with the manager's shared I/O selector. */
    public void watchIo(SelectableChannel socket, int operations, Consumer<SelectionKey> ready) throws IOException {
        this.ioExecutor.watch(socket, operations, ready);
    }

    /** Wake the selector to release a cancelled native descriptor promptly. */
    public void wakeupIo() {
        this.ioExecutor.wakeup();
    }

    /** Keep socket write retries on the I/O executor, including after a timer delay. */
    public <T> Future<T> submitWrite(DefaultSoTask task, T result) {
        return this.taskExecutor.submitSoTask(task, result, this.ioExecutor);
    }

    /** Transfer one receive operation to a worker. On rejection the caller retains ownership. */
    public boolean dispatchReceive(Runnable receive) {
        return this.taskExecutor.tryExecute(receive);
    }

    boolean isWorker() {
        return this.taskExecutor.isWorker();
    }

    boolean dispatchSend(NetChannel channel, Runnable send) {
        SoEventQueue queue = channel.notifications;
        queue.externalSend = true;
        return this.taskExecutor.tryExecute(send, queue.lastWorker);
    }

    /**
     * Submit an event-loop task to the shared executor for asynchronous execution.
     * @param task task to execute
     * @param result value returned by the Future when the task completes successfully
     * @param <T> Future result type
     * @return the corresponding asynchronous result
     */
    public <T> Future<T> submitSoTask(DefaultSoTask task, T result) {
        return this.taskExecutor.submitSoTask(task, result);
    }

    /**
     * Register a timed task on the shared deadline scheduler.
     * @param task timer task
     * @param delay delay duration
     * @param unit time unit of the delay
     */
    protected void newTimeout(TimerTask task, long delay, TimeUnit unit) {
        this.scheduleTimeout(task, delay, unit);
    }

    Timeout scheduleTimeout(TimerTask task, long delay, TimeUnit unit) {
        return this.taskExecutor.timer.newTimeout(task, delay, unit);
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
        if (channel instanceof SoAttrChannel<?> source) {
            source.closeSubscriptions();
        }
        this.channelMap.remove(channel.getChannelId(), channel);
    }
}
