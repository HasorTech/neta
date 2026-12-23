/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.*;

/**
 * An asynchronous channel that coalesces readiness notifications and runs one
 * {@link #transfer()} at a time on the receive workers. The transport owns its
 * endpoints, half-close semantics and I/O operations.
 * @param <C> the transport configuration
 */
public abstract class AbstractTransferChannel<C extends SoConfig> extends AbstractAsyncChannel<C> {
    protected volatile NetChannel    channel;
    protected volatile SoSndContext  queue;
    private final      AtomicBoolean closed  = new AtomicBoolean();
    private final      AtomicInteger pending = new AtomicInteger();
    private volatile   boolean       active;
    private volatile   Future<?>     readTimer;
    private volatile   Future<?>     writeTimer;

    protected AbstractTransferChannel(long id, SoContext context, C config) {
        super(id, context, config);
    }

    /** Initialize an accepted channel or complete an outbound connection before scheduling I/O. */
    protected final void activate(NetChannel channel, Future<NetChannel> connected) throws Throwable {
        this.channel = channel;
        // Cancellation can close the transport while the channel's initializer is still running.
        if (this.isOpen()) {
            this.initializeChannel(channel);
            // A completion listener may submit a write before completed() returns.
            this.active = true;
        }
        if (!this.completeConnection(channel, connected)) {
            return;
        }
        Integer idle = this.soConfig.getSoReadTimeoutMs();
        if (this.isOpen() && !this.isInputShutdown() && idle != null && idle > 0) {
            this.readTimer = this.context.submitSoTask(new IdleTask(idle, true), this);
        }
        this.resume();
    }

    @Override
    public final void write(NetChannel channel, SoSndContext queue) {
        this.queue = queue;
        this.resume();
    }

    /** Request a transfer after an I/O notification or a change in backpressure. */
    public final void resume() {
        if (this.active && this.isOpen() && this.pending.getAndIncrement() == 0) {
            this.schedule();
        }
    }

    private void schedule() {
        if (!this.context.dispatchReceive(this::run)) {
            this.channel.closeNow();
        }
    }

    private void run() {
        int before = this.pending.get();
        try {
            if (this.isOpen()) {
                if (this.queue != null && !this.queue.isEmpty() && (this.writeTimer == null || this.writeTimer.isDone())) {
                    Integer timeout = this.soConfig.getSoWriteTimeoutMs();
                    if (timeout != null && timeout > 0) {
                        this.writeTimer = this.context.submitSoTask(new IdleTask(timeout, false), this);
                    }
                }
                this.transfer();
                if (this.writeTimer != null && this.queue.isEmpty()) {
                    this.writeTimer.cancel(false);
                    this.writeTimer = null;
                }
            }
        } catch (Throwable error) {
            if (this.isOpen()) {
                this.context.notifyRcvChannelException(this.channelId, true, new SoRcvException("Transport " + this.soConfig.getProtocol() + " failed", error));
            }
        } finally {
            if (this.pending.addAndGet(-before) != 0 && this.isOpen()) {
                this.schedule();
            }
        }
    }

    /** Make progress on pending I/O and arrange a wakeup if further work must wait. */
    protected abstract void transfer() throws Throwable;

    /** Account for accepted bytes before completing the queue head or scheduling another transfer. */
    protected final void writeProgress(SoSndData head, int count, boolean chunkDrained) {
        this.channel.getMonitor().updateSndCounter(count);
        if (chunkDrained && !head.hasReadable()) {
            this.queue.completeHead(head);
        }
        if (!this.queue.isEmpty()) {
            this.resume();
        }
    }

    @Override
    public final boolean isOpen() {
        return !this.closed.get();
    }

    @Override
    public final void close() throws IOException {
        if (this.closed.compareAndSet(false, true)) {
            if (this.readTimer != null) {
                this.readTimer.cancel(false);
            }
            Future<?> timer = this.writeTimer;
            if (timer != null) {
                timer.cancel(false);
            }
            this.release();
        }
    }

    /** Release the transport resources once, including when connection setup was cancelled. */
    protected abstract void release() throws IOException;

    /** A timer exists only for explicitly configured idle intervals. No task per packet. */
    private final class IdleTask extends ChannelIdleTask {
        private final boolean read;
        private       long    lastProgress;

        IdleTask(int timeout, boolean read) {
            super(timeout);
            this.read = read;
        }

        @Override
        protected boolean active() {
            if (!isOpen() || (this.read ? isInputShutdown() : isOutputShutdown() || queue.isEmpty())) {
                return false;
            }
            NetMonitor monitor = channel.getMonitor();
            long current = this.read ? monitor.getLastRcvTime() : monitor.getLastSndTime();
            if (current != this.lastProgress || this.read && channel.isReadBackpressured()) {
                this.lastProgress = current;
                this.progress();
            }
            return true;
        }

        @Override
        protected boolean onIdle() {
            if (this.read) {
                context.notifyRcvChannelException(channelId, false, new SoReadTimeoutException("No input within " + this.timeout + " ms"));
            } else {
                context.notifySndChannelException(channelId, true, new SoWriteTimeoutException("No write progress within " + this.timeout + " ms"));
            }
            return this.read;
        }
    }
}
