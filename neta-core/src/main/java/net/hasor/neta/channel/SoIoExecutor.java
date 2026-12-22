/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.io.IOException;
import java.nio.channels.*;
import java.util.Iterator;
import java.util.concurrent.*;
import java.util.function.Consumer;
import net.hasor.cobble.logging.Logger;

/** One lazy readiness selector shared by the NIO transports in this manager's AIO pool. */
final class SoIoExecutor extends ThreadPoolExecutor {
    private static final Logger   logger = Logger.getLogger(SoIoExecutor.class);
    private volatile     Selector selector;

    SoIoExecutor(int threads, ThreadFactory factory) {
        super(threads, threads, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>(), factory);
    }

    void wakeup() {
        Selector current = this.selector;
        if (current != null) {
            current.wakeup();
        }
    }

    synchronized void watch(SelectableChannel channel, int operations, Consumer<SelectionKey> ready) throws IOException {
        if (isShutdown()) {
            throw new ClosedSelectorException();
        }

        if (this.selector == null) {
            this.selector = Selector.open();
            try {
                super.execute(this::poll);
            } catch (RuntimeException | Error failure) {
                // Shutdown may have completed while Selector.open() was in progress.
                this.closeSelector();
                this.selector = null;
                throw failure;
            }
        }

        channel.register(this.selector, operations, ready);
        this.selector.wakeup();
    }

    @Override
    public void execute(Runnable task) {
        super.execute(task);
        // Even a single I/O thread must remain available to AIO completions and writes.
        this.wakeup();
    }

    @SuppressWarnings("unchecked")
    private void poll() {
        try {
            if (isShutdown()) {
                return;
            }
            if (getQueue().isEmpty()) {
                // Periodically reap cancelled keys even when the last socket closed off-thread.
                this.selector.select(1000);
            } else {
                this.selector.selectNow();
            }
            Iterator<SelectionKey> keys = this.selector.selectedKeys().iterator();
            while (keys.hasNext()) {
                SelectionKey key = keys.next();
                keys.remove();
                try {
                    if (key.isValid()) {
                        ((Consumer<SelectionKey>) key.attachment()).accept(key);
                    }
                } catch (CancelledKeyException ignored) {
                    // Concurrent close.
                } catch (Throwable failure) {
                    logger.error("I/O readiness handler failed", failure);
                }
            }
        } catch (IOException failure) {
            logger.error("I/O selection failed", failure);
        } finally {
            // Yield between batches, without waking our own selector.
            if (!isShutdown()) {
                try {
                    super.execute(this::poll);
                } catch (RejectedExecutionException ignored) {
                    // Shutdown raced the resubmission.
                }
            }
        }
    }

    @Override
    public void shutdown() {
        super.shutdown();
        Selector current = this.selector;
        if (current != null) {
            current.wakeup();
        }
    }

    @Override
    protected void terminated() {
        this.closeSelector();
    }

    private void closeSelector() {
        Selector current = this.selector;
        if (current != null) {
            try {
                current.close();
            } catch (IOException failure) {
                logger.error("Failed to close I/O selector", failure);
            }
        }
    }
}
