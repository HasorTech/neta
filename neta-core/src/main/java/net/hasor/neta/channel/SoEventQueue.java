/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.ArrayDeque;
import java.util.concurrent.CompletableFuture;
import net.hasor.cobble.logging.Logger;

/** Per-source FIFO shared by message and event subscriptions. One drain at a time. */
final class SoEventQueue implements Runnable {
    private static final Logger                               logger  = Logger.getLogger(SoEventQueue.class);
    private final        ArrayDeque<SoSubscriptions.Delivery> pending = new ArrayDeque<>(1);
    private              SoSubscriptions.Delivery             current;
    // Only one drain is scheduled per channel. Reuse it across bursts.
    private              SoTaskExecutor                       pool;
    private              SoChannel<?>                         source;
    private              int                                  limit;

    // Scheduling hints only. A concurrent send can miss a poll without affecting delivery.
    volatile int     lastWorker = -1;
    volatile boolean externalSend;

    private void stopped() {
        this.pool = null;
        this.source = null;
    }

    synchronized CompletableFuture<Void> whenDelivered() {
        SoSubscriptions.Delivery tail = this.pending.isEmpty() ? this.current : this.pending.peekLast();
        return tail == null ? CompletableFuture.completedFuture(null) : tail.whenDelivered();
    }

    private volatile boolean paused;

    boolean isPaused() {
        return this.paused;
    }

    void publish(SoTaskExecutor pool, PlayLoad message, SoSubscriptions local, SoSubscriptions global, int limit, boolean ownedOutput) {
        SoSubscriptions.Delivery delivery = SoSubscriptions.capture(message, local, global, ownedOutput);
        if (delivery == null) {
            return;
        }
        SoChannel<?> source = message.getSource();
        synchronized (this) {
            if (this.pending.size() < limit) {
                this.pending.addLast(delivery);
                if (this.pending.size() == limit) {
                    this.paused = true;
                }
                if (this.pool != null) {
                    return;
                }
                this.pool = pool;
                this.source = source;
                this.limit = limit;
                if (pool.scheduleNotifications(this, message.isInbound())) {
                    return;
                }
                this.stopped();
                this.paused = false;
                this.pending.removeLast();
            }
        }
        delivery.discard();
        // An already admitted batch or a push-only source can still exceed the read watermark.
        if (source != null && !source.isClose()) {
            logger.warn("Subscription queue unavailable for channel " + source.getChannelId());
            source.close();
        }
    }

    @Override
    public void run() {
        for (int count = 0; ; count++) {
            SoSubscriptions.Delivery delivery;
            boolean resume;
            synchronized (this) {
                if (this.pending.isEmpty()) {
                    this.stopped();
                    return;
                }
                // Yield to other channels. During shutdown finish accepted deliveries here.
                if (count == 64 && this.pool.tryExecute(this)) {
                    return;
                }
                delivery = this.pending.removeFirst();
                this.current = delivery;
                resume = this.paused && this.pending.size() <= limit / 2;
                if (resume) {
                    this.paused = false;
                }
            }
            try {
                if (resume && source instanceof NetChannel channel) {
                    try {
                        channel.checkPendingRead();
                    } catch (Throwable failure) {
                        logger.error("Failed to resume channel reads", failure);
                    }
                }
                delivery.deliver();
            } catch (Throwable failure) {
                logger.error("Failed to deliver notification", failure);
            } finally {
                synchronized (this) {
                    this.current = null;
                }
                delivery.finish();
            }
        }
    }
}
