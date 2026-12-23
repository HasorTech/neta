/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.DefaultSoTask;

/** Monotonic idle deadline, independent of transport-specific progress and shutdown policies. */
public abstract class ChannelIdleTask extends DefaultSoTask {
    protected final  int  timeout;
    private volatile long activity = System.nanoTime();
    private          long notified = this.activity;

    protected ChannelIdleTask(int timeout) {
        this.timeout = timeout;
    }

    public final void progress() {
        this.activity = System.nanoTime();
    }

    protected abstract boolean active();

    /** Return true to keep monitoring after notification. */
    protected abstract boolean onIdle();

    @Override
    protected final void doWork(int retry) {
        if (!this.active()) {
            this.finishTask();
            return;
        }
        long now = System.nanoTime();
        long elapsed = Math.min(now - this.activity, now - this.notified);
        long remaining = this.timeout - TimeUnit.NANOSECONDS.toMillis(Math.max(0, elapsed));
        if (remaining <= 0) {
            this.notified = now;
            if (!this.onIdle()) {
                this.finishTask();
                return;
            }
            remaining = this.timeout;
        }
        this.delayTask((int) remaining, TimeUnit.MILLISECONDS);
    }
}
