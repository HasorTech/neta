/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/** Bounds repeated authenticated control work that does not advance connection state. */
final class QuicNoProgressBudget {
    static final         int          LIMIT        = 4096;
    private static final long         WINDOW_NANOS = TimeUnit.MINUTES.toNanos(1);
    private final        LongSupplier clock;
    private              long         windowStart;
    private              long         noProgress;
    private              long         progress;

    QuicNoProgressBudget() {
        this(System::nanoTime);
    }

    QuicNoProgressBudget(LongSupplier clock) {
        this.clock = clock;
        this.windowStart = clock.getAsLong();
    }

    synchronized boolean observe(int noProgressFrames, int progressFrames) {
        long now = this.clock.getAsLong();
        if (now - this.windowStart >= WINDOW_NANOS) {
            this.windowStart = now;
            this.noProgress = 0;
            this.progress = 0;
        }
        this.noProgress += noProgressFrames;
        this.progress += progressFrames;
        return this.noProgress > LIMIT && this.noProgress > this.progress * 16;
    }
}
