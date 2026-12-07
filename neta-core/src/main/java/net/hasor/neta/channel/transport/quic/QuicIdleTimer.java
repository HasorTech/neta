/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/** Connection-wide idle accounting (RFC 9000 section 10.1). */
final class QuicIdleTimer {
    private final LongSupplier clock;
    private final long         localMillis;
    private       long         timeoutMillis;
    private       long         sampleNanos;
    private       long         elapsedMillis;
    private       boolean      sentSinceReceive;

    QuicIdleTimer(long localMillis, long peerMillis, LongSupplier clock) {
        this.clock = clock;
        this.localMillis = localMillis;
        setPeerTimeout(peerMillis);
        this.sampleNanos = clock.getAsLong();
    }

    synchronized void setPeerTimeout(long peerMillis) {
        this.timeoutMillis = localMillis == 0 ? peerMillis : peerMillis == 0 ? localMillis : Math.min(localMillis, peerMillis);
    }

    synchronized void received() {
        this.sampleNanos = this.clock.getAsLong();
        this.elapsedMillis = 0;
        this.sentSinceReceive = false;
    }

    synchronized void sent(boolean ackEliciting) {
        if (ackEliciting && !this.sentSinceReceive) {
            this.sampleNanos = this.clock.getAsLong();
            this.elapsedMillis = 0;
            this.sentSinceReceive = true;
        }
    }

    synchronized long remainingMillis(long basePtoMillis) {
        if (this.timeoutMillis == 0) {
            return Long.MAX_VALUE;
        }

        // Carry whole milliseconds forward while retaining the fractional part at the sample origin.
        long deltaMillis = TimeUnit.NANOSECONDS.toMillis(this.clock.getAsLong() - this.sampleNanos);
        this.sampleNanos += TimeUnit.MILLISECONDS.toNanos(deltaMillis);
        this.elapsedMillis += Math.min(deltaMillis, Long.MAX_VALUE - this.elapsedMillis);
        long probeFloor = basePtoMillis > Long.MAX_VALUE / 3 ? Long.MAX_VALUE : 3 * basePtoMillis;
        return Math.max(0, Math.max(this.timeoutMillis, probeFloor) - this.elapsedMillis);
    }
}
