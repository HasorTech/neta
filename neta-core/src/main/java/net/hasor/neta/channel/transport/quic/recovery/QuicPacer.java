/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.recovery;

/** A byte bucket shared by the packet number spaces on a path (RFC 9002 §7.7). */
public final class QuicPacer {
    private boolean started;
    private long    updatedAt;
    private double  credit;

    public long delay(int bytes, long now, long cwnd, double rttMillis, long capacity) {
        double bytesPerRtt = 1.25 * cwnd;
        double rttNanos = Math.max(1, rttMillis) * 1_000_000;
        refill(now, bytesPerRtt, rttNanos, capacity);
        return (long) Math.ceil(Math.max(0, bytes - this.credit) * rttNanos / bytesPerRtt);
    }

    public void sent(int bytes, long now, long cwnd, double rttMillis, long capacity) {
        refill(now, 1.25 * cwnd, Math.max(1, rttMillis) * 1_000_000, capacity);
        // PTO can borrow from the next burst, without accumulating unbounded debt.
        this.credit = Math.max(-capacity, this.credit - bytes);
    }

    public void reset() {
        this.started = false;
    }

    private void refill(long now, double bytesPerRtt, double rttNanos, long capacity) {
        if (this.started) {
            long elapsed = now - this.updatedAt;
            this.credit = Math.min(capacity, this.credit + Math.max(0, elapsed) * bytesPerRtt / rttNanos);
        } else {
            this.started = true;
            this.credit = capacity;
        }
        this.updatedAt = now;
    }
}
