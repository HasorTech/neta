/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;

/** Receive credit advertised on one connection or stream, guarded by the connection monitor. */
final class QuicReceiveWindow {
    private static final long MAX_LIMIT = (1L << 62) - 1;

    private final long size;
    private       long limit;
    private       long requested;
    private       long released;

    QuicReceiveWindow(long size) {
        this.size = size;
        this.limit = size;
        this.requested = size;
    }

    long limit() {
        return this.limit;
    }

    long released() {
        return this.released;
    }

    void release(long length) {
        this.released += length;
    }

    void advertised(long value) {
        this.limit = Math.max(this.limit, value);
        this.requested = Math.max(this.requested, value);
    }

    long nextLimit() {
        long replenished = this.released + Math.min(this.size, MAX_LIMIT - this.released);
        if (replenished > this.requested && (replenished == MAX_LIMIT || replenished - this.requested >= Math.max(1, this.size / 2))) {
            this.requested = replenished;
            return replenished;
        }
        return -1;
    }
}
