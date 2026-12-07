/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.packet;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;

/** Outgoing sequence numbers and incoming reconstruction points for the three QUIC packet number spaces. */
public final class QuicPacketNumbers {
    private final AtomicLong[] next    = { new AtomicLong(0), new AtomicLong(0), new AtomicLong(0) };
    private final AtomicLong[] largest = { new AtomicLong(-1), new AtomicLong(-1), new AtomicLong(-1) };

    // The caller serializes reservations and owns the connection-wide exhaustion decision.
    public long reserve(int space, long count, LongConsumer checkLimit) {
        if (count <= 0) {
            throw new IllegalArgumentException("Packet number count must be positive");
        }
        AtomicLong counter = counter(this.next, space);
        checkLimit.accept(Math.addExact(counter.get(), count - 1));
        return counter.getAndAdd(count);
    }

    public long next(int space) {
        return counter(this.next, space).get();
    }

    public long largestReceived(int space) {
        return counter(this.largest, space).get();
    }

    public void recordReceived(int space, long number) {
        counter(this.largest, space).updateAndGet(current -> Math.max(current, number));
    }

    private static AtomicLong counter(AtomicLong[] counters, int space) {
        if (space < 0 || space >= counters.length) {
            throw new IllegalArgumentException("Unknown packet number space: " + space);
        }
        return counters[space];
    }
}
