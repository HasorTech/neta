/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.stream;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;

/**
 * Allocates local stream IDs and tracks the implicit ranges opened by either endpoint.
 * The caller holds its stream registry lock for peer updates and its send lock for local updates.
 */
public final class QuicStreamIds {
    private final AtomicLong nextBidi;
    private final AtomicLong nextUni;
    private       long       highestPeerBidi  = -1;
    private       long       highestPeerUni   = -1;
    private       long       highestLocalBidi = -1;
    private       long       highestLocalUni  = -1;

    public QuicStreamIds(boolean client) {
        this.nextBidi = new AtomicLong(client ? 0 : 1);
        this.nextUni = new AtomicLong(client ? 2 : 3);
    }

    public long allocateLocal(boolean bidi, LongConsumer checkLimit) {
        AtomicLong next = bidi ? this.nextBidi : this.nextUni;
        long id;
        do {
            id = next.get();
            checkLimit.accept(id);
        } while (!next.compareAndSet(id, id + 4));
        return id;
    }

    public void reserveLocal(long streamId) {
        AtomicLong next = (streamId & 2) == 0 ? this.nextBidi : this.nextUni;
        next.accumulateAndGet(streamId + 4, Math::max);
    }

    public void recordLocalOpen(long streamId) {
        if ((streamId & 2) == 0) {
            this.highestLocalBidi = Math.max(this.highestLocalBidi, streamId);
        } else {
            this.highestLocalUni = Math.max(this.highestLocalUni, streamId);
        }
    }

    public void recordPeerOpen(long streamId) {
        if ((streamId & 2) == 0) {
            this.highestPeerBidi = Math.max(this.highestPeerBidi, streamId);
        } else {
            this.highestPeerUni = Math.max(this.highestPeerUni, streamId);
        }
    }

    public boolean wasLocalOpened(long streamId) {
        return streamId <= ((streamId & 2) == 0 ? this.highestLocalBidi : this.highestLocalUni);
    }

    public boolean wasPeerOpened(long streamId) {
        return streamId <= ((streamId & 2) == 0 ? this.highestPeerBidi : this.highestPeerUni);
    }
}
