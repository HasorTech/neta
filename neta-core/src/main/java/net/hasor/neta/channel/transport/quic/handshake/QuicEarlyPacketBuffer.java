/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.handshake;
import java.util.LinkedHashMap;
import java.util.function.IntFunction;

/** Holds authenticated 0-RTT packets until the handshake permits application delivery. */
public final class QuicEarlyPacketBuffer<T> {
    private static final int                    MAX_PACKETS = 64;
    private static final int                    MAX_BYTES   = 65536;
    private              LinkedHashMap<Long, T> packets;
    private              int                    bytes;

    public void offer(long number, int payloadLength, T packet) {
        if (this.packets == null) {
            this.packets = new LinkedHashMap<>();
        }
        // A dropped packet stays unacknowledged. The peer can resend its reliable frames at 1-RTT.
        if (this.packets.size() < MAX_PACKETS && payloadLength <= MAX_BYTES - this.bytes && this.packets.putIfAbsent(number, packet) == null) {
            this.bytes += payloadLength;
        }
    }

    public int size() {
        return this.packets == null ? 0 : this.packets.size();
    }

    public T[] drain(IntFunction<T[]> arrayFactory) {
        if (this.packets == null) {
            return arrayFactory.apply(0);
        }
        T[] result = this.packets.values().toArray(arrayFactory);
        clear();
        return result;
    }

    public void clear() {
        this.packets = null;
        this.bytes = 0;
    }
}
