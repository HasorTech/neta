/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.handshake;
import java.util.ArrayDeque;
import java.util.Arrays;

/** Holds Handshake packets received before the client has the keys to authenticate them. */
public final class QuicDeferredHandshakePackets {
    private static final int                MAX_PACKETS = 64;
    private static final int                MAX_BYTES   = 65536;
    private final        ArrayDeque<Packet> packets     = new ArrayDeque<>();
    private              int                retainedBytes;
    private              boolean            closed;

    public static final class Packet {
        private final byte[] bytes;
        private final long   receivedAt;

        private Packet(byte[] bytes, long receivedAt) {
            this.bytes = bytes;
            this.receivedAt = receivedAt;
        }

        public byte[] getBytes() {
            return this.bytes;
        }

        public long getReceivedAt() {
            return this.receivedAt;
        }
    }

    public synchronized void offer(byte[] datagram, int start, int end, long receivedAt) {
        int length = end - start;
        if (this.closed || this.packets.size() >= MAX_PACKETS || length > MAX_BYTES - this.retainedBytes) {
            return;
        }

        // Keep only this packet, even when the datagram contains multiple packets.
        this.packets.addLast(new Packet(Arrays.copyOfRange(datagram, start, end), receivedAt));
        this.retainedBytes += length;
    }

    public synchronized Packet poll() {
        Packet packet = this.packets.pollFirst();
        if (packet != null) {
            this.retainedBytes -= packet.bytes.length;
        }
        return packet;
    }

    public synchronized void reset() {
        this.packets.clear();
        this.retainedBytes = 0;
    }

    public synchronized void close() {
        this.closed = true;
        this.reset();
    }
}
