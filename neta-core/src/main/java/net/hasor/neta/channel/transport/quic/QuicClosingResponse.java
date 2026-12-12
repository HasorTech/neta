/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.io.IOException;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import net.hasor.cobble.logging.Logger;

/** Retains ciphertext and the repeat budget for the QUIC closing period. */
final class QuicClosingResponse {
    private static final Logger logger = Logger.getLogger(QuicClosingResponse.class);

    private final SocketAddress local;
    private final SocketAddress address;
    private final byte[]        packet;
    final         long          deadline;
    private       int           credit;
    private       int           interval  = 1;
    private       int           remaining = 1;

    QuicClosingResponse(SocketAddress address, byte[] packet, long ptoMillis) {
        this(null, address, packet, ptoMillis);
    }

    QuicClosingResponse(SocketAddress local, SocketAddress address, byte[] packet, long ptoMillis) {
        this.local = local;
        this.address = address;
        this.packet = packet;
        this.deadline = QuicCloseExpiry.deadlineAfter(ptoMillis);
    }

    void reply(DatagramChannel udp, SocketAddress source, int size) {
        reply(udp, this.local, source, size, System.nanoTime());
    }

    void reply(DatagramChannel udp, SocketAddress local, SocketAddress source, int size) {
        reply(udp, local, source, size, System.nanoTime());
    }

    synchronized boolean reply(DatagramChannel udp, SocketAddress source, int size, long now) {
        return reply(udp, this.local, source, size, now);
    }

    synchronized boolean reply(DatagramChannel udp, SocketAddress local, SocketAddress source, int size, long now) {
        if (!this.address.equals(source) || this.local != null && !this.local.equals(local) || now - this.deadline >= 0 || size <= 0) {
            return false;
        }
        this.credit = (int) Math.min(this.packet.length, this.credit + 3L * size);
        if (this.remaining > 0) {
            this.remaining--;
        }
        if (this.remaining > 0 || this.credit < this.packet.length) {
            return false;
        }
        try {
            if (QuicDatagramWriter.send(udp, ByteBuffer.wrap(this.packet), source, local) == 0) {
                return false;
            }
        } catch (IOException failure) {
            logger.debug("Unable to repeat QUIC close: " + failure.getMessage());
            return false;
        }
        this.credit = 0;
        this.interval = this.interval <= Integer.MAX_VALUE / 2 ? this.interval * 2 : Integer.MAX_VALUE;
        this.remaining = this.interval;
        return true;
    }
}
