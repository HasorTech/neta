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
import java.nio.channels.DatagramChannel;

/** A peer path and its address validation and probe state. */
final class QuicPeerPath {
    final DatagramChannel                   socket;
    final SocketAddress                     local;
    final SocketAddress                     address;
    final QuicPathValidator                 budget;
    final QuicSentPacketTracker.ProbeFlight probeFlight = new QuicSentPacketTracker.ProbeFlight();
    byte[]  lastLocalCid;
    boolean needsCid;
    boolean resetOnAddressValidation;
    boolean reverseProbeStarted;
    long    priorPathPtoMillis;

    QuicPeerPath(DatagramChannel socket, SocketAddress address, QuicPathValidator budget) {
        this(socket, localAddressOf(socket), address, budget);
    }

    QuicPeerPath(DatagramChannel socket, SocketAddress local, SocketAddress address, QuicPathValidator budget) {
        this.socket = socket;
        this.local = local;
        this.address = address;
        this.budget = budget;
    }

    static SocketAddress localAddressOf(DatagramChannel socket) {
        try {
            return socket.getLocalAddress();
        } catch (IOException error) {
            throw new IllegalStateException("QUIC path socket is closed", error);
        }
    }

    boolean matches(DatagramChannel socket, SocketAddress address) {
        return this.socket == socket && this.address.equals(address);
    }

    boolean matches(DatagramChannel socket, SocketAddress local, SocketAddress address) {
        return matches(socket, address) && this.local.equals(local);
    }
}
