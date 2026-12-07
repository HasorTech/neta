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

/** Serializes UDP writes with temporary ECN marking on the same socket. */
final class QuicDatagramWriter {
    static int send(DatagramChannel socket, ByteBuffer packet, SocketAddress target) throws IOException {
        synchronized (socket) {
            return target == null ? socket.write(packet) : socket.send(packet, target);
        }
    }
}
