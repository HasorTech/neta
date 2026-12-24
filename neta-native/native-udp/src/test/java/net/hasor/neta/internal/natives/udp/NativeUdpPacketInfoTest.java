/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.internal.natives.udp;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.StandardProtocolFamily;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class NativeUdpPacketInfoTest {
    @Test
    void repliesFromTheDestinationOfTheReceivedPacket() throws Exception {
        try (var server = DatagramChannel.open(StandardProtocolFamily.INET); var selector = Selector.open(); var client = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            server.bind(new InetSocketAddress("0.0.0.0", 0));
            server.configureBlocking(false);
            server.register(selector, SelectionKey.OP_READ);
            var packets = new NativeUdpPacketInfo(server);
            var target = new InetSocketAddress("127.0.0.1", ((InetSocketAddress) server.getLocalAddress()).getPort());
            byte[] ping = "ping".getBytes(StandardCharsets.US_ASCII);
            client.setSoTimeout(3000);
            client.send(new DatagramPacket(ping, ping.length, target));
            assertTrue(selector.select(3000) > 0);
            packets.receive(server, ByteBuffer.allocateDirect(64), (local, remote, data) -> {
                assertEquals(target, local);
                assertEquals(client.getLocalSocketAddress(), remote);
                assertEquals(ping.length, packets.send(server, data, (InetSocketAddress) local, (InetSocketAddress) remote));
            });
            var reply = new DatagramPacket(new byte[ping.length], ping.length);
            client.receive(reply);
            assertEquals(target, reply.getSocketAddress());
            assertArrayEquals(ping, reply.getData());
        }
    }
}
