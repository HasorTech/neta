/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.udp;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.SubscribeMode;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class UdpRemoteOnlyTest {
    @Test
    void defaultFiltersOtherSources() throws Exception {
        UdpSoConfig config = UdpProvider.newConfig();
        assertTrue(config.isRcvRemoteOnly());
        checkSources(config);
    }

    @Test
    void acceptOtherSourcesWithoutChangingSendDestination() throws Exception {
        UdpSoConfig config = UdpProvider.newConfig();
        config.setRcvRemoteOnly(false);
        checkSources(config);
    }

    private void checkSources(UdpSoConfig config) throws Exception {
        config.setRcvPacketSize(1500);
        var local = new InetSocketAddress("127.0.0.1", 0);
        try (NetManager client = new NetManager(); DatagramSocket a = new DatagramSocket(local); DatagramSocket b = new DatagramSocket(local)) {
            a.setSoTimeout(3000);
            NetChannel channel = client.connectSync(a.getLocalSocketAddress(), pip -> pip.addLast("text", new StringDuplex()), config);
            var received = new LinkedBlockingQueue<String>();
            channel.subscribe(PlayLoad::isInbound, SubscribeMode.SYNC, payload -> received.add((String) payload.getData()));

            // Use the actual source of an outbound datagram even if the socket is bound to a wildcard.
            channel.sendData("hello").get(3, TimeUnit.SECONDS);
            var first = receive(a, "hello");
            assertEquals(((InetSocketAddress) channel.getLocalAddr()).getPort(), first.getPort());

            b.send(new DatagramPacket(new byte[] { 'B' }, 1, first));
            if (config.isRcvRemoteOnly()) {
                assertNull(received.poll(300, TimeUnit.MILLISECONDS));
            } else {
                assertEquals("B", received.poll(3, TimeUnit.SECONDS));
            }

            // The last sender must never become the destination of subsequent writes.
            assertEquals(a.getLocalSocketAddress(), channel.getRemoteAddr());
            channel.sendData("again").get(3, TimeUnit.SECONDS);
            assertEquals(first, receive(a, "again"));
            a.send(new DatagramPacket(new byte[] { 'A' }, 1, first));
            assertEquals("A", received.poll(3, TimeUnit.SECONDS));
            channel.close().get(3, TimeUnit.SECONDS);
        }
    }

    private InetSocketAddress receive(DatagramSocket socket, String expected) throws Exception {
        DatagramPacket packet = new DatagramPacket(new byte[64], 64);
        socket.receive(packet);
        assertEquals(expected, new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8));
        return (InetSocketAddress) packet.getSocketAddress();
    }
}
