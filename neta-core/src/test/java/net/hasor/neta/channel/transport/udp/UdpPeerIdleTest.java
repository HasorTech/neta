/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.udp;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.util.HashSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class UdpPeerIdleTest {
    private final InetSocketAddress               local    = new InetSocketAddress("127.0.0.1", 0);
    private final LinkedBlockingQueue<UdpChannel> received = new LinkedBlockingQueue<>();
    private final LinkedBlockingQueue<UdpChannel> closed   = new LinkedBlockingQueue<>();
    private final AtomicReference<ProtoContext>   context  = new AtomicReference<>();

    @Test
    void idlePeerIsRemovedAndSameAddressStartsFresh() throws Exception {
        var config = UdpProvider.newConfig();
        assertEquals(60_000, config.getIdleTimeoutMs());
        assertThrows(IllegalArgumentException.class, () -> config.setIdleTimeoutMs(-1));

        try (var server = new NetManager(); var socket = new DatagramSocket(this.local)) {
            var listen = this.bind(server, 300);
            var first = this.receive(socket, listen);
            first.setAttribute("state", "old");
            assertSame(first, this.closed.poll(3, TimeUnit.SECONDS));
            assertNull(listen.findChannel(first.getChannelId()));
            assertEquals(0, listen.getChannelCount());

            first.keepAlive(1, TimeUnit.DAYS);
            var second = this.receive(socket, listen);
            assertNotEquals(first.getChannelId(), second.getChannelId());
            assertNull(second.getAttribute("state"));
            assertEquals(1, listen.getChannelCount());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "receive", "send", "inboundEvent", "outboundEvent", "keepAlive" })
    void activityExtendsOnlyOneIdleWindow(String activity) throws Throwable {
        try (var server = new NetManager(); var socket = new DatagramSocket(this.local)) {
            var listen = this.bind(server, 1000);
            var peer = this.receive(socket, listen);
            Thread.sleep(650);
            switch (activity) {
                case "receive" -> assertSame(peer, this.receive(socket, listen));
                case "send" -> {
                    peer.sendData("reply").get(2, TimeUnit.SECONDS);
                    socket.setSoTimeout(2000);
                    var reply = new DatagramPacket(new byte[16], 16);
                    socket.receive(reply);
                    assertEquals(5, reply.getLength());
                }
                case "inboundEvent" -> peer.fireEvent(String.class, "in");
                case "outboundEvent" -> this.context.get().fireEventSnd(String.class, "out");
                case "keepAlive" -> peer.keepAlive();
                default -> fail(activity);
            }

            assertNull(this.closed.poll(650, TimeUnit.MILLISECONDS), activity);
            assertFalse(peer.isClose());
            assertSame(peer, this.closed.poll(2, TimeUnit.SECONDS));
            assertEquals("send".equals(activity) ? 5 : 0, peer.getSndBytes());
            assertEquals("receive".equals(activity) ? 2 : 1, peer.getRcvBytes());
        }
    }

    @Test
    void customDurationSurvivesShorterRenewalsAndSendsNothing() throws Exception {
        try (var server = new NetManager(); var socket = new DatagramSocket(this.local)) {
            var listen = this.bind(server, 400);
            var peer = this.receive(socket, listen);
            assertThrows(IllegalArgumentException.class, () -> peer.keepAlive(0, TimeUnit.SECONDS));
            peer.keepAlive(1500, TimeUnit.MILLISECONDS);
            peer.keepAlive(10, TimeUnit.MILLISECONDS);
            peer.keepAlive();
            assertSame(peer, this.receive(socket, listen));
            assertEquals(400, ((UdpSoConfig) peer.getConfig()).getIdleTimeoutMs());

            socket.setSoTimeout(950);
            assertThrows(SocketTimeoutException.class, () -> socket.receive(new DatagramPacket(new byte[16], 16)));
            assertFalse(peer.isClose());
            assertSame(peer, this.closed.poll(2, TimeUnit.SECONDS));
        }
    }

    @Test
    void disabledServerAndClientStayOpenUntilExplicitClose() throws Exception {
        try (var server = new NetManager(); var client = new NetManager()) {
            var listen = this.bind(server, 0);
            var config = UdpProvider.newConfig();
            config.setRcvPacketSize(1500);
            config.setIdleTimeoutMs(100);
            var channel = (UdpChannel) client.connectSync(listen.getLocalAddr(), pip -> pip.addLast(new StringDuplex()), config);
            channel.sendData("A").get(2, TimeUnit.SECONDS);
            var peer = this.received.poll(2, TimeUnit.SECONDS);
            assertNotNull(peer);
            peer.keepAlive(100, TimeUnit.MILLISECONDS);
            assertNull(this.closed.poll(500, TimeUnit.MILLISECONDS));
            assertFalse(channel.isClose());
            assertFalse(peer.isClose());
            peer.close().get(2, TimeUnit.SECONDS);
            assertSame(peer, this.closed.poll(2, TimeUnit.SECONDS));
        }
    }

    @Test
    void idleEvictionIsIndependentForEachPeer() throws Exception {
        try (var server = new NetManager(); var a = new DatagramSocket(this.local); var b = new DatagramSocket(this.local)) {
            var listen = this.bind(server, 500);
            var idle = this.receive(a, listen);
            var busy = this.receive(b, listen);
            busy.keepAlive(2, TimeUnit.SECONDS);

            // Looking up the idle peer must not count as activity.
            UdpChannel evicted = null;
            for (int i = 0; i < 12 && evicted == null; i++) {
                listen.findChannel(idle.getChannelId());
                assertEquals(1, idle.getRcvBytes());
                evicted = this.closed.poll(100, TimeUnit.MILLISECONDS);
            }
            assertSame(idle, evicted);
            assertEquals(1, listen.getChannelCount());
            assertSame(busy, this.receive(b, listen));
            assertNotSame(idle, this.receive(a, listen));

            // Explicit close still takes precedence over the custom deadline.
            busy.close().get(2, TimeUnit.SECONDS);
            assertTrue(busy.isClose());
            assertNull(listen.findChannel(busy.getChannelId()));
        }
    }

    @Test
    void repeatedRenewalsUseTheCurrentTimeAndDoNotAccumulate() throws Exception {
        try (var server = new NetManager(); var socket = new DatagramSocket(this.local)) {
            var listen = this.bind(server, 1000);
            var peer = this.receive(socket, listen);
            for (int i = 0; i < 3; i++) {
                Thread.sleep(500);
                peer.keepAlive();
            }
            assertNull(this.closed.poll(650, TimeUnit.MILLISECONDS));
            assertSame(peer, this.closed.poll(900, TimeUnit.MILLISECONDS));
            assertTrue(this.closed.isEmpty());
        }
    }

    @Test
    void shortLivedClientsLeaveNoRegisteredPeers() throws Exception {
        try (var server = new NetManager()) {
            var listen = this.bind(server, 1000);
            var ids = new HashSet<Long>();
            // Reserve all client ports before the first datagram starts the idle timer.
            var sockets = new DatagramSocket[32];
            try {
                for (int i = 0; i < sockets.length; i++) {
                    sockets[i] = new DatagramSocket(this.local);
                }
                for (var socket : sockets) {
                    assertTrue(ids.add(this.receive(socket, listen).getChannelId()));
                }
                assertEquals(sockets.length, listen.getChannelCount());
            } finally {
                for (var socket : sockets) {
                    if (socket != null) {
                        socket.close();
                    }
                }
            }

            while (!ids.isEmpty()) {
                var peer = this.closed.poll(3, TimeUnit.SECONDS);
                assertNotNull(peer);
                assertTrue(ids.remove(peer.getChannelId()));
                assertNull(listen.findChannel(peer.getChannelId()));
            }
            assertEquals(0, listen.getChannelCount());
            assertTrue(this.closed.isEmpty());
        }
    }

    @Test
    void delayedCloseCannotRemoveReplacement() throws Exception {
        try (var server = new NetManager(); var socket = new DatagramSocket(this.local)) {
            var config = UdpProvider.newConfig();
            config.setRcvPacketSize(1500);
            var closing = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            server.subscribe(PlayLoad::isInbound, payload -> this.received.add((UdpChannel) payload.getSource()));
            var listen = server.bind(this.local, pip -> {
                // Delay cleanup after the channel is closed but before its address mapping is removed.
                pip.getChannel().onClose(c -> {
                    closing.countDown();
                    try {
                        release.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
                pip.addLast(new StringDuplex());
            }, config);

            var first = this.receive(socket, listen);
            var done = CompletableFuture.runAsync(first::closeNow);
            UdpChannel next;
            try {
                assertTrue(closing.await(2, TimeUnit.SECONDS));
                first.keepAlive();
                next = this.receive(socket, listen);
                assertNotSame(first, next);
            } finally {
                release.countDown();
            }
            done.get(2, TimeUnit.SECONDS);
            assertSame(next, this.receive(socket, listen));
        }
    }

    private NetListen bind(NetManager server, long idleMs) throws Exception {
        var config = UdpProvider.newConfig();
        config.setRcvPacketSize(1500);
        config.setIdleTimeoutMs(idleMs);
        server.subscribe(PlayLoad::isInbound, payload -> this.received.add((UdpChannel) payload.getSource()));
        return server.bind(this.local, pip -> {
            this.context.set(pip);
            pip.getChannel().onClose(c -> this.closed.add((UdpChannel) c));
            pip.addLast(new StringDuplex());
        }, config);
    }

    private UdpChannel receive(DatagramSocket socket, NetListen listen) throws Exception {
        socket.send(new DatagramPacket(new byte[] { 65 }, 1, listen.getLocalAddr()));
        var peer = this.received.poll(2, TimeUnit.SECONDS);
        assertNotNull(peer);
        return peer;
    }
}
