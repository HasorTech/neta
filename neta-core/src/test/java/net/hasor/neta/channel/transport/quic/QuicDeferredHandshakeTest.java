/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.WriteRetryTestHelper;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import net.hasor.neta.channel.transport.quic.handshake.QuicDeferredHandshakePackets;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class QuicDeferredHandshakeTest {
    @Test
    public void deferredBytesAreBoundedAndPollReturnsBudget() {
        QuicDeferredHandshakePackets packets = new QuicDeferredHandshakePackets();
        byte[] first = new byte[32768];
        byte[] second = new byte[32768];
        byte[] replacement = new byte[32768];
        first[0] = 1;
        second[0] = 2;
        replacement[0] = 3;

        packets.offer(first, 0, first.length, System.nanoTime());
        packets.offer(second, 0, second.length, System.nanoTime());
        packets.offer(new byte[] { 4 }, 0, 1, System.nanoTime());
        assertArrayEquals(first, packets.poll().getBytes());

        packets.offer(replacement, 0, replacement.length, System.nanoTime());
        assertArrayEquals(second, packets.poll().getBytes());
        assertArrayEquals(replacement, packets.poll().getBytes());
        assertNull(packets.poll());
    }

    @Test
    public void entryLimitAndClosePreventFurtherRetention() {
        QuicDeferredHandshakePackets packets = new QuicDeferredHandshakePackets();
        for (int i = 0; i < 100; i++) {
            packets.offer(new byte[] { (byte) i }, 0, 1, System.nanoTime());
        }
        for (int i = 0; i < 64; i++) {
            assertArrayEquals(new byte[] { (byte) i }, packets.poll().getBytes());
        }
        assertNull(packets.poll());

        packets.offer(new byte[100], 0, 100, System.nanoTime());
        packets.close();
        packets.offer(new byte[100], 0, 100, System.nanoTime());
        assertNull(packets.poll());
    }

    @Test
    public void retainedPacketIsAnIndependentExactSlice() {
        QuicDeferredHandshakePackets packets = new QuicDeferredHandshakePackets();
        byte[] packet = { 1, 2, 3, 4 };
        packets.offer(packet, 1, 3, System.nanoTime());
        packet[1] = 9;

        assertArrayEquals(new byte[] { 2, 3 }, packets.poll().getBytes());
        assertNull(packets.poll());
    }

    @Test
    public void resetRestoresBudgetWithoutReopeningAClosedQueue() {
        QuicDeferredHandshakePackets packets = new QuicDeferredHandshakePackets();
        byte[] packet = new byte[65536];
        packets.offer(packet, 0, packet.length, System.nanoTime());
        packets.reset();
        assertNull(packets.poll());

        packets.offer(packet, 0, packet.length, System.nanoTime());
        assertArrayEquals(packet, packets.poll().getBytes());

        packets.close();
        packets.reset();
        packets.offer(packet, 0, packet.length, System.nanoTime());
        assertNull(packets.poll());
    }

    @Test
    @Timeout(value = 5, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentCloseCannotLeaveDeferredPackets() throws Exception {
        QuicDeferredHandshakePackets packets = new QuicDeferredHandshakePackets();
        CountDownLatch started = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread producer = new Thread(() -> {
            try {
                byte[] data = new byte[128];
                packets.offer(data, 0, data.length, System.nanoTime());
                started.countDown();
                for (int i = 0; i < 1000; i++) {
                    packets.offer(data, 0, data.length, System.nanoTime());
                }
            } catch (Throwable error) {
                failure.set(error);
            }
        });
        producer.start();
        try {
            assertTrue(started.await(2, TimeUnit.SECONDS));
            packets.close();
        } finally {
            producer.join(2000);
        }

        assertFalse(producer.isAlive());
        assertNull(failure.get());
        assertNull(packets.poll());
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientAuthenticatesDeferredHandshakeAfterReceivingServerHello() throws Exception {
        SoContextService context = WriteRetryTestHelper.createContextService();
        InetSocketAddress loopback = new InetSocketAddress("127.0.0.1", 0);
        try (DatagramChannel peer = DatagramChannel.open(); DatagramChannel capture = DatagramChannel.open(); DatagramChannel local = DatagramChannel.open()) {
            peer.bind(loopback);
            capture.bind(loopback);
            peer.configureBlocking(false);
            capture.configureBlocking(false);

            QuicSoConfig clientConfig = new QuicSoConfig();
            clientConfig.setSslConfig(QuicTlsTestSupport.clientConfig());
            try (QuicAsyncClientChannel client = new QuicAsyncClientChannel(context.nextID(), local, context, peer.getLocalAddress(), clientConfig)) {
                BasicFuture<NetChannel> connected = new BasicFuture<>();
                client.connectTo(channel -> {
                }, connected);
                SocketAddress clientAddress = local.getLocalAddress();
                byte[] initialWire = receive(peer);
                QuicPacket.ParsedPacket initial = QuicPacket.parseLongHeader(initialWire, 0, initialWire.length);
                assertNotNull(initial);
                assertEquals(QuicPacket.TYPE_INITIAL, initial.packetType);

                QuicSoConfig serverConfig = new QuicSoConfig();
                serverConfig.setSslConfig(QuicTlsTestSupport.serverConfig());
                SocketAddress captureAddress = capture.getLocalAddress();
                QuicAsyncChannelHandshake server = new QuicAsyncChannelHandshake(false, serverConfig, peer, captureAddress, false);
                try {
                    server.deriveInitialKeys(initial.dcid);
                    server.initTlsEngine();
                    server.recordReceivedDatagram(initialWire.length);
                    assertTrue(server.decryptLongHeaderPacket(initialWire, 0, initial, QuicAsyncChannelHandshake.LEVEL_INITIAL));
                    assertTrue(server.processServerInitial(initial, captureAddress));

                    byte[] serverHello = receive(capture);
                    QuicPacket.ParsedPacket helloPacket = QuicPacket.parseLongHeader(serverHello, 0, serverHello.length);
                    assertNotNull(helloPacket);
                    assertEquals(QuicPacket.TYPE_INITIAL, helloPacket.packetType);
                    List<byte[]> earlyFlight = captureHandshakeFlight(capture, server);
                    for (byte[] packet : earlyFlight) {
                        assertEquals(packet.length, peer.send(ByteBuffer.wrap(packet), clientAddress));
                    }
                    assertEquals(serverHello.length, peer.send(ByteBuffer.wrap(serverHello), clientAddress));

                    QuicPacket.ParsedPacket finished = receiveClientFinished(peer, server);
                    assertTrue(server.processServerHandshake(finished, captureAddress));
                    while (!connected.isDone()) {
                        byte[] reply = receive(capture);
                        assertEquals(reply.length, peer.send(ByteBuffer.wrap(reply), clientAddress));
                        if (!QuicPacket.isLongHeader(reply)) {
                            break;
                        }
                    }
                    assertInstanceOf(QuicChannel.class, connected.get(2, TimeUnit.SECONDS)).close().get(2, TimeUnit.SECONDS);
                } finally {
                    server.stopRecovery();
                    server.destroyApplicationKeys();
                }
            }
        } finally {
            context.shutdown();
        }
    }

    private static List<byte[]> captureHandshakeFlight(DatagramChannel capture, QuicAsyncChannelHandshake server) throws Exception {
        int remaining = server.getTlsEngine().getHandshakeBytes().length;
        byte[][] keys = server.getTlsEngine().getServerHandshakeKeys();
        List<byte[]> flight = new ArrayList<>();
        while (remaining > 0) {
            byte[] wire = receive(capture);
            byte[] copy = wire.clone();
            QuicPacket.ParsedPacket packet = QuicPacket.parseLongHeader(copy, 0, copy.length);
            assertNotNull(packet);
            assertEquals(QuicPacket.TYPE_HANDSHAKE, packet.packetType);
            assertTrue(QuicPacket.decryptLongHeaderPacket(copy, 0, packet, keys[0], keys[1], keys[2], 0));
            long[] crypto = QuicControlFrames.parseCryptoFrame(packet.payload, 0);
            assertNotNull(crypto);
            remaining -= (int) crypto[2];
            flight.add(wire);
        }
        assertEquals(0, remaining);
        return flight;
    }

    private static QuicPacket.ParsedPacket receiveClientFinished(DatagramChannel peer, QuicAsyncChannelHandshake server) throws Exception {
        for (int i = 0; i < 10; i++) {
            byte[] wire = receive(peer);
            QuicPacket.ParsedPacket packet = QuicPacket.parseLongHeader(wire, 0, wire.length);
            assertNotNull(packet);
            if (packet.packetType != QuicPacket.TYPE_HANDSHAKE) {
                continue;
            }
            assertTrue(server.decryptLongHeaderPacket(wire, 0, packet, QuicAsyncChannelHandshake.LEVEL_HANDSHAKE));
            if (QuicControlFrames.parseCryptoFrame(packet.payload, 0) != null) {
                return packet;
            }
        }
        return fail("client did not produce its authenticated Finished after the reordered server flight");
    }

    private static byte[] receive(DatagramChannel channel) throws Exception {
        ByteBuffer buffer = ByteBuffer.allocate(4096);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (System.nanoTime() < deadline) {
            if (channel.receive(buffer) != null) {
                return Arrays.copyOf(buffer.array(), buffer.position());
            }
            Thread.sleep(1);
        }
        return fail("QUIC peer did not receive a datagram");
    }
}
