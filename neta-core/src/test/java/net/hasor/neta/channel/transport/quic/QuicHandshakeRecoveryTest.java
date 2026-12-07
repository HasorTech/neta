/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.SoTaskCaptureContext;
import net.hasor.neta.channel.WriteRetryTestHelper;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import net.hasor.neta.channel.transport.quic.handshake.QuicDeferredHandshakePackets;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class QuicHandshakeRecoveryTest {
    @Test
    public void stoppingHandshakeRecoveryCancelsTheRegistrationWithoutReportingFailure() throws Exception {
        SoTaskCaptureContext context = new SoTaskCaptureContext();
        try (Fixture f = new Fixture(true)) {
            f.handshake.initiateClientHandshake(f.peer.getLocalAddress());
            f.handshake.startRecovery(context, f.failure::set);
            var recovery = context.nextSubmission();
            assertNotNull(recovery);
            assertFalse(recovery.isDone());
            f.handshake.stopRecovery();
            assertTrue(recovery.isCancelled());
            f.handshake.startRecovery(context, f.failure::set);
            assertNull(context.nextSubmission());
            assertNull(f.failure.get());
        } finally {
            context.shutdown();
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void corruptInitialDoesNotPreventRetryingTheValidPacket() throws Exception {
        try (Fixture f = new Fixture(true)) {
            byte[][] secrets = QuicCrypto.deriveInitialSecrets(new byte[8], QuicVersion.V1);
            byte[][] keys = QuicCrypto.derivePacketKeys(secrets[1], QuicVersion.V1);
            byte[] wire = QuicPacket.buildLongHeaderPacket(QuicVersion.V1, QuicPacket.TYPE_INITIAL, f.handshake.getLocalCid(), new byte[8], null, 0, new byte[] { QuicFrameType.PING }, keys[0], keys[1], keys[2], 1200);
            byte[] corrupt = wire.clone();
            corrupt[corrupt.length - 1] ^= 1;
            QuicPacket.ParsedPacket untrusted = QuicPacket.parseLongHeader(corrupt, 0, corrupt.length);
            QuicPacket.ParsedPacket valid = QuicPacket.parseLongHeader(wire, 0, wire.length);

            assertFalse(f.handshake.decryptLongHeaderPacket(corrupt, 0, untrusted, QuicAsyncChannelHandshake.LEVEL_INITIAL));
            assertTrue(f.handshake.decryptLongHeaderPacket(wire, 0, valid, QuicAsyncChannelHandshake.LEVEL_INITIAL));
            assertEquals(QuicFrameType.PING, valid.payload[0]);
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void congestionBlockedHandshakePacketReceivesPacketNumberAfterCapacityReturns() throws Exception {
        try (Fixture f = new Fixture(true)) {
            f.handshake.initiateClientHandshake(f.peer.getLocalAddress());
            QuicPacket.ParsedPacket clientInitial = decryptInitial(f.read(1000));
            QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
            byte[] serverCid = new byte[8];
            server.setConnectionIds(serverCid, clientInitial.dcid);
            long[] crypto = QuicControlFrames.parseCryptoFrame(clientInitial.payload, 0);
            assertNotNull(crypto);
            int start = (int) crypto[1];
            byte[] clientHello = Arrays.copyOfRange(clientInitial.payload, start, start + (int) crypto[2]);
            assertTrue(server.processClientHello(clientHello));
            QuicPacket.ParsedPacket hello = new QuicPacket.ParsedPacket();
            hello.scid = serverCid;
            hello.payload = QuicControlFrames.buildCryptoFrame(0, server.getServerHelloBytes());
            assertTrue(f.handshake.processClientInitialResponse(hello));
            byte[] response = f.read(500);
            QuicPacket.ParsedPacket initialAck = QuicPacket.parseLongHeader(response, 0, response.length);
            assertEquals(QuicPacket.TYPE_INITIAL, initialAck.packetType);
            byte[][] initialKeys = QuicCrypto.derivePacketKeys(QuicCrypto.deriveInitialSecrets(clientInitial.dcid, QuicVersion.V1)[0], QuicVersion.V1);
            assertTrue(QuicPacket.decryptLongHeaderPacket(response, 0, initialAck, initialKeys[0], initialKeys[1], initialKeys[2], clientInitial.packetNumber));
            assertEquals(QuicFrameType.ACK, initialAck.payload[0]);

            QuicSentPacketTracker tracker = f.handshake.getSentPacketTracker();
            long available = tracker.getCongestionControl().getCwnd() - tracker.getBytesInFlight();
            // Client Finished fits before protection but exceeds the remaining window with its header and tag.
            tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, 0, null, (int) (available - 64), true, true);
            QuicPacket.ParsedPacket flight = new QuicPacket.ParsedPacket();
            flight.payload = QuicControlFrames.buildCryptoFrame(0, server.getHandshakeBytes());
            assertTrue(f.handshake.processClientHandshakeResponse(flight));
            byte[][] keys = server.getClientHandshakeKeys();
            QuicPacket.ParsedPacket ack = decryptHandshake(f.read(500), keys, 0);
            assertEquals(QuicFrameType.ACK, ack.payload[0]);
            assertEquals(0, ack.packetNumber, "the blocked packet must leave packet number zero available for the ACK");
            assertNull(f.poll(50));

            tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, java.util.Collections.singletonList(new long[] { 0, 0 }), -1);
            f.start();
            QuicPacket.ParsedPacket finished = decryptHandshake(f.read(1000), keys, ack.packetNumber);
            assertEquals(ack.packetNumber + 1, finished.packetNumber);
            assertArrayEquals(QuicControlFrames.buildCryptoFrame(0, f.handshake.getTlsEngine().clientHandshakeFlight()), finished.payload);
            assertNull(f.failure.get());
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void initialProtectionSendsOneCloseWithTheOriginalError() throws Exception {
        try (Fixture f = new Fixture(true)) {
            f.handshake.deriveInitialKeys(f.handshake.getRemoteCid());
            f.handshake.sendTransportClose(QuicErrorCode.AEAD_LIMIT_REACHED, 0);
            QuicPacket.ParsedPacket packet = decryptInitial(f.read(500));

            assertEquals(QuicFrameType.CONNECTION_CLOSE, packet.payload[0]);
            assertEquals(QuicErrorCode.AEAD_LIMIT_REACHED, QuicVarInt.decode(packet.payload, 1)[0]);
            f.handshake.sendTransportClose(QuicErrorCode.AEAD_LIMIT_REACHED, 0);
            assertNull(f.poll(50));
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void pendingInitialWaitsForCongestionCapacity() throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            QuicSentPacketTracker tracker = fixture.handshake.getSentPacketTracker();
            tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, 0, null, (int) QuicCongestionControl.INITIAL_WINDOW, true, true);
            fixture.handshake.initiateClientHandshake(fixture.peer.getLocalAddress());
            assertNull(fixture.poll(100), "ordinary CRYPTO must wait for congestion capacity");
            fixture.start();
            tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, java.util.Collections.singletonList(new long[] { 0, 0 }), -1);

            assertEquals(1200, fixture.read(1000).length);
            assertNull(fixture.failure.get());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fullWindowStillAllowsOneInitialPtoProbe() throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            fixture.handshake.initiateClientHandshake(fixture.peer.getLocalAddress());
            QuicPacket.ParsedPacket initial = decryptInitial(fixture.read(1000));
            QuicSentPacketTracker tracker = fixture.handshake.getSentPacketTracker();
            tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, 0, null, (int) (QuicCongestionControl.INITIAL_WINDOW - tracker.getBytesInFlight()), true, true);
            fixture.start();

            byte[] wire = fixture.read(3000);
            assertEquals(1200, wire.length);
            QuicPacket.ParsedPacket probe = decryptInitial(wire);
            assertTrue(probe.packetNumber > initial.packetNumber);
            assertArrayEquals(initial.payload, probe.payload);
            assertEquals(QuicCongestionControl.INITIAL_WINDOW + 1200, tracker.getBytesInFlight());
            assertNull(fixture.poll(100));
            assertNull(fixture.failure.get());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void bootstrapCloseFailsPendingConnectAndStopsProbes() throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            QuicSoConfig config = new QuicSoConfig();
            config.setSslConfig(QuicTlsTestSupport.clientConfig());
            QuicAsyncClientChannel channel = new QuicAsyncClientChannel(1, fixture.local, fixture.context, fixture.peer.getLocalAddress(), config);
            BasicFuture<NetChannel> future = new BasicFuture<>();

            try {
                channel.connectTo(context -> {
                }, future);
                fixture.read(1000);
                channel.close();

                assertTrue(future.isDone(), "pending connect must fail on close");
                assertNotNull(future.getCause());
                assertNull(fixture.poll(1300));
            } finally {
                channel.close();
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void timerRetransmitsCryptoWithNewPacketNumberWithoutReceivingAnything() throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            fixture.handshake.initiateClientHandshake(fixture.peer.getLocalAddress());
            byte[] original = fixture.read(1000);
            fixture.start();
            byte[] probe = fixture.read(4000);
            assertEquals(1200, original.length);
            assertEquals(1200, probe.length);
            QuicPacket.ParsedPacket first = decryptInitial(original);
            QuicPacket.ParsedPacket second = decryptInitial(probe);
            assertTrue(second.packetNumber > first.packetNumber);
            assertArrayEquals(first.payload, second.payload);
            assertTrue(fixture.handshake.getSentPacketTracker().getBytesInFlight() >= 2400);
            assertNull(fixture.failure.get());
            fixture.handshake.stopRecovery();
            assertEquals(0, fixture.handshake.getSentPacketTracker().getBytesInFlight());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void stopReleasesRecordsAndPreventsLaterProbe() throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            fixture.handshake.initiateClientHandshake(fixture.peer.getLocalAddress());
            fixture.read(1000);
            fixture.start();
            fixture.handshake.stopRecovery();
            QuicPacket.ParsedPacket late = new QuicPacket.ParsedPacket();
            late.payload = new byte[] { 1 };

            assertFalse(fixture.handshake.processClientInitialResponse(late));
            assertFalse(fixture.handshake.processClientHandshakeResponse(late));
            assertFalse(fixture.handshake.processHandshakeDone());
            assertEquals(0, fixture.handshake.getSentPacketTracker().getUnackedCount());
            assertNull(fixture.poll(1300));
            assertNull(fixture.failure.get());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellingPendingConnectStopsProbes() throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            QuicSoConfig config = new QuicSoConfig();
            config.setSslConfig(QuicTlsTestSupport.clientConfig());
            var deferred = new QuicDeferredHandshakePackets();
            QuicAsyncClientChannel channel = new QuicAsyncClientChannel(1, fixture.local, fixture.context, fixture.peer.getLocalAddress(), config, deferred);
            BasicFuture<NetChannel> future = new BasicFuture<>();

            try {
                channel.connectTo(context -> {
                }, future);
                byte[] initialWire = fixture.read(1000);
                QuicPacket.ParsedPacket initial = QuicPacket.parseLongHeader(initialWire, 0, initialWire.length);
                byte[] early = QuicPacket.buildLongHeaderPacket(QuicVersion.V1, QuicPacket.TYPE_HANDSHAKE, initial.scid, initial.dcid, null, 0, new byte[] { QuicFrameType.PING }, new byte[16], new byte[12], new byte[16], 0);
                channel.onQuicDatagram(fixture.local, fixture.peer.getLocalAddress(), ByteBuffer.wrap(early));
                assertArrayEquals(early, deferred.poll().getBytes());
                channel.onQuicDatagram(fixture.local, fixture.peer.getLocalAddress(), ByteBuffer.wrap(early));

                assertTrue(future.cancel());
                assertNull(deferred.poll(), "cancelled connect retained the deferred Handshake");
                deferred.offer(early, 0, early.length, System.nanoTime());
                assertNull(deferred.poll(), "late enqueue after cancellation");
                assertNull(fixture.poll(1300));
                assertTrue(future.isCancelled());
            } finally {
                channel.close();
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void pendingServerFlightRespectsAmplificationBudgetAndResumes() throws Exception {
        try (Fixture fixture = new Fixture(false)) {
            QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true);
            QuicPacket.ParsedPacket parsed = new QuicPacket.ParsedPacket();
            parsed.payload = QuicControlFrames.buildCryptoFrame(0, client.generateClientHello());
            parsed.scid = new byte[8];
            fixture.handshake.recordReceivedDatagram(400);
            fixture.handshake.processServerInitial(parsed, fixture.peer.getLocalAddress());
            fixture.start();
            byte[] initial = fixture.read(1000);
            assertEquals(1200, initial.length);
            QuicPacket.ParsedPacket hello = QuicPacket.parseLongHeader(initial, 0, initial.length);
            byte[][] write = QuicCrypto.derivePacketKeys(QuicCrypto.deriveInitialSecrets(new byte[8], QuicVersion.V1)[1], QuicVersion.V1);
            assertTrue(QuicPacket.decryptLongHeaderPacket(initial, 0, hello, write[0], write[1], write[2], 0));
            long[] crypto = QuicControlFrames.parseCryptoFrame(hello.payload, 0);
            assertNotNull(crypto);
            assertTrue(client.processServerHello(Arrays.copyOfRange(hello.payload, (int) crypto[1], (int) (crypto[1] + crypto[2]))));
            assertNull(fixture.poll(100));
            QuicSentPacketTracker recovery = fixture.handshake.getSentPacketTracker();
            assertEquals(Long.MAX_VALUE, recovery.getRecoveryDelay(QuicSentPacketTracker.INITIAL));
            fixture.handshake.recordReceivedDatagram(1200);
            byte[] handshake = fixture.read(1000);
            QuicPacket.ParsedPacket first = decryptHandshake(handshake, client.getServerHandshakeKeys(), -1);
            assertEquals(0, first.packetNumber, "an amplification-blocked flight must wait before protection");
            fixture.handshake.recordReceivedDatagram(2400);
            byte[] wire;
            QuicPacket.ParsedPacket probe;
            do {
                wire = fixture.read(2000);
                probe = QuicPacket.parseLongHeader(wire, 0, wire.length);
            } while (probe.packetType != QuicPacket.TYPE_INITIAL);
            assertTrue(QuicPacket.decryptLongHeaderPacket(wire, 0, probe, write[0], write[1], write[2], hello.packetNumber));
            assertTrue(probe.packetNumber > hello.packetNumber);
            assertEquals(QuicFrameType.CRYPTO, probe.payload[0]);
            QuicPacket.ParsedPacket companion = decryptHandshake(fixture.read(500), client.getServerHandshakeKeys(), first.packetNumber);
            assertTrue(companion.packetNumber > first.packetNumber);
            assertArrayEquals(first.payload, companion.payload);

            assertNull(fixture.failure.get());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void transportCloseCannotBypassUnvalidatedAddressBudget() throws Exception {
        try (Fixture fixture = new Fixture(false)) {
            fixture.handshake.recordReceivedDatagram(1);
            fixture.handshake.sendTransportClose(QuicErrorCode.PROTOCOL_VIOLATION, 0);
            assertNull(fixture.poll(100));
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void transportCloseSharesAlreadyConsumedHandshakeBudget() throws Exception {
        try (Fixture fixture = new Fixture(false)) {
            fixture.handshake.recordReceivedDatagram(400);
            assertEquals(1200, fixture.handshake.sendPacket(new byte[1200]));
            fixture.read(1000);
            fixture.handshake.sendTransportClose(QuicErrorCode.PROTOCOL_VIOLATION, 0);
            assertNull(fixture.poll(100));
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void allServerPacketsShareExactDatagramBudget() throws Exception {
        try (Fixture fixture = new Fixture(false)) {
            fixture.handshake.recordReceivedDatagram(10);
            assertEquals(30, fixture.handshake.sendPacket(new byte[30]));
            assertEquals(0, fixture.handshake.sendPacket(new byte[1]));
            fixture.handshake.recordReceivedDatagram(1);

            assertEquals(3, fixture.handshake.sendPacket(new byte[3]));
            assertEquals(0, fixture.handshake.sendPacket(new byte[1]));
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void retryValidatedServerCanSendWithoutAmplificationCredit() throws Exception {
        try (Fixture fixture = new Fixture(false)) {
            fixture.handshake.restoreServerRetry(new byte[8], new byte[] { 1 });
            assertEquals(1200, fixture.handshake.sendPacket(new byte[1200]));
            assertEquals(1200, fixture.read(1000).length);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void acknowledgedClientInitialStillProbesUntilAddressValidation() throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            fixture.handshake.initiateClientHandshake(fixture.peer.getLocalAddress());
            QuicPacket.ParsedPacket sent = decryptInitial(fixture.read(1000));
            QuicPacket.ParsedPacket ack = new QuicPacket.ParsedPacket();
            ack.scid = new byte[8];
            ack.payload = QuicControlFrames.buildAckFrame(sent.packetNumber, 0);
            fixture.handshake.processClientInitialResponse(ack);
            fixture.start();
            byte[] probe = fixture.read(1500);
            assertTrue(probe.length >= 1200);
            QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(probe, 0, probe.length);
            // Initial keys remain based on the original DCID, not the server's new CID.
            byte[][] keys = QuicCrypto.derivePacketKeys(QuicCrypto.deriveInitialSecrets(sent.dcid, QuicVersion.V1)[0], QuicVersion.V1);
            assertTrue(QuicPacket.decryptLongHeaderPacket(probe, 0, parsed, keys[0], keys[1], keys[2], sent.packetNumber));
            assertEquals(QuicFrameType.PING, parsed.payload[0]);
            assertTrue(parsed.packetNumber > sent.packetNumber);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void clientUsesHandshakeProbeWhenKeysExistAndStopsAfterHandshakeAck() throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            fixture.handshake.initiateClientHandshake(fixture.peer.getLocalAddress());
            QuicPacket.ParsedPacket initial = decryptInitial(fixture.read(1000));
            QuicSoConfig config = new QuicSoConfig();
            config.setSslConfig(QuicTlsTestSupport.serverConfig());
            QuicAsyncChannelHandshake server = new QuicAsyncChannelHandshake(false, config, fixture.peer, fixture.local.getLocalAddress(), false);
            server.deriveInitialKeys(initial.dcid);
            server.initTlsEngine();
            server.recordReceivedDatagram(1200);
            try {
                server.processServerInitial(initial, fixture.local.getLocalAddress());
                java.net.DatagramPacket datagram = new java.net.DatagramPacket(new byte[4096], 4096);
                fixture.local.socket().setSoTimeout(1000);
                fixture.local.socket().receive(datagram);
                byte[] hello = Arrays.copyOf(datagram.getData(), datagram.getLength());
                QuicPacket.ParsedPacket response = QuicPacket.parseLongHeader(hello, 0, hello.length);
                assertTrue(fixture.handshake.decryptLongHeaderPacket(hello, 0, response, QuicAsyncChannelHandshake.LEVEL_INITIAL));
                assertTrue(fixture.handshake.processClientInitialResponse(response));
                fixture.start();
                byte[] probe = fixture.read(1000);
                QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(probe, 0, probe.length);
                if (parsed.packetType == QuicPacket.TYPE_INITIAL) {
                    probe = fixture.read(1000); // The pending Initial ACK can precede the probe.
                    parsed = QuicPacket.parseLongHeader(probe, 0, probe.length);
                }

                assertEquals(QuicPacket.TYPE_HANDSHAKE, parsed.packetType);
                assertTrue(server.decryptLongHeaderPacket(probe, 0, parsed, QuicAsyncChannelHandshake.LEVEL_HANDSHAKE));
                assertEquals(QuicFrameType.PING, parsed.payload[0]);
                QuicPacket.ParsedPacket ack = new QuicPacket.ParsedPacket();
                ack.payload = QuicControlFrames.buildAckFrame(parsed.packetNumber, 0);
                fixture.handshake.processClientHandshakeResponse(ack);
                assertNull(fixture.poll(200));
            } finally {
                server.stopRecovery();
            }
        }
    }

    private static QuicPacket.ParsedPacket decryptInitial(byte[] bytes) throws Exception {
        QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(bytes, 0, bytes.length);
        byte[][] secrets = QuicCrypto.deriveInitialSecrets(parsed.dcid, QuicVersion.fromVersion(parsed.version));
        byte[][] keys = QuicCrypto.derivePacketKeys(secrets[0], QuicVersion.fromVersion(parsed.version));
        assertTrue(QuicPacket.decryptLongHeaderPacket(bytes, 0, parsed, keys[0], keys[1], keys[2], 0));
        return parsed;
    }

    private static QuicPacket.ParsedPacket decryptHandshake(byte[] bytes, byte[][] keys, long largestReceived) throws Exception {
        QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(bytes, 0, bytes.length);
        assertEquals(QuicPacket.TYPE_HANDSHAKE, parsed.packetType);
        assertTrue(QuicPacket.decryptLongHeaderPacket(bytes, 0, parsed, keys[0], keys[1], keys[2], largestReceived));
        return parsed;
    }

    private static final class Fixture implements AutoCloseable {
        final SoContextService           context = WriteRetryTestHelper.createContextService();
        final DatagramChannel            local   = DatagramChannel.open();
        final DatagramChannel            peer    = DatagramChannel.open();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final QuicAsyncChannelHandshake  handshake;

        private Fixture(boolean client) throws Exception {
            local.bind(new InetSocketAddress("127.0.0.1", 0));
            peer.bind(new InetSocketAddress("127.0.0.1", 0));
            peer.configureBlocking(false);
            QuicSoConfig config = new QuicSoConfig();
            config.setSslConfig(client ? QuicTlsTestSupport.clientConfig() : QuicTlsTestSupport.serverConfig());
            handshake = new QuicAsyncChannelHandshake(client, config, local, peer.getLocalAddress(), false);
            handshake.deriveInitialKeys(new byte[8]);
            handshake.initTlsEngine();
        }

        private void start() {
            handshake.startRecovery(context, failure::set);
        }

        private byte[] read(long timeoutMs) throws Exception {
            byte[] packet = poll(timeoutMs);
            assertNotNull(packet, "UDP packet not received");
            return packet;
        }

        private byte[] poll(long timeoutMs) throws Exception {
            long started = System.nanoTime();
            ByteBuffer packet = ByteBuffer.allocate(65536);

            do {
                if (peer.receive(packet) != null) {
                    return Arrays.copyOf(packet.array(), packet.position());
                }
                Thread.sleep(2);
            } while (TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) < timeoutMs);

            return null;
        }

        public void close() throws Exception {
            handshake.stopRecovery();
            try {
                local.close();
            } finally {
                try {
                    peer.close();
                } finally {
                    context.shutdown();
                }
            }
        }
    }
}
