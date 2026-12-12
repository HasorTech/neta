/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.Arrays;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.WriteRetryTestHelper;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import net.hasor.neta.channel.transport.quic.packet.QuicVersionNegotiation;
import net.hasor.neta.channel.transport.quic.tls.QuicTicketTestSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class QuicVersionNegotiationTest {
    private static final byte[] SERVER_CID = new byte[8];

    @Test
    public void firstDestinationCidDeterminesCoalescedClientRouting() throws Exception {
        try (Fixture f = new Fixture()) {
            byte[] prefix = f.initial(QuicVersion.V1, 0, new byte[] { QuicFrameType.PING }, 128);
            prefix[6] ^= 1;
            byte[] second = f.initial(QuicVersion.V1, 1, new byte[] { QuicFrameType.PING }, 1200 - prefix.length);
            f.send(ByteBuffer.allocate(prefix.length + second.length).put(prefix).put(second).array());
            f.send(f.vn(f.first, QuicVersion.VERSION_2));
            QuicPacket.ParsedPacket restarted = f.read();
            assertEquals(QuicVersion.VERSION_2, restarted.version);
            assertFalse(Arrays.equals(f.first.scid, restarted.scid));
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void originalVersionAnywhereInListIsIgnored() throws Exception {
        try (Fixture f = new Fixture()) {
            f.send(f.vn(f.first, QuicVersion.VERSION_2, QuicVersion.VERSION_1));
            f.assertRecoveryFor(f.first);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void incorrectSourceCidIsIgnored() throws Exception {
        try (Fixture f = new Fixture()) {
            byte[] wrong = f.first.dcid.clone();
            wrong[0] ^= 1;
            f.send(QuicVersionNegotiation.encode(wrong, f.first.scid, new int[] { QuicVersion.VERSION_2 }));
            f.assertRecoveryFor(f.first);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void incorrectDestinationCidIsIgnored() throws Exception {
        try (Fixture f = new Fixture()) {
            byte[] wrong = f.first.scid.clone();
            wrong[0] ^= 1;
            f.send(QuicVersionNegotiation.encode(f.first.dcid, wrong, new int[] { QuicVersion.VERSION_2 }));
            f.assertRecoveryFor(f.first);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unusedHeaderBitsDoNotPreventValidNegotiation() throws Exception {
        try (Fixture f = new Fixture()) {
            byte[] packet = f.vn(f.first, 0x1a2a3a4a, QuicVersion.VERSION_2);
            packet[0] = (byte) 0xbf;
            f.send(packet);
            assertEquals(QuicVersion.VERSION_2, f.read().version);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void noMutualVersionFailsWithoutRestarting() throws Exception {
        try (Fixture f = new Fixture()) {
            f.send(f.vn(f.first, 0x1a2a3a4a));

            ExecutionException failure = assertThrows(ExecutionException.class, () -> f.future.get(3, TimeUnit.SECONDS));
            assertTrue(failure.getCause().getMessage().contains("no mutually supported version"));
            f.assertSilent(1500);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancelledAttemptDoesNotRestartOnVersionNegotiation() throws Exception {
        try (Fixture f = new Fixture()) {
            f.future.cancel(false);
            f.send(f.vn(f.first, QuicVersion.VERSION_2));

            assertTrue(f.future.isCancelled());
            f.assertSilent(1500);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closedAttemptDoesNotRestartOnVersionNegotiation() throws Exception {
        try (Fixture f = new Fixture()) {
            f.client.close();
            f.send(f.vn(f.first, QuicVersion.VERSION_2));

            assertThrows(ExecutionException.class, () -> f.future.get(3, TimeUnit.SECONDS));
            f.assertSilent(1500);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void originalAcknowledgmentAllowsCompatibleSwitchWithoutRestart() throws Exception {
        try (Fixture f = new Fixture()) {
            f.send(f.initialAck(false));
            f.send(f.initial(QuicVersion.V2, 1, new byte[] { QuicFrameType.PING }));
            QuicPacket.ParsedPacket response = f.read();
            assertEquals(QuicVersion.VERSION_2, response.version);
            assertArrayEquals(f.first.scid, response.scid);
            assertArrayEquals(SERVER_CID, response.dcid);
            assertFalse(f.future.isDone());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void discardedDuplicateInitialCannotSelectCompatibleVersion() throws Exception {
        try (Fixture f = new Fixture()) {
            f.send(f.initialAck(false));
            f.send(f.initial(QuicVersion.V2, 0, new byte[] { QuicFrameType.PING }));
            f.send(f.initial(QuicVersion.V1, 1, new byte[] { QuicFrameType.PING }));
            QuicPacket.ParsedPacket response = f.read();
            assertEquals(QuicVersion.VERSION_1, response.version);
            assertArrayEquals(SERVER_CID, response.dcid);
            assertFalse(f.future.isDone());
        }
    }

    @Test
    public void firstCryptoFragmentPinsOriginalVersion() throws Exception {
        try (Fixture f = new Fixture()) {
            f.send(f.initial(QuicVersion.V1, 0, QuicControlFrames.buildCryptoFrame(1, new byte[] { 0 })));
            assertEquals(QuicVersion.VERSION_1, f.read().version);
            f.send(f.initial(QuicVersion.V2, 1, new byte[] { QuicFrameType.PING }));
            f.send(f.initial(QuicVersion.V1, 1, new byte[] { QuicFrameType.PING }));
            f.assertRecoveryFor(f.first, SERVER_CID);
        }
    }

    @Test
    public void unauthenticatedAlternateInitialAllowsIncompatibleRestart() throws Exception {
        try (Fixture f = new Fixture()) {
            byte[] wire = f.initial(QuicVersion.V2, 0, new byte[] { QuicFrameType.PING });
            wire[wire.length - 1] ^= 1;
            f.send(wire);
            f.send(f.vn(f.first, QuicVersion.VERSION_2));
            QuicPacket.ParsedPacket second = f.read();
            assertEquals(QuicVersion.VERSION_2, second.version);
            assertFalse(Arrays.equals(f.first.dcid, second.dcid));
            assertFalse(Arrays.equals(f.first.scid, second.scid));
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void emptyVersionListIsIgnoredWithoutFailingConnect() throws Exception {
        try (Fixture f = new Fixture()) {
            f.send(f.vn(f.first));
            f.assertRecoveryFor(f.first);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void truncatedVersionListIsIgnoredWithoutFailingConnect() throws Exception {
        try (Fixture f = new Fixture()) {
            byte[] packet = f.vn(f.first, QuicVersion.VERSION_2);
            f.send(Arrays.copyOf(packet, packet.length - 1));
            f.assertRecoveryFor(f.first);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void versionNegotiationIsProcessedAtMostOnce() throws Exception {
        try (Fixture f = new Fixture()) {
            f.send(f.vn(f.first, QuicVersion.VERSION_2));
            QuicPacket.ParsedPacket restarted = f.read();
            assertEquals(QuicVersion.VERSION_2, restarted.version);
            f.send(f.vn(restarted, QuicVersion.VERSION_2));
            f.assertRecoveryFor(restarted);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void authenticatedInitialPreventsLaterVersionNegotiation() throws Exception {
        try (Fixture f = new Fixture()) {
            f.send(f.initialAck(false));
            // Match the peer CID learned from the authenticated Initial.
            f.send(QuicVersionNegotiation.encode(SERVER_CID, f.first.scid, new int[] { QuicVersion.VERSION_2 }));
            f.assertRecoveryFor(f.first, SERVER_CID);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void undecryptableInitialDoesNotPreventVersionNegotiation() throws Exception {
        try (Fixture f = new Fixture()) {
            f.send(f.initialAck(true));
            f.send(f.vn(f.first, QuicVersion.VERSION_2));

            assertEquals(QuicVersion.VERSION_2, f.read().version);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void retryPreventsLaterVersionNegotiation() throws Exception {
        try (Fixture f = new Fixture()) {
            ByteBuffer retry = ByteBuffer.allocate(7 + f.first.scid.length + 8 + 1);
            retry.put((byte) 0xf0).putInt(QuicVersion.VERSION_1).put((byte) f.first.scid.length).put(f.first.scid);
            retry.put((byte) 8).put(new byte[8]).put((byte) 1);
            byte[] tag = QuicCrypto.computeRetryIntegrityTag(f.first.dcid, retry.array(), QuicVersion.V1);
            byte[] wire = ByteBuffer.allocate(retry.capacity() + tag.length).put(retry.array()).put(tag).array();
            f.send(wire);
            QuicPacket.ParsedPacket retried = f.read();
            assertArrayEquals(new byte[] { 1 }, retried.token);
            f.send(f.vn(retried, QuicVersion.VERSION_2));
            f.assertRecoveryFor(retried);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void validNegotiationUsesFreshConnectionIdsAndStopsOldRecovery() throws Exception {
        try (Fixture f = new Fixture()) {
            f.send(f.vn(f.first, QuicVersion.VERSION_2));
            QuicPacket.ParsedPacket second = f.read();
            assertEquals(QuicVersion.VERSION_2, second.version);
            assertFalse(Arrays.equals(f.first.scid, second.scid));
            assertFalse(Arrays.equals(f.first.dcid, second.dcid));
            f.assertRecoveryFor(second);
            f.assertSilent(150);
        }
    }

    @Test
    public void versionRestartErasesTheAbandonedTicketSecrets() throws Exception {
        byte[] ticketKey = new byte[32];
        Arrays.fill(ticketKey, (byte) 7);
        try (Fixture f = new Fixture(ticketKey)) {
            var original = f.client.handshake().getTlsEngine();
            var erased = QuicTicketTestSupport.watchResumptionErasure(original, ticketKey);
            assertFalse(erased.getAsBoolean());
            f.send(f.vn(f.first, QuicVersion.VERSION_2));
            assertEquals(QuicVersion.VERSION_2, f.read().version);
            assertTrue(erased.getAsBoolean());
            QuicTicketTestSupport.assertNoResumptionOffer(original);
        }
    }

    private static final class Fixture implements AutoCloseable {
        final SoContextService        context = WriteRetryTestHelper.createContextService();
        final DatagramChannel         local   = DatagramChannel.open();
        final DatagramSocket          peer    = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0));
        final BasicFuture<NetChannel> future  = new BasicFuture<>();
        final QuicAsyncClientChannel  client;
        final QuicPacket.ParsedPacket first;
        final InetSocketAddress       address;

        private Fixture() throws Exception {
            this(null);
        }

        private Fixture(byte[] ticketKey) throws Exception {
            local.bind(new InetSocketAddress("127.0.0.1", 0));
            address = (InetSocketAddress) local.getLocalAddress();
            QuicSoConfig config = new QuicSoConfig();
            config.setSslConfig(QuicTlsTestSupport.clientConfig());
            if (ticketKey != null) {
                // The cached ticket and the connection must use the same certificate verification name.
                config.getSslConfig().setPeerHost("localhost");
                assertTrue(QuicTicketTestSupport.rememberClientTicket(QuicVersion.VERSION_1, new byte[] { 1 }, ticketKey, 60, 0, config.getSslConfig(), config.getSslConfig().getPeerHost(), peer.getLocalPort(), "neta-quic-test", QuicTlsTestSupport.certificate(), null));
            }
            client = new QuicAsyncClientChannel(1, local, context, peer.getLocalSocketAddress(), config);
            client.connectTo(c -> {
            }, future);
            first = read();
        }

        private void send(byte[] packet) throws Exception {
            peer.send(new DatagramPacket(packet, packet.length, address));
        }

        private byte[] initial(QuicVersion version, long number, byte[] payload) throws Exception {
            return initial(version, number, payload, 1200);
        }

        private byte[] initial(QuicVersion version, long number, byte[] payload, int minimumSize) throws Exception {
            byte[][] keys = QuicCrypto.derivePacketKeys(QuicCrypto.deriveInitialSecrets(first.dcid, version)[1], version);
            return QuicPacket.buildLongHeaderPacket(version, QuicPacket.TYPE_INITIAL, first.scid, SERVER_CID, null, number, payload, keys[0], keys[1], keys[2], minimumSize);
        }

        private byte[] vn(QuicPacket.ParsedPacket packet, int... versions) {
            return QuicVersionNegotiation.encode(packet.dcid, packet.scid, versions);
        }

        private void assertRecoveryFor(QuicPacket.ParsedPacket active) throws Exception {
            assertRecoveryFor(active, active.dcid);
        }

        private void assertRecoveryFor(QuicPacket.ParsedPacket active, byte[] remoteCid) throws Exception {
            QuicPacket.ParsedPacket probe = read();
            assertEquals(active.version, probe.version);
            assertArrayEquals(active.scid, probe.scid);
            assertArrayEquals(remoteCid, probe.dcid);
            assertArrayEquals(active.token, probe.token);
            assertFalse(future.isDone(), "recovery must leave the handshake pending");
        }

        private void assertSilent(int timeoutMillis) throws Exception {
            peer.setSoTimeout(timeoutMillis);
            assertThrows(SocketTimeoutException.class, () -> peer.receive(new DatagramPacket(new byte[65535], 65535)));
        }

        private byte[] initialAck(boolean corrupt) throws Exception {
            byte[][] keys = QuicCrypto.derivePacketKeys(QuicCrypto.deriveInitialSecrets(first.dcid, QuicVersion.V1)[1], QuicVersion.V1);
            byte[] packet = QuicPacket.buildLongHeaderPacket(QuicVersion.V1, QuicPacket.TYPE_INITIAL, first.scid, SERVER_CID, null, 0, QuicControlFrames.buildAckFrame(0, 0), keys[0], keys[1], keys[2], 1200);
            if (corrupt) {
                packet[packet.length - 1] ^= 1;
            }
            return packet;
        }

        private QuicPacket.ParsedPacket read() throws Exception {
            peer.setSoTimeout(3000);
            DatagramPacket wire = new DatagramPacket(new byte[65535], 65535);
            peer.receive(wire);
            QuicPacket.ParsedPacket packet = QuicPacket.parseLongHeader(wire.getData(), 0, wire.getLength());
            assertNotNull(packet);
            assertEquals(QuicPacket.TYPE_INITIAL, packet.packetType);
            return packet;
        }

        public void close() throws Exception {
            try {
                client.close();
            } finally {
                peer.close();
                context.shutdown();
            }
        }
    }
}
