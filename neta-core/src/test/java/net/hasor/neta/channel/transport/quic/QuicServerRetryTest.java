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
import java.security.cert.X509Certificate;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicAckFrames;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import net.hasor.neta.channel.transport.quic.packet.QuicRetryPacket;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import net.hasor.neta.codec.ssl.SslCertConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class QuicServerRetryTest {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void legacyTimestampAndAddressHashCannotForgeValidation() throws Exception {
        try (Fixture f = new Fixture(true)) {
            byte[] forged = ByteBuffer.allocate(16).putInt((int) (System.currentTimeMillis() / 1000)).putInt(f.socket.getLocalSocketAddress().hashCode()).put(f.original).array();
            f.send(f.initial(QuicVersion.V1, f.original, forged, 1200, false));
            byte[] wire = f.receive();
            assertNotNull(QuicRetryPacket.decode(wire, 0, wire.length));
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void retryUsesReceivedVersionNotListenerDefault() throws Exception {
        for (QuicVersion version : new QuicVersion[] { QuicVersion.V1, QuicVersion.V2 }) {
            try (Fixture f = new Fixture(true)) {
                f.send(f.initial(version, f.original, new byte[] { 1 }, 1200, false));
                byte[] wire = f.receive();
                QuicRetryPacket retry = QuicRetryPacket.decode(wire, 0, wire.length);
                assertNotNull(retry);
                assertEquals(version.getVersion(), retry.getVersion());
                assertArrayEquals(f.client, retry.getDcid());
                assertFalse(Arrays.equals(f.original, retry.getScid()));
                assertTrue(QuicCrypto.verifyRetryIntegrityTag(f.original, wire, version));
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void coalescedInitialsGenerateOnlyOneRetry() throws Exception {
        try (Fixture f = new Fixture(true)) {
            byte[] initial = f.initial(QuicVersion.V1, f.original, new byte[] { 1 }, 600, false);
            f.send(ByteBuffer.allocate(initial.length * 2).put(initial).put(initial).array());
            byte[] wire = f.receive();
            assertNotNull(QuicRetryPacket.decode(wire, 0, wire.length));
            f.assertSilent();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void undersizedEncryptedInitialDoesNotTriggerRetry() throws Exception {
        try (Fixture f = new Fixture(true)) {
            byte[] small = f.initial(QuicVersion.V1, f.original, new byte[] { 1 }, 0, false);
            assertTrue(small.length < 1200);
            f.send(small);
            f.assertSilent();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void invalidInitialAeadDoesNotElicitInvalidTokenClose() throws Exception {
        try (Fixture f = new Fixture(true)) {
            QuicRetryPacket retry = f.requestRetry();
            f.client[0] ^= 1;
            f.send(f.initial(QuicVersion.V1, retry.getScid(), retry.getRetryToken(), 1200, true));
            f.assertSilent();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void privatePlaintextRetryStillCompletes() throws Exception {
        try (Fixture f = new Fixture(false)) {
            QuicRetryPacket retry = f.requestRetry();
            f.send(f.initial(QuicVersion.V1, retry.getScid(), retry.getRetryToken(), 0, false));
            byte[] wire = f.receive();
            assertFalse(QuicRetryPacket.matchesHeader(wire));
            QuicPacket.ParsedPacket initial = QuicPacket.parseRawLongHeaderPacket(wire, 0, wire.length);
            assertNotNull(initial);
            assertEquals(QuicPacket.TYPE_INITIAL, initial.packetType);
            assertEquals(QuicFrameType.ACK, initial.payload[0]);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void privatePlaintextMismatchedRetryClosesInItsOwnFormat() throws Exception {
        try (Fixture f = new Fixture(false)) {
            QuicRetryPacket retry = f.requestRetry();
            f.client[0] ^= 1;
            f.send(f.initial(QuicVersion.V1, retry.getScid(), retry.getRetryToken(), 0, false));
            byte[] wire = f.receive();
            QuicPacket.ParsedPacket close = QuicPacket.parseRawLongHeaderPacket(wire, 0, wire.length);
            assertNotNull(close);
            assertEquals(QuicFrameType.CONNECTION_CLOSE, close.payload[0]);
            assertEquals(QuicErrorCode.INVALID_TOKEN, QuicVarInt.decode(close.payload, 1)[0]);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void undersizedLaterInitialDoesNotTerminateExistingHandshake() throws Exception {
        try (Fixture f = new Fixture(true)) {
            f.send(f.initial(QuicVersion.V1, f.original, new byte[0], 1200, false));
            f.receive(); // ACK for the incomplete CRYPTO flight.
            byte[][] keys = QuicCrypto.derivePacketKeys(QuicCrypto.deriveInitialSecrets(f.original, QuicVersion.V1)[0], QuicVersion.V1);
            byte[] forbidden = QuicPacket.buildLongHeaderPacket(QuicVersion.V1, QuicPacket.TYPE_INITIAL, f.original, f.client, new byte[0], 1, new byte[] { 0x1f }, keys[0], keys[1], keys[2], 0);
            assertTrue(forbidden.length < 1200);
            f.send(forbidden);
            f.assertSilent();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void anotherAddressCannotAbortAnExistingHandshake() throws Exception {
        try (Fixture f = new Fixture(true); DatagramSocket other = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0))) {
            f.send(f.initial(QuicVersion.V1, f.original, new byte[0], 1200, false));
            f.receive();
            byte[][] keys = QuicCrypto.derivePacketKeys(QuicCrypto.deriveInitialSecrets(f.original, QuicVersion.V1)[0], QuicVersion.V1);
            byte[] forbidden = QuicPacket.buildLongHeaderPacket(QuicVersion.V1, QuicPacket.TYPE_INITIAL, f.original, f.client, new byte[0], 1, new byte[] { 0x1f }, keys[0], keys[1], keys[2], 1200);
            other.send(new DatagramPacket(forbidden, forbidden.length, f.address));
            f.assertSilent();
            // The legitimate address still owns the live handshake.
            f.send(f.initial(QuicVersion.V1, f.original, new byte[0], 1200, false));
            f.socket.setSoTimeout(2000);
            byte[] wire = f.receive();
            QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(wire, 0, wire.length);
            byte[][] serverKeys = QuicCrypto.derivePacketKeys(QuicCrypto.deriveInitialSecrets(f.original, QuicVersion.V1)[1], QuicVersion.V1);
            assertTrue(QuicPacket.decryptLongHeaderPacket(wire, 0, parsed, serverKeys[0], serverKeys[1], serverKeys[2], 0));
            assertEquals(QuicFrameType.ACK, parsed.payload[0]);
            assertEquals(1, QuicAckFrames.decodeRanges(parsed.payload, 1).get(0)[1]);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void undersizedUnknownVersionDoesNotTriggerNegotiation() throws Exception {
        try (Fixture f = new Fixture(true)) {
            byte[] wire = f.initial(QuicVersion.V1, f.original, new byte[0], 0, false);
            ByteBuffer.wrap(wire, 1, 4).putInt(0xfaceb00c);
            f.send(wire);
            f.assertSilent();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void coalescedPacketsWithDifferentCidsCannotCreditTwoConnections() throws Exception {
        try (Fixture f = new Fixture(true)) {
            byte[] first = f.initial(QuicVersion.V1, f.original, new byte[0], 600, false);
            byte[] second = f.initial(QuicVersion.V1, new byte[8], new byte[] { 1 }, 600, false);
            byte[] combined = ByteBuffer.allocate(first.length + second.length).put(first).put(second).array();
            assertNotNull(QuicPacket.parseLongHeader(combined, 0, combined.length));
            f.send(combined);
            byte[] wire = f.receive();
            assertFalse(QuicRetryPacket.matchesHeader(wire));
            f.assertSilent();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void discardedDatagramsStillContributeCreditForTheirExistingAddress() throws Exception {
        try (Fixture f = Fixture.withLargeHandshakeFlight()) {
            byte[] initial = f.clientHelloInitial(1200);
            f.send(initial);
            int sent = f.assertCappedFlight(initial.length);

            // The undersized packet cannot advance the handshake, but the datagram adds address credit.
            byte[] discarded = f.initial(QuicVersion.V1, f.original, new byte[0], 400, true);
            assertTrue(discarded.length < 1200);
            f.send(discarded);
            byte[] resumed = f.receive(2000);
            assertEquals(QuicPacket.TYPE_HANDSHAKE, f.packetType(resumed));
            assertTrue(sent + resumed.length > 3 * initial.length);
            assertTrue(sent + resumed.length <= 3 * (initial.length + discarded.length));
            f.assertSilent();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void coalescedDatagramIsCreditedOnceNotOncePerPacket() throws Exception {
        try (Fixture f = Fixture.withLargeHandshakeFlight()) {
            byte[] initial = f.clientHelloInitial(600);
            byte[] datagram = ByteBuffer.allocate(initial.length * 2).put(initial).put(initial).array();
            assertEquals(1200, datagram.length);
            f.send(datagram);
            f.assertCappedFlight(datagram.length);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void addressTokenLiftsAmplificationLimitOnlyForItsVersion(boolean versionMatches) throws Exception {
        try (Fixture f = Fixture.withLargeHandshakeFlight()) {
            byte[] token = f.addressToken(versionMatches ? QuicVersion.V1 : QuicVersion.V2);
            byte[] initial = f.clientHelloInitial(1200, token);
            f.send(initial);
            if (!versionMatches) {
                f.assertCappedFlight(initial.length);
                return;
            }

            int sent = 0;
            while (sent <= 3 * initial.length) {
                byte[] packet = f.receive();
                assertEquals(sent == 0 ? QuicPacket.TYPE_INITIAL : QuicPacket.TYPE_HANDSHAKE, f.packetType(packet));
                sent += packet.length;
            }
        }
    }

    private static final class Fixture implements AutoCloseable {
        final   NetManager        manager  = new NetManager();
        final   DatagramSocket    socket   = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0));
        final   byte[]            original = { 1, 2, 3, 4, 5, 6, 7, 8 };
        final   byte[]            client   = { 11, 12, 13, 14, 15, 16, 17, 18 };
        final   InetSocketAddress address;
        final   NetListen         listener;
        final   boolean           encrypted;
        private long              nextInitialPn;

        private Fixture(boolean encrypted) throws Exception {
            this(encrypted ? QuicTlsTestSupport.serverConfig() : null);
        }

        private Fixture(SslCertConfig certConfig) throws Exception {
            this.encrypted = certConfig != null;
            QuicSoConfig config = new QuicSoConfig().setTicketPolicy(QuicTicketPolicy.REJECT);
            if (certConfig != null) {
                config.setSslConfig(certConfig);
            }
            listener = manager.bind(new InetSocketAddress("127.0.0.1", 0), c -> {
            }, config);
            address = new InetSocketAddress("127.0.0.1", listener.getListenPort());
            socket.setSoTimeout(2000);
        }

        private static Fixture withLargeHandshakeFlight() throws Exception {
            SslCertConfig config = QuicTlsTestSupport.serverConfig();
            // Keep data queued past both the correct allowance and the twice-counted allowance.
            X509Certificate[] chain = new X509Certificate[12];
            Arrays.fill(chain, config.getCertChainDirect()[0]);
            assertTrue(chain.length * chain[0].getEncoded().length > 6 * 1200);
            config.setCertChainDirect(chain);
            return new Fixture(config);
        }

        private byte[] addressToken(QuicVersion version) throws Exception {
            byte[] frame = ((QuicListen) listener).addressTokenFrame(socket.getLocalSocketAddress(), version);
            assertEquals(QuicFrameType.NEW_TOKEN, frame[0]);
            long[] length = QuicVarInt.decode(frame, 1);
            int offset = 1 + (int) length[1];
            assertEquals(frame.length - offset, length[0]);
            return Arrays.copyOfRange(frame, offset, frame.length);
        }

        private byte[] clientHelloInitial(int minimumSize) throws Exception {
            return clientHelloInitial(minimumSize, new byte[0]);
        }

        private byte[] clientHelloInitial(int minimumSize, byte[] token) throws Exception {
            QuicSoConfig config = new QuicSoConfig();
            config.setSslConfig(QuicTlsTestSupport.clientConfig());
            QuicTlsEngine tls = QuicTlsTestSupport.engine(config.getSslConfig(), config, null, true);
            tls.setConnectionIds(client, null);
            byte[] frame = QuicControlFrames.buildCryptoFrame(0, tls.generateClientHello());
            return encryptedInitial(QuicVersion.V1, original, token, frame, minimumSize);
        }

        private byte[] initial(QuicVersion version, byte[] destination, byte[] token, int minimumSize, boolean corrupt) throws Exception {
            byte[] frame = QuicControlFrames.buildCryptoFrame(0, new byte[0]);
            if (!encrypted) {
                return QuicPacket.buildRawLongHeaderPacket(version, QuicPacket.TYPE_INITIAL, destination, client, token, 0, frame);
            }

            byte[] wire = encryptedInitial(version, destination, token, frame, minimumSize);
            if (corrupt) {
                wire[wire.length - 1] ^= 1;
            }
            return wire;
        }

        private byte[] encryptedInitial(QuicVersion version, byte[] destination, byte[] token, byte[] frame, int minimumSize) throws Exception {
            byte[][] keys = QuicCrypto.derivePacketKeys(QuicCrypto.deriveInitialSecrets(destination, version)[0], version);
            return QuicPacket.buildLongHeaderPacket(version, QuicPacket.TYPE_INITIAL, destination, client, token, nextInitialPn++, frame, keys[0], keys[1], keys[2], minimumSize);
        }

        private QuicRetryPacket requestRetry() throws Exception {
            send(initial(QuicVersion.V1, original, new byte[] { 1 }, encrypted ? 1200 : 0, false));
            byte[] wire = receive();
            QuicRetryPacket retry = QuicRetryPacket.decode(wire, 0, wire.length);
            assertNotNull(retry);
            return retry;
        }

        private void send(byte[] wire) throws Exception {
            socket.send(new DatagramPacket(wire, wire.length, address));
        }

        private byte[] receive(int timeoutMillis) throws Exception {
            socket.setSoTimeout(timeoutMillis);
            return receive();
        }

        private byte[] receive() throws Exception {
            DatagramPacket packet = new DatagramPacket(new byte[65535], 65535);
            socket.receive(packet);
            return Arrays.copyOf(packet.getData(), packet.getLength());
        }

        private void assertSilent() throws Exception {
            assertThrows(SocketTimeoutException.class, () -> receive(150));
        }

        private int assertCappedFlight(int receivedBytes) throws Exception {
            byte[] initial = receive();
            assertEquals(QuicPacket.TYPE_INITIAL, packetType(initial));

            int sent = initial.length;
            while (true) {
                byte[] packet;
                try {
                    packet = receive(150);
                } catch (SocketTimeoutException expected) {
                    break;
                }
                assertEquals(QuicPacket.TYPE_HANDSHAKE, packetType(packet));
                sent += packet.length;
                assertTrue(sent <= receivedBytes * 3, "server exceeded address amplification allowance");
            }
            assertTrue(sent > initial.length, "server must begin transmitting the TLS handshake flight");
            return sent;
        }

        private int packetType(byte[] wire) {
            QuicPacket.ParsedPacket packet = QuicPacket.parseLongHeader(wire, 0, wire.length);
            assertNotNull(packet);
            return packet.packetType;
        }

        public void close() throws Exception {
            socket.close();
            manager.shutdown();
        }
    }
}
