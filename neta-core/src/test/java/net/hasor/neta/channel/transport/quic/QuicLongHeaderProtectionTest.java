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
import java.util.stream.Stream;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

public class QuicLongHeaderProtectionTest {
    private static final byte[] CID     = { 1, 2, 3, 4, 5, 6, 7, 8 };
    private static final byte[] PAYLOAD = { QuicFrameType.PING, QuicFrameType.PADDING, QuicFrameType.PADDING };

    static Stream<Arguments> packetCases() {
        return Stream.of(QuicVersion.V1, QuicVersion.V2).flatMap(version -> Stream.of(true, false).flatMap(client -> Stream.of(QuicAsyncChannelHandshake.LEVEL_INITIAL, QuicAsyncChannelHandshake.LEVEL_HANDSHAKE).map(level -> Arguments.of(version, client, level))));
    }

    static Stream<Arguments> reservedCases() {
        return packetCases().flatMap(arguments -> Stream.of(0x04, 0x08).map(bit -> Arguments.of(arguments.get()[0], arguments.get()[1], arguments.get()[2], bit)));
    }

    @ParameterizedTest(name = "{0}, client={1}, level={2}")
    @MethodSource("packetCases")
    public void authenticatedLegalLongHeaderIsAccepted(QuicVersion version, boolean client, int level) throws Exception {
        try (Endpoint endpoint = new Endpoint(version, client, level)) {
            byte[] packet = endpoint.packet(0, false);
            QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(packet, 0, packet.length);
            assertNotNull(parsed);
            assertTrue(endpoint.handshake.decryptLongHeaderPacket(packet, 0, parsed, level));
            assertEquals(7, parsed.packetNumber);
            assertArrayEquals(PAYLOAD, Arrays.copyOf(parsed.payload, PAYLOAD.length));
            assertFalse(endpoint.handshake.isRecoveryStopped());
            endpoint.assertKeysRetained();
        }
    }

    @ParameterizedTest(name = "{0}, client={1}, level={2}, reserved={3}")
    @MethodSource("reservedCases")
    public void authenticatedReservedBitIsProtocolViolation(QuicVersion version, boolean client, int level, int bit) throws Exception {
        try (Endpoint endpoint = new Endpoint(version, client, level)) {
            byte[] packet = endpoint.packet(bit, false);
            QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(packet, 0, packet.length);
            assertNotNull(parsed);
            QuicException failure = assertThrows(QuicException.class, () -> endpoint.handshake.decryptLongHeaderPacket(packet, 0, parsed, level));
            assertEquals(QuicErrorCode.PROTOCOL_VIOLATION, failure.getErrorCode());
        }
    }

    @ParameterizedTest(name = "{0}, client={1}, level={2}, reserved={3}")
    @MethodSource("reservedCases")
    public void forgedReservedBitIsDiscardedWithoutRetiringKeys(QuicVersion version, boolean client, int level, int bit) throws Exception {
        try (Endpoint endpoint = new Endpoint(version, client, level)) {
            byte[] packet = endpoint.packet(bit, true);
            QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(packet, 0, packet.length);
            assertNotNull(parsed);
            assertFalse(endpoint.handshake.decryptLongHeaderPacket(packet, 0, parsed, level));
            assertFalse(endpoint.handshake.isRecoveryStopped());
            assertFalse(endpoint.handshake.isAborted());
            endpoint.assertKeysRetained();

            byte[] valid = endpoint.packet(0, false);
            QuicPacket.ParsedPacket validParsed = QuicPacket.parseLongHeader(valid, 0, valid.length);
            assertNotNull(validParsed);
            assertTrue(endpoint.handshake.decryptLongHeaderPacket(valid, 0, validParsed, level));
            assertEquals(7, validParsed.packetNumber);
        }
    }

    private static class Endpoint implements AutoCloseable {
        private final DatagramChannel           channel;
        private final QuicAsyncChannelHandshake handshake;
        private final QuicVersion               version;
        private final int                       level;
        private final QuicHandshakeState        receiveLevel;
        private final byte[][]                  receiveKeys;
        private final byte[][]                  keySnapshot;

        private Endpoint(QuicVersion version, boolean client, int level) throws Exception {
            this.channel = DatagramChannel.open();
            this.version = version;
            this.level = level;
            this.receiveLevel = level == QuicAsyncChannelHandshake.LEVEL_INITIAL ? QuicHandshakeState.INITIAL : QuicHandshakeState.HANDSHAKE;
            try (DatagramChannel peer = DatagramChannel.open()) {
                var loopback = new InetSocketAddress("127.0.0.1", 0);
                this.channel.bind(loopback);
                peer.bind(loopback);
                this.handshake = handshake(client, version, this.channel, peer);
                try {
                    if (this.receiveLevel == QuicHandshakeState.INITIAL) {
                        this.handshake.deriveInitialKeys(CID);
                    } else {
                        var counterpart = handshake(!client, version, peer, this.channel);
                        try {
                            establishHandshakeKeys(client ? this.handshake : counterpart, client ? counterpart : this.handshake, client ? this.channel : peer, client ? peer : this.channel);
                        } finally {
                            counterpart.stopRecovery();
                        }
                    }
                    this.receiveKeys = this.handshake.getRecvKeys(this.receiveLevel);
                    assertNotNull(this.receiveKeys);
                } catch (Exception | AssertionError failure) {
                    this.handshake.stopRecovery();
                    throw failure;
                }
            } catch (Exception | AssertionError failure) {
                this.channel.close();
                throw failure;
            }
            this.keySnapshot = Arrays.stream(this.receiveKeys).map(key -> key.clone()).toArray(byte[][]::new);
        }

        private static QuicAsyncChannelHandshake handshake(boolean client, QuicVersion version, DatagramChannel local, DatagramChannel peer) throws Exception {
            var config = new QuicSoConfig().setQuicVersion(version);
            config.setSslConfig(client ? QuicTlsTestSupport.clientConfig() : QuicTlsTestSupport.serverConfig());
            var handshake = new QuicAsyncChannelHandshake(client, config, version, local, peer.getLocalAddress(), false);
            handshake.initTlsEngine();
            return handshake;
        }

        private static void establishHandshakeKeys(QuicAsyncChannelHandshake client, QuicAsyncChannelHandshake server, DatagramChannel clientSocket, DatagramChannel serverSocket) throws Exception {
            client.initiateClientHandshake(serverSocket.getLocalAddress());
            byte[] clientFlight = receive(serverSocket);
            var clientHello = QuicPacket.parseLongHeader(clientFlight, 0, clientFlight.length);
            assertNotNull(clientHello);
            server.deriveInitialKeys(clientHello.dcid);
            server.recordReceivedDatagram(clientFlight.length);
            assertTrue(server.decryptLongHeaderPacket(clientFlight, 0, clientHello, QuicAsyncChannelHandshake.LEVEL_INITIAL));
            assertTrue(server.processServerInitial(clientHello, clientSocket.getLocalAddress()));

            byte[] serverFlight = receive(clientSocket);
            var serverHello = QuicPacket.parseLongHeader(serverFlight, 0, serverFlight.length);
            assertNotNull(serverHello);
            assertEquals(QuicPacket.TYPE_INITIAL, serverHello.packetType);
            assertTrue(client.decryptLongHeaderPacket(serverFlight, 0, serverHello, QuicAsyncChannelHandshake.LEVEL_INITIAL));
            assertTrue(client.processClientInitialResponse(serverHello));
        }

        private static byte[] receive(DatagramChannel socket) throws Exception {
            socket.configureBlocking(false);
            var buffer = ByteBuffer.allocate(4096);
            long start = System.nanoTime();
            while (System.nanoTime() - start < TimeUnit.SECONDS.toNanos(2)) {
                if (socket.receive(buffer) != null)
                    return Arrays.copyOf(buffer.array(), buffer.position());
                Thread.sleep(1);
            }
            return fail("No Initial on the loopback socket");
        }

        private byte[] packet(int reservedBit, boolean forgedTag) throws Exception {
            int type = this.level == QuicAsyncChannelHandshake.LEVEL_INITIAL ? QuicPacket.TYPE_INITIAL : QuicPacket.TYPE_HANDSHAKE;
            byte[] packet = QuicPacket.buildLongHeaderPacket(this.version, type, CID, CID, null, 7, PAYLOAD, this.receiveKeys[0], this.receiveKeys[1], this.receiveKeys[2], this.level == QuicAsyncChannelHandshake.LEVEL_INITIAL ? 1200 : 0);
            QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(packet, 0, packet.length);
            assertNotNull(parsed);
            int pnOffset = parsed.headerLength;
            int pnLength = QuicCrypto.removeHeaderProtection(packet, 0, packet.length, pnOffset, this.receiveKeys[2], true);
            int headerLength = pnOffset + pnLength;
            byte[] header = Arrays.copyOf(packet, headerLength);
            byte[] nonce = QuicCrypto.createNonce(this.receiveKeys[1], 7);
            byte[] plaintext = QuicCrypto.aesGcmDecrypt(this.receiveKeys[0], nonce, Arrays.copyOfRange(packet, headerLength, packet.length), header);
            header[0] |= (byte) reservedBit;
            byte[] ciphertext = QuicCrypto.aesGcmEncrypt(this.receiveKeys[0], nonce, plaintext, header);
            System.arraycopy(header, 0, packet, 0, header.length);
            System.arraycopy(ciphertext, 0, packet, header.length, ciphertext.length);
            if (forgedTag) {
                packet[packet.length - 1] ^= 1;
            }
            // Apply HP after tampering so the decoded reserved bit is known even for an invalid tag.
            QuicCrypto.applyHeaderProtection(packet, pnOffset, pnLength, this.receiveKeys[2], true);
            return packet;
        }

        private void assertKeysRetained() {
            assertSame(this.receiveKeys, this.handshake.getRecvKeys(this.receiveLevel));
            for (int i = 0; i < this.receiveKeys.length; i++) {
                assertArrayEquals(this.keySnapshot[i], this.receiveKeys[i]);
            }
        }

        @Override
        public void close() throws Exception {
            try {
                this.handshake.stopRecovery();
            } finally {
                this.channel.close();
            }
        }
    }
}
