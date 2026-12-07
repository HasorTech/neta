/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class QuicCryptoHandshakeTest {
    @Test
    public void serverRejectsLargeOffsetBeforeNarrowingOrAllocation() throws Exception {
        try (Pair pair = new Pair(false)) {
            QuicException failure = assertThrows(QuicException.class, () -> pair.handshake.processServerInitial(packet(1L << 32, new byte[] { 1 }), pair.peer.getLocalAddress()));
            assertEquals(QuicErrorCode.CRYPTO_BUFFER_EXCEEDED, failure.getErrorCode());
        }
    }

    @Test
    public void serverRejectsOffsetLengthOverflow() throws Exception {
        try (Pair pair = new Pair(false)) {
            QuicException failure = assertThrows(QuicException.class, () -> pair.handshake.processServerInitial(packet((1L << 62) - 1, new byte[] { 1 }), pair.peer.getLocalAddress()));
            assertEquals(QuicErrorCode.FRAME_ENCODING_ERROR, failure.getErrorCode());
        }
    }

    @Test
    public void bytesBeyondClientHelloCannotFillEarlierHole() throws Exception {
        try (Pair pair = new Pair(false)) {
            QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true);
            byte[] hello = client.generateClientHello();
            byte[] payload = join(frame(0, hello, 0, 20), frame(21, hello, 21, hello.length - 21), QuicControlFrames.buildCryptoFrame(hello.length, new byte[] { 0 }));
            assertFalse(pair.handshake.processServerInitial(payload(payload), pair.peer.getLocalAddress()));
            assertNull(pair.handshake.getTlsEngine().getServerHelloBytes());
        }
    }

    @Test
    public void clientReassemblesReorderedSplitServerHelloHeader() throws Exception {
        try (Pair pair = new Pair(true)) {
            QuicTlsEngine server = pair.serverForClient();
            byte[] hello = server.getServerHelloBytes();
            assertFalse(pair.handshake.processClientInitialResponse(payload(frame(3, hello, 3, hello.length - 3))));
            assertTrue(pair.handshake.processClientInitialResponse(payload(frame(0, hello, 0, 3))));
            assertArrayEquals(server.getServerHandshakeKeys()[0], pair.handshake.getTlsEngine().getServerHandshakeKeys()[0]);
        }
    }

    @Test
    public void serverReassemblesReorderedClientFinished() throws Exception {
        try (Pair pair = new Pair(false)) {
            QuicTlsEngine client = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true);
            assertTrue(pair.handshake.processServerInitial(packet(0, client.generateClientHello()), pair.peer.getLocalAddress()));
            QuicTlsEngine server = pair.handshake.getTlsEngine();
            assertTrue(client.processServerHello(server.getServerHelloBytes()));
            assertTrue(client.processServerHandshakeMessages(server.getHandshakeBytes()));
            byte[] finished = client.clientHandshakeFlight();
            assertFalse(pair.handshake.processServerHandshake(payload(frame(3, finished, 3, finished.length - 3)), pair.peer.getLocalAddress()));
            assertTrue(pair.handshake.processServerHandshake(payload(frame(0, finished, 0, 3)), pair.peer.getLocalAddress()));
            assertTrue(pair.handshake.isEstablished());
        }
    }

    @Test
    public void bytesBeyondServerFinishedCannotFillEarlierHole() throws Exception {
        try (Pair pair = new Pair(true)) {
            QuicTlsEngine server = pair.serverForClient();
            assertTrue(pair.handshake.processClientInitialResponse(packet(0, server.getServerHelloBytes())));
            byte[] flight = server.getHandshakeBytes();
            byte[] payload = join(frame(0, flight, 0, 8), frame(9, flight, 9, flight.length - 9), QuicControlFrames.buildCryptoFrame(flight.length, new byte[] { 0 }));
            assertFalse(pair.handshake.processClientHandshakeResponse(payload(payload)));
            assertNull(pair.handshake.getTlsEngine().clientHandshakeFlight());
        }
    }

    @Test
    public void duplicateHandshakeFlightResendsAuthenticatedFinished() throws Exception {
        try (Pair pair = new Pair(true)) {
            QuicTlsEngine server = pair.serverForClient();
            assertTrue(pair.handshake.processClientInitialResponse(packet(0, server.getServerHelloBytes())));
            byte[] serverFlight = server.getHandshakeBytes();
            assertTrue(pair.handshake.processClientHandshakeResponse(packet(0, serverFlight)));

            byte[][] handshakeKeys = server.getClientHandshakeKeys();
            byte[] firstFinished = pair.receiveCrypto(QuicPacket.TYPE_HANDSHAKE, handshakeKeys);
            byte[][] clientAppKeys = QuicCrypto.derivePacketKeys(server.getClientAppTrafficSecret(), QuicVersion.V1);
            byte[][] serverAppKeys = QuicCrypto.derivePacketKeys(server.getServerAppTrafficSecret(), QuicVersion.V1);
            pair.assertApplicationKeys(clientAppKeys, serverAppKeys, 0);

            QuicPacket.ParsedPacket retransmission = packet(0, serverFlight);
            retransmission.packetNumber = 1;
            assertTrue(pair.handshake.processClientHandshakeResponse(retransmission));
            byte[] resentFinished = pair.receiveCrypto(QuicPacket.TYPE_HANDSHAKE, handshakeKeys);

            assertArrayEquals(firstFinished, resentFinished);
            server.verifyClientFinished(resentFinished);
            pair.assertApplicationKeys(clientAppKeys, serverAppKeys, 1);
        }
    }

    @Test
    public void acknowledgmentOfEitherFinishedCopyStopsCryptoRetransmission() throws Exception {
        for (int acknowledged = 0; acknowledged <= 1; acknowledged++) {
            try (Pair pair = new Pair(true)) {
                QuicTlsEngine server = pair.serverForClient();
                assertTrue(pair.handshake.processClientInitialResponse(packet(0, server.getServerHelloBytes())));
                byte[] flight = server.getHandshakeBytes();
                byte[][] keys = server.getClientHandshakeKeys();
                for (int pn = 0; pn < 2; pn++) {
                    QuicPacket.ParsedPacket incoming = packet(0, flight);
                    incoming.packetNumber = pn;
                    assertTrue(pair.handshake.processClientHandshakeResponse(incoming));
                    pair.receiveCrypto(QuicPacket.TYPE_HANDSHAKE, keys);
                }
                QuicPacket.ParsedPacket acknowledgedFlight = payload(join(QuicControlFrames.buildAckFrame(acknowledged, 0), QuicControlFrames.buildCryptoFrame(0, flight)));
                acknowledgedFlight.packetNumber = 2;
                assertTrue(pair.handshake.processClientHandshakeResponse(acknowledgedFlight));
                assertNull(pair.handshake.getSentPacketTracker().getProbePayload(QuicAsyncChannelHandshake.LEVEL_HANDSHAKE));
            }
        }
    }

    private static byte[] frame(long offset, byte[] bytes, int start, int length) {
        return QuicControlFrames.buildCryptoFrame(offset, Arrays.copyOfRange(bytes, start, start + length));
    }

    private static byte[] join(byte[]... frames) throws Exception {
        ByteArrayOutputStream result = new ByteArrayOutputStream();
        for (byte[] frame : frames)
            result.write(frame);

        return result.toByteArray();
    }

    private static QuicPacket.ParsedPacket packet(long offset, byte[] bytes) {
        return payload(QuicControlFrames.buildCryptoFrame(offset, bytes));
    }

    private static QuicPacket.ParsedPacket payload(byte[] bytes) {
        QuicPacket.ParsedPacket parsed = new QuicPacket.ParsedPacket();
        parsed.payload = bytes;
        parsed.scid = new byte[8];
        return parsed;
    }

    private static final class Pair implements AutoCloseable {
        private final DatagramChannel           local = DatagramChannel.open();
        private final DatagramChannel           peer  = DatagramChannel.open();
        private final QuicAsyncChannelHandshake handshake;

        private Pair(boolean client) throws Exception {
            peer.bind(new InetSocketAddress("127.0.0.1", 0));
            local.bind(new InetSocketAddress("127.0.0.1", 0));
            QuicSoConfig config = new QuicSoConfig();
            config.setSslConfig(client ? QuicTlsTestSupport.clientConfig() : QuicTlsTestSupport.serverConfig());
            handshake = new QuicAsyncChannelHandshake(client, config, local, peer.getLocalAddress(), false);
            handshake.deriveInitialKeys(new byte[8]);
            handshake.initTlsEngine();
            if (client) {
                handshake.initiateClientHandshake(peer.getLocalAddress());
            }
        }

        private QuicTlsEngine serverForClient() throws Exception {
            byte[] clientInitialSecret = QuicCrypto.deriveInitialSecrets(handshake.getRemoteCid(), QuicVersion.V1)[0];
            byte[][] keys = QuicCrypto.derivePacketKeys(clientInitialSecret, QuicVersion.V1);
            QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
            assertTrue(server.processClientHello(receiveCrypto(QuicPacket.TYPE_INITIAL, keys)));
            return server;
        }

        private byte[] receiveCrypto(int packetType, byte[][] keys) throws Exception {
            peer.configureBlocking(false);
            ByteBuffer datagram = ByteBuffer.allocate(2048);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);

            while (System.nanoTime() < deadline) {
                datagram.clear();
                if (peer.receive(datagram) == null) {
                    Thread.sleep(1);
                    continue;
                }

                byte[] wire = datagram.array();
                QuicPacket.ParsedPacket packet = QuicPacket.parseLongHeader(wire, 0, datagram.position());
                assertNotNull(packet);
                if (packet.packetType != packetType) {
                    continue;
                }

                assertTrue(QuicPacket.decryptLongHeaderPacket(wire, 0, packet, keys[0], keys[1], keys[2], 0));
                long[] crypto = QuicControlFrames.parseCryptoFrame(packet.payload, 0);
                if (crypto != null) {
                    assertEquals(0, crypto[0]);
                    return Arrays.copyOfRange(packet.payload, (int) crypto[1], (int) (crypto[1] + crypto[2]));
                }
            }

            return fail("Did not receive CRYPTO for QUIC packet type " + packetType);
        }

        private void assertApplicationKeys(byte[][] clientKeys, byte[][] serverKeys, long packetNumber) throws Exception {
            byte[] probe = { QuicFrameType.PING, 0, 0, 0 };
            byte[] sent = handshake.build1RttPacket(probe);
            QuicPacket.ParsedPacket received = QuicPacket.decryptShortHeaderPacket(sent, 0, sent.length, handshake.getRemoteCid().length, clientKeys[0], clientKeys[1], clientKeys[2], packetNumber);
            assertNotNull(received);
            assertArrayEquals(probe, received.payload);

            byte[] receivedFromServer = QuicPacket.buildShortHeaderPacket(handshake.getLocalCid(), packetNumber, probe, serverKeys[0], serverKeys[1], serverKeys[2]);
            QuicPacket.ParsedPacket response = handshake.decrypt1RttPacket(receivedFromServer, 0, receivedFromServer.length);
            assertNotNull(response);
            assertArrayEquals(probe, response.payload);
        }

        public void close() throws Exception {
            try {
                local.close();
            } finally {
                peer.close();
            }
        }
    }
}
