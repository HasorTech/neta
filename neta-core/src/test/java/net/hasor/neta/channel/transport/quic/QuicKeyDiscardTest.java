/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.io.IOException;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.nio.channels.MembershipKey;
import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.SoTaskCaptureContext;
import net.hasor.neta.channel.WriteRetryTestHelper;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.frame.QuicAckFrame;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicAckFrames;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import net.hasor.neta.channel.transport.quic.handshake.QuicCryptoReassembler;
import net.hasor.neta.channel.transport.quic.handshake.QuicDeferredHandshakePackets;
import net.hasor.neta.channel.transport.quic.packet.QuicRetryPacket;
import net.hasor.neta.channel.transport.quic.tls.QuicResumptionCache;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsAlertException;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsCredentials;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import static net.hasor.cobble.reflect.FieldUtils.readDeclaredField;
import static net.hasor.neta.channel.transport.quic.QuicHandshakeState.HANDSHAKE;
import static net.hasor.neta.channel.transport.quic.QuicHandshakeState.INITIAL;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(value = 5, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class QuicKeyDiscardTest {
    @ParameterizedTest
    @ValueSource(ints = { 1, 63, 64 })
    public void serverTokenCannotBindPeerCidOrSelectCompatibleVersion(int length) throws Exception {
        try (Endpoint endpoint = new Endpoint(true)) {
            QuicAsyncChannelHandshake client = endpoint.handshake;
            client.initiateClientHandshake(endpoint.peer.getLocalAddress());
            assertNotNull(endpoint.poll(500));
            byte[] destination = client.getRemoteCid().clone();
            QuicPacket.ParsedPacket packet = new QuicPacket.ParsedPacket();
            packet.packetType = QuicPacket.TYPE_INITIAL;
            packet.scid = new byte[] { 1, 2 };
            packet.payload = new byte[] { QuicFrameType.PING };
            for (QuicVersion version : new QuicVersion[] { QuicVersion.V1, QuicVersion.V2 }) {
                packet.version = version.getVersion();
                packet.token = new byte[length];
                assertFalse(client.acceptsClientHandshakePacket(packet));
                assertFalse(client.processClientInitialResponse(packet));
                assertArrayEquals(destination, client.getRemoteCid());
                assertSame(QuicVersion.V1, client.getQuicVersion());
                packet.token = new byte[0];
                assertTrue(client.acceptsClientHandshakePacket(packet));
            }
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,0", "true,0", "false,8", "true,8" })
    public void firstInitialSourceCidStaysBoundAcrossFragments(boolean client, int length) throws Exception {
        try (Endpoint endpoint = new Endpoint(client)) {
            if (client) {
                endpoint.handshake.initiateClientHandshake(endpoint.peer.getLocalAddress());
                assertNotNull(endpoint.poll(500));
            }
            byte[] cid = new byte[length];
            byte[] fragment = QuicControlFrames.buildCryptoFrame(0, new byte[] { (byte) (client ? 2 : 1), 0 });
            byte[] other = new byte[length + 1];
            long number = 0;
            for (byte[] source : new byte[][] { cid, other, cid }) {
                QuicPacket.ParsedPacket packet = new QuicPacket.ParsedPacket();
                packet.scid = source;
                packet.packetNumber = number++;
                packet.payload = fragment;
                endpoint.handshake.recordReceivedDatagram(1200);
                if (client) {
                    endpoint.handshake.processClientInitialResponse(packet);
                } else {
                    endpoint.handshake.processServerInitial(packet, endpoint.peer.getLocalAddress());
                }
                assertArrayEquals(cid, endpoint.handshake.getRemoteCid());
                if (source == other) {
                    assertNull(endpoint.poll(30));
                } else {
                    assertNotNull(endpoint.poll(500));
                }
            }
        }
    }

    @Test
    public void serverBeforeClientHandshakeSendsCloseAtBothLongHeaderLevels() throws Exception {
        try (Endpoint endpoint = new Endpoint(false)) {
            endpoint.serverReceivesClientHello();
            endpoint.handshake.recordReceivedDatagram(1200);
            byte[][] initialKeys = QuicCrypto.derivePacketKeys(QuicCrypto.deriveInitialSecrets(new byte[8], QuicVersion.V1)[1], QuicVersion.V1);
            endpoint.handshake.sendTransportClose(QuicErrorCode.CONNECTION_REFUSED, 0);
            byte[] close = { QuicFrameType.CONNECTION_CLOSE, (byte) QuicErrorCode.CONNECTION_REFUSED, 0, 0 };
            boolean initialClose = false;
            boolean handshakeClose = false;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
            while ((!initialClose || !handshakeClose) && System.nanoTime() < deadline) {
                byte[] wire = endpoint.poll(25);
                if (wire == null) {
                    continue;
                }
                var packet = QuicPacket.parseLongHeader(wire, 0, wire.length);
                boolean initial = packet.packetType == QuicPacket.TYPE_INITIAL;
                assertTrue(initial || packet.packetType == QuicPacket.TYPE_HANDSHAKE);
                var keys = initial ? initialKeys : endpoint.peerTls.getServerHandshakeKeys();
                assertTrue(QuicPacket.decryptLongHeaderPacket(wire, 0, packet, keys[0], keys[1], keys[2], 0));
                if (packet.payload.length == 0 || packet.payload[0] != QuicFrameType.CONNECTION_CLOSE) {
                    continue;
                }
                assertArrayEquals(close, packet.payload);
                if (initial) {
                    assertTrue(wire.length < 1200);
                    initialClose = true;
                } else {
                    handshakeClose = true;
                }
            }
            assertTrue(initialClose, "missing Initial close");
            assertTrue(handshakeClose, "missing Handshake close");
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,41", "false,42", "true,41", "true,42" })
    public void clientCloseUsesAvailableProtectionUntilConfirmation(boolean confirmed, int allowance) throws Exception {
        try (Endpoint endpoint = new Endpoint(true, false, true, new QuicSoConfig().setConnectionIdLength(20))) {
            endpoint.clientReceivesServerHello();
            endpoint.clientReceivesFinished();
            while (endpoint.poll(5) != null) {
            }
            byte[][] handshakeKeys = endpoint.peerTls.getClientHandshakeKeys();
            byte[][] appKeys = QuicCrypto.derivePacketKeys(endpoint.peerTls.getClientAppTrafficSecret(), QuicVersion.V1);
            if (confirmed) {
                assertTrue(endpoint.handshake.processHandshakeDone());
            }
            QuicSentPacketTracker tracker = endpoint.handshake.getSentPacketTracker();
            int charge = (int) tracker.sendAllowance(null) - allowance;
            tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, endpoint.handshake.nextAppPacketNumber(), null, charge, true, true);
            endpoint.handshake.sendTransportClose(QuicErrorCode.CONNECTION_REFUSED, 0);
            byte[] wire = endpoint.poll(500);
            assertNotNull(wire);
            QuicPacket.ParsedPacket packet = QuicPacket.decryptShortHeaderPacket(wire, 0, wire.length, endpoint.handshake.getRemoteCid().length, appKeys[0], appKeys[1], appKeys[2], 0);
            byte[] close = { QuicFrameType.CONNECTION_CLOSE, (byte) QuicErrorCode.CONNECTION_REFUSED, 0, 0 };
            assertNotNull(packet);
            int expectedSize = allowance == 42 ? 42 : 1 + endpoint.handshake.getRemoteCid().length + 1 + close.length + QuicCrypto.GCM_TAG_LENGTH;
            assertEquals(expectedSize, wire.length);
            assertArrayEquals(Arrays.copyOf(close, packet.payload.length), packet.payload);
            if (!confirmed) {
                assertArrayEquals(close, endpoint.readHandshake(handshakeKeys).payload);
            }
            assertNull(endpoint.poll(50));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    public void longHeaderProtectionReservesLastEncryptionForClose(boolean initial) throws Exception {
        long limit = 4;
        try (Endpoint endpoint = new Endpoint(initial, false, true, new QuicSoConfig(), limit)) {
            QuicAsyncChannelHandshake handshake = endpoint.handshake;
            if (initial) {
                handshake.initiateClientHandshake(endpoint.peer.getLocalAddress());
                assertNotNull(endpoint.poll(1000));
            } else {
                endpoint.serverReceivesClientHello();
                handshake.recordReceivedDatagram(1200);
            }
            int level = initial ? QuicSentPacketTracker.INITIAL : QuicSentPacketTracker.HANDSHAKE;
            byte[][] keys = initial ? handshake.getSendKeys(INITIAL) : endpoint.peerTls.getServerHandshakeKeys();
            keys = new byte[][] { keys[0].clone(), keys[1].clone(), keys[2].clone() };
            byte[] ping = { QuicFrameType.PING };
            while (handshake.encryptedHandshakePacketCount(level) < limit - 1) {
                assertTrue(handshake.sendHandshakePacket(level, ping, true));
                assertNotNull(endpoint.poll(1000));
            }
            QuicException failure = assertThrows(QuicException.class, () -> handshake.sendHandshakePacket(level, ping, true));
            assertEquals(QuicErrorCode.AEAD_LIMIT_REACHED, failure.getErrorCode());
            assertEquals(limit - 1, handshake.encryptedHandshakePacketCount(level));
            handshake.sendTransportClose(failure.getErrorCode(), 0);
            byte[] wire = endpoint.poll(1000);
            assertNotNull(wire);
            QuicPacket.ParsedPacket packet = QuicPacket.parseLongHeader(wire, 0, wire.length);
            assertEquals(initial ? QuicPacket.TYPE_INITIAL : QuicPacket.TYPE_HANDSHAKE, packet.packetType);
            assertTrue(QuicPacket.decryptLongHeaderPacket(wire, 0, packet, keys[0], keys[1], keys[2], 0));
            assertEquals(QuicFrameType.CONNECTION_CLOSE, packet.payload[0]);
            assertEquals(QuicErrorCode.AEAD_LIMIT_REACHED, QuicVarInt.decode(packet.payload, 1)[0]);
            assertEquals(limit, handshake.encryptedHandshakePacketCount(level));
        }
    }

    @ParameterizedTest
    @CsvSource({ "true,true", "false,true", "true,false", "false,false" })
    public void applicationFrameTypesAreRejectedInBothHandshakeSpaces(boolean client, boolean initial) throws Exception {
        try (Endpoint endpoint = new Endpoint(client)) {
            if (client) {
                endpoint.clientReceivesServerHello();
            } else {
                endpoint.serverReceivesClientHello();
            }
            // RFC 9000 Table 3 and RFC 9221. Test the decoded frame type before its fields.
            for (int type = 0x04; type <= 0x31; type++) {
                if (type == 0x06 || type == 0x1c) {
                    continue; // CRYPTO and transport CONNECTION_CLOSE are legal at both levels.
                }
                boolean known = type <= 0x1e || type >= 0x30;
                QuicPacket.ParsedPacket packet = new QuicPacket.ParsedPacket();
                packet.payload = new byte[] { (byte) type };
                packet.scid = new byte[8];
                packet.packetNumber = type;
                QuicException error = assertThrows(QuicException.class, () -> {
                    if (client && initial) {
                        endpoint.handshake.processClientInitialResponse(packet);
                    } else if (client) {
                        endpoint.handshake.processClientHandshakeResponse(packet);
                    } else if (initial) {
                        endpoint.handshake.processServerInitial(packet, endpoint.peer.getLocalAddress());
                    } else {
                        endpoint.handshake.processServerHandshake(packet, endpoint.peer.getLocalAddress());
                    }
                });
                assertEquals(known ? QuicErrorCode.PROTOCOL_VIOLATION : QuicErrorCode.FRAME_ENCODING_ERROR, error.getErrorCode());
                assertEquals(type, QuicException.triggeringFrame(error));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    public void exhaustedHandshakeNumberStopsEverySpaceWithoutClose(boolean initial) throws Exception {
        try (Endpoint endpoint = new Endpoint(initial, true, true)) {
            QuicAsyncChannelHandshake handshake = endpoint.handshake;
            if (initial) {
                handshake.initiateClientHandshake(endpoint.peer.getLocalAddress());
                assertNotNull(endpoint.poll(1000));
            } else {
                endpoint.serverReceivesClientHello();
            }
            int level = initial ? QuicAsyncChannelHandshake.LEVEL_INITIAL : QuicAsyncChannelHandshake.LEVEL_HANDSHAKE;
            long next = handshake.peekNextPacketNumber(level);
            handshake.reservePacketNumbers(level, (1L << 62) - 1 - next);
            var transport = (ZeroWriteChannel) endpoint.local;
            int beforeClose = transport.sendAttempts;
            assertThrows(IllegalStateException.class, () -> handshake.sendTransportClose(0, 0));
            assertTrue(handshake.isAborted());
            assertTrue(handshake.isRecoveryStopped());
            assertThrows(IllegalStateException.class, handshake::nextAppPacketNumber);
            handshake.sendTransportClose(0, 0);
            assertEquals(beforeClose, transport.sendAttempts, "exhaustion must prevent all further UDP sends");
        }
    }

    @ParameterizedTest
    @CsvSource({ "true,160,2", "false,160,2", "true,32780,3", "false,32780,3", "true,8388620,4", "false,8388620,4" })
    public void protectedLongHeaderUsesItsOwnAckDistance(boolean initial, int gap, int width) throws Exception {
        try (Endpoint endpoint = new Endpoint(initial)) {
            QuicAsyncChannelHandshake handshake = endpoint.handshake;
            byte[][] keys;
            if (initial) {
                handshake.initiateClientHandshake(endpoint.peer.getLocalAddress());
                byte[] first = endpoint.poll(1000);
                assertNotNull(first);
                QuicPacket.ParsedPacket hello = QuicPacket.parseLongHeader(first, 0, first.length);
                keys = QuicCrypto.derivePacketKeys(QuicCrypto.deriveInitialSecrets(hello.dcid, QuicVersion.V1)[0], QuicVersion.V1);
            } else {
                endpoint.serverReceivesClientHello();
                keys = endpoint.peerTls.getServerHandshakeKeys();
            }
            int level = initial ? QuicSentPacketTracker.INITIAL : QuicSentPacketTracker.HANDSHAKE;
            assertTrue(handshake.getSentPacketTracker().onAckReceived(level, java.util.List.of(new long[] { 0, 0 }), -1).ackedBytes > 0);
            long firstSkipped = handshake.reservePacketNumbers(level, gap);
            handshake.sendTransportClose(0, 0);
            int expectedType = initial ? QuicPacket.TYPE_INITIAL : QuicPacket.TYPE_HANDSHAKE;
            byte[] wire = endpoint.poll(1000, data -> QuicPacket.parseLongHeader(data, 0, data.length).packetType == expectedType);
            assertNotNull(wire);
            QuicPacket.ParsedPacket packet = QuicPacket.parseLongHeader(wire, 0, wire.length);
            assertEquals(initial ? QuicPacket.TYPE_INITIAL : QuicPacket.TYPE_HANDSHAKE, packet.packetType);
            assertTrue(QuicPacket.decryptLongHeaderPacket(wire, 0, packet, keys[0], keys[1], keys[2], 0));
            assertEquals(firstSkipped + gap, packet.packetNumber);
            assertEquals(width, packet.pnLength);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    public void oneRttReceiveOpensOnlyAfterVerifyingPeerFinished(boolean client) throws Exception {
        try (Endpoint endpoint = new Endpoint(client)) {
            if (client) {
                endpoint.clientReceivesServerHello();
            } else {
                endpoint.serverReceivesClientHello();
            }
            byte[] secret = client ? endpoint.peerTls.getServerAppTrafficSecret() : endpoint.peerTls.getClientAppTrafficSecret();
            byte[][] keys = QuicCrypto.derivePacketKeys(secret, QuicVersion.V1);
            byte[] ping = { QuicFrameType.PING };
            byte[] packet = QuicPacket.buildShortHeaderPacket(endpoint.handshake.getLocalCid(), 0, ping, keys[0], keys[1], keys[2]);
            byte[] finished = client ? endpoint.peerTls.getHandshakeBytes() : endpoint.peerTls.clientHandshakeFlight();
            int last = finished.length - 1;

            assertFalse(endpoint.deliverHandshake(QuicControlFrames.buildCryptoFrame(0, Arrays.copyOf(finished, last)), 0));
            assertNull(endpoint.handshake.decrypt1RttPacket(packet, 0, packet.length));
            assertFalse(endpoint.handshake.isEstablished());

            assertTrue(endpoint.deliverHandshake(QuicControlFrames.buildCryptoFrame(last, Arrays.copyOfRange(finished, last, finished.length)), 1));
            assertEquals(!client, endpoint.handshake.isEstablished(), "the client must still wait for HANDSHAKE_DONE");
            QuicPacket.ParsedPacket decrypted = endpoint.handshake.decrypt1RttPacket(packet, 0, packet.length);
            assertNotNull(decrypted);
            assertEquals(0, decrypted.packetNumber);
            assertEquals(QuicFrameType.PING, decrypted.payload[0]);
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,0,50", "true,0,50", "false,31,50", "true,31,50", "false,32,51", "true,32,51", "false,33,50", "true,33,50" })
    public void invalidFinishedStopsHandshakeBeforeOneRtt(boolean client, int verifyLength, int expectedAlert) throws Exception {
        try (Endpoint endpoint = new Endpoint(client)) {
            if (client) {
                endpoint.clientReceivesServerHello();
            } else {
                endpoint.serverReceivesClientHello();
            }
            byte[] valid = client ? endpoint.peerTls.getHandshakeBytes() : endpoint.peerTls.clientHandshakeFlight();
            int header = valid.length - 32 - 4;
            assertEquals(20, valid[header]);
            byte[] changed = Arrays.copyOf(valid, header + 4 + verifyLength);
            changed[header + 3] = (byte) verifyLength;
            if (verifyLength == 32) {
                changed[changed.length - 1] ^= 1;
            }
            QuicTlsAlertException alert = assertThrows(QuicTlsAlertException.class, () -> endpoint.deliverHandshake(QuicControlFrames.buildCryptoFrame(0, changed), 0));
            assertEquals(expectedAlert, QuicTlsAlertException.forHandshakeFailure(alert));
            assertFalse(endpoint.handshake.canUseApplicationData());
            assertFalse(endpoint.handshake.isEstablished());
        }
    }

    @Test
    public void reportedDelayUsesPeerLimitOnlyAfterHandshakeConfirmation() throws Exception {
        try (Endpoint endpoint = new Endpoint(false)) {
            QuicAckFrame ack = QuicAckFrames.decode(new byte[] { 0, 0x60, 0, 0, 0 }, 0, false);
            assertEquals(0, endpoint.handshake.peerAckDelayMicros(ack));
            endpoint.serverReceivesClientHello();
            assertFalse(endpoint.handshake.isEstablished());
            assertEquals(65_536, endpoint.handshake.peerAckDelayMicros(ack));
            assertTrue(endpoint.deliverHandshake(QuicControlFrames.buildCryptoFrame(0, endpoint.peerTls.clientHandshakeFlight()), 0));
            assertTrue(endpoint.handshake.isEstablished());
            assertEquals(25_000, endpoint.handshake.peerAckDelayMicros(ack));
        }
    }

    @Test
    public void earlyShortPacketCreditsOnlyItsKnownHandshakePath() throws Exception {
        SoContextService context = WriteRetryTestHelper.createContextService();
        try (Endpoint endpoint = new Endpoint(false)) {
            endpoint.serverReceivesClientHello();
            QuicSoConfig config = new QuicSoConfig();
            config.setSslConfig(QuicTlsTestSupport.serverConfig());
            try (QuicAsyncServerChannel server = new QuicAsyncServerChannel(context.nextID(), endpoint.local, context, endpoint.local.getLocalAddress(), config)) {
                assertTrue(server.registerHandshake(endpoint.handshake, endpoint.handshake.getLocalCid()));
                long before = endpoint.handshake.receivedHandshakeBytes();
                byte[][] keys = QuicCrypto.derivePacketKeys(endpoint.peerTls.getClientAppTrafficSecret(), QuicVersion.V1);
                byte[] packet = QuicPacket.buildShortHeaderPacket(endpoint.handshake.getLocalCid(), 0, new byte[] { QuicFrameType.PING }, keys[0], keys[1], keys[2]);

                server.onQuicDatagram(null, endpoint.local.getLocalAddress(), endpoint.local.getLocalAddress(), ByteBuffer.wrap(packet));
                assertEquals(before, endpoint.handshake.receivedHandshakeBytes());
                server.onQuicDatagram(null, endpoint.local.getLocalAddress(), endpoint.peer.getLocalAddress(), ByteBuffer.wrap(packet));
                assertEquals(before + packet.length, endpoint.handshake.receivedHandshakeBytes());
                assertNull(endpoint.poll(25), "a known handshake CID must not trigger a stateless reset");
            }
        } finally {
            context.shutdown();
        }
    }

    @Test
    public void pendingRoutePublishedAfterLookupSuppressesResetWrite() throws Exception {
        SoContextService context = WriteRetryTestHelper.createContextService();
        try (Endpoint endpoint = new Endpoint(false)) {
            QuicSoConfig config = new QuicSoConfig();
            config.setSslConfig(QuicTlsTestSupport.serverConfig());
            try (QuicAsyncServerChannel server = new QuicAsyncServerChannel(context.nextID(), endpoint.local, context, endpoint.local.getLocalAddress(), config)) {
                byte[] cid = endpoint.handshake.getLocalCid();
                // Model the route being published between the initial lookup and the reset write.
                assertTrue(server.registerHandshake(endpoint.handshake, cid));
                server.sendStatelessReset(endpoint.local.getLocalAddress(), endpoint.peer.getLocalAddress(), cid, 48);
                assertNull(endpoint.poll(50), "newly published route owns this CID");
            }
        } finally {
            context.shutdown();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 1, 2 })
    public void reusedShortCidReceivesFreshResetToken(int cidLength) throws Exception {
        SoContextService context = WriteRetryTestHelper.createContextService();
        QuicSoConfig config = new QuicSoConfig().setConnectionIdLength(cidLength);
        try (Endpoint first = new Endpoint(false, false, true, config); Endpoint second = new Endpoint(false, false, true, config); QuicAsyncServerChannel listener = new QuicAsyncServerChannel(context.nextID(), first.local, context, first.local.getLocalAddress(), config)) {
            byte[] cid = first.handshake.getLocalCid();
            System.arraycopy(cid, 0, second.handshake.getLocalCid(), 0, cid.length);
            byte[] unused = listener.computeStatelessResetToken(cid);
            assertTrue(listener.registerHandshake(first.handshake, new byte[8]));
            byte[] issued = listener.computeStatelessResetToken(cid);
            assertFalse(Arrays.equals(unused, issued));
            listener.discardHandshake(first.handshake);
            assertArrayEquals(issued, listener.computeStatelessResetToken(cid));
            assertTrue(listener.registerHandshake(second.handshake, new byte[8]));
            assertFalse(Arrays.equals(issued, listener.computeStatelessResetToken(cid)));
        } finally {
            context.shutdown();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20 })
    public void listenerAllocatesDistinctLongCidsAcrossRetiredRoutes(int length) throws Exception {
        SoContextService context = WriteRetryTestHelper.createContextService();
        QuicSoConfig config = new QuicSoConfig().setConnectionIdLength(length);
        try (Endpoint first = new Endpoint(false, false, true, config); Endpoint second = new Endpoint(false, false, true, config); QuicAsyncServerChannel listener = new QuicAsyncServerChannel(context.nextID(), first.local, context, first.local.getLocalAddress(), config)) {
            assertTrue(listener.registerHandshake(first.handshake, new byte[8]));
            byte[] retired = first.handshake.getLocalCid().clone();
            listener.discardHandshake(first.handshake);
            System.arraycopy(retired, 0, second.handshake.getLocalCid(), 0, length);
            assertTrue(listener.registerHandshake(second.handshake, new byte[8]));
            assertFalse(Arrays.equals(retired, second.handshake.getLocalCid()));
        } finally {
            context.shutdown();
        }
    }

    @Test
    public void lastLongCidChangesTokenDomainAndCounterCannotWrap() throws Exception {
        SoContextService context = WriteRetryTestHelper.createContextService();
        QuicSoConfig config = new QuicSoConfig().setConnectionIdLength(16);
        try (Endpoint endpoint = new Endpoint(false, false, true, config); QuicAsyncServerChannel listener = new QuicAsyncServerChannel(context.nextID(), endpoint.local, context, endpoint.local.getLocalAddress(), config)) {
            byte[] last = listener.advanceToLastConnectionId();
            byte[] unused = listener.computeStatelessResetToken(last);
            assertTrue(listener.registerHandshake(endpoint.handshake, new byte[8]));
            assertArrayEquals(last, endpoint.handshake.getLocalCid());
            byte[] issued = listener.computeStatelessResetToken(last);
            assertFalse(Arrays.equals(unused, issued));
            listener.discardHandshake(endpoint.handshake);
            assertArrayEquals(issued, listener.computeStatelessResetToken(last));
            assertThrows(IllegalStateException.class, () -> listener.registerHandshake(endpoint.handshake, new byte[8]));
        } finally {
            context.shutdown();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 8 })
    public void listenerResetRequiresNonemptyCidAndRoomForShorterReply(int cidLength) throws Exception {
        SoContextService context = WriteRetryTestHelper.createContextService();
        try (Endpoint endpoint = new Endpoint(false)) {
            QuicSoConfig config = new QuicSoConfig().setConnectionIdLength(cidLength);
            config.setSslConfig(QuicTlsTestSupport.serverConfig());
            try (QuicAsyncServerChannel listener = new QuicAsyncServerChannel(context.nextID(), endpoint.local, context, endpoint.local.getLocalAddress(), config)) {
                byte[] token = null;
                for (int length : new int[] { 20, 21, 22, 43, 44, 1200 }) {
                    byte[] datagram = new byte[length];
                    datagram[0] = 0x40;
                    listener.onQuicDatagram(null, endpoint.local.getLocalAddress(), endpoint.peer.getLocalAddress(), ByteBuffer.wrap(datagram));
                    byte[] response = endpoint.poll(50);
                    if (cidLength == 0 || length < 22) {
                        assertNull(response);
                    } else {
                        assertNotNull(response);
                        assertEquals(0x40, response[0] & 0xc0);
                        assertTrue(response.length >= 21 && response.length < length);
                        if (length <= 43) {
                            assertEquals(length - 1, response.length);
                        }
                        byte[] suffix = Arrays.copyOfRange(response, response.length - 16, response.length);
                        if (token != null) {
                            assertArrayEquals(token, suffix);
                        }
                        token = suffix;
                    }
                }
            }
        } finally {
            context.shutdown();
        }
    }

    @Test
    public void laterHandshakeBytesCanFundFirstCloseWithoutRetainingKeys() throws Exception {
        try (Endpoint endpoint = new Endpoint(false)) {
            endpoint.handshake.recordReceivedDatagram(1);
            endpoint.handshake.sendTransportClose(QuicErrorCode.CONNECTION_REFUSED, 0);
            assertNull(endpoint.poll(50));
            assertNull(endpoint.handshake.getSendKeys(INITIAL));
            var terminal = endpoint.handshake.terminalRoute();
            assertNotNull(terminal);
            terminal.response.reply(endpoint.local, endpoint.peer.getLocalAddress(), 1200);
            byte[] wire = endpoint.poll(500);
            assertNotNull(wire);
            byte[][] keys = QuicCrypto.derivePacketKeys(QuicCrypto.deriveInitialSecrets(new byte[8], QuicVersion.V1)[1], QuicVersion.V1);
            QuicPacket.ParsedPacket initial = QuicPacket.parseLongHeader(wire, 0, wire.length);
            assertTrue(QuicPacket.decryptLongHeaderPacket(wire, 0, initial, keys[0], keys[1], keys[2], 0));
            assertArrayEquals(new byte[] { QuicFrameType.CONNECTION_CLOSE, (byte) QuicErrorCode.CONNECTION_REFUSED, 0, 0 }, initial.payload);
        }
    }

    @Test
    @Timeout(12)
    public void terminalHandshakeRoutesReserveBothAliasesUntilExpiryAndBoundOwners() throws Exception {
        SoTaskCaptureContext context = new SoTaskCaptureContext();
        try (Endpoint first = new Endpoint(false); Endpoint second = new Endpoint(false); Endpoint next = new Endpoint(false); QuicAsyncServerChannel listener = new QuicAsyncServerChannel(context.nextID(), first.local, context, first.local.getLocalAddress(), new QuicSoConfig(), 1)) {
            byte[] original = { 1, 2, 3 };
            assertTrue(listener.registerHandshake(first.handshake, original));
            first.handshake.recordReceivedDatagram(1200);
            first.handshake.sendTransportClose(QuicErrorCode.CONNECTION_REFUSED, 0);
            listener.discardHandshake(first.handshake);
            var expiry = context.nextSubmission();
            assertNotNull(expiry);
            assertFalse(listener.registerHandshake(second.handshake, original));
            assertFalse(listener.registerHandshake(second.handshake, first.handshake.getLocalCid()));
            assertTrue(listener.registerHandshake(second.handshake, second.handshake.getLocalCid()));
            assertThrows(QuicException.class, () -> second.handshake.checkPeerClose(new byte[] { QuicFrameType.CONNECTION_CLOSE, 0, 0, 0 }));
            listener.discardHandshake(second.handshake);
            assertFalse(listener.registerHandshake(next.handshake, new byte[] { 5 }));
            expiry.get(6, TimeUnit.SECONDS);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
            while (!listener.registerHandshake(next.handshake, original)) {
                assertTrue(System.nanoTime() < deadline, "expired CID should be reusable");
                Thread.sleep(1);
            }
            assertNull(first.handshake.getSendKeys(INITIAL));
        } finally {
            context.shutdown();
        }
    }

    @Test
    public void listenerShutdownCancelsHandshakeTerminalExpiry() throws Exception {
        SoTaskCaptureContext context = new SoTaskCaptureContext();
        try (Endpoint endpoint = new Endpoint(false)) {
            var listener = new QuicAsyncServerChannel(context.nextID(), endpoint.local, context, endpoint.local.getLocalAddress(), new QuicSoConfig(), 1);
            try (listener) {
                assertTrue(listener.registerHandshake(endpoint.handshake, new byte[] { 0 }));
                assertThrows(QuicException.class, () -> endpoint.handshake.checkPeerClose(new byte[] { QuicFrameType.CONNECTION_CLOSE, 0, 0, 0 }));
                listener.discardHandshake(endpoint.handshake);
                var expiry = context.nextSubmission();
                assertNotNull(expiry);
                listener.close();
                assertTrue(expiry.isCancelled());
            }
        } finally {
            context.shutdown();
        }
    }

    @Test
    public void listenerCountsOwnersAndKeepsCollidingAliasesWithTheirOriginalHandshake() throws Exception {
        SoContextService context = WriteRetryTestHelper.createContextService();
        try (Endpoint first = new Endpoint(false); Endpoint second = new Endpoint(false); Endpoint third = new Endpoint(false)) {
            first.serverReceivesClientHello();
            second.serverReceivesClientHello();
            QuicSoConfig settings = new QuicSoConfig();
            try (QuicAsyncServerChannel server = new QuicAsyncServerChannel(context.nextID(), first.local, context, first.local.getLocalAddress(), settings, 2)) {
                byte[] original = { 1, 2, 3, 4 };
                assertTrue(server.registerHandshake(first.handshake, original));
                assertFalse(server.registerHandshake(second.handshake, original));
                assertFalse(server.registerHandshake(second.handshake, first.handshake.getLocalCid()));
                assertTrue(server.registerHandshake(second.handshake, second.handshake.getLocalCid()));
                assertFalse(server.registerHandshake(third.handshake, new byte[] { 5 }));
            }
            for (Endpoint owner : new Endpoint[] { first, second }) {
                assertTrue(owner.handshake.isRecoveryStopped());
                assertNull(owner.handshake.getSendKeys(INITIAL));
                assertNull(owner.handshake.getSendKeys(HANDSHAKE));
            }
            assertFalse(third.handshake.isRecoveryStopped());
        } finally {
            context.shutdown();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    public void completedInitialAcceptsOnlyPreviouslyReceivedCrypto(boolean client) throws Exception {
        try (Endpoint endpoint = new Endpoint(client)) {
            if (client) {
                endpoint.clientReceivesServerHello();
            } else {
                endpoint.serverReceivesClientHello();
            }
            byte[] helloType = { (byte) (client ? 2 : 1) };
            QuicPacket.ParsedPacket duplicate = endpoint.parseAndDecrypt(endpoint.initialPacket(1, QuicControlFrames.buildCryptoFrame(0, helloType)), QuicAsyncChannelHandshake.LEVEL_INITIAL);
            QuicPacket.ParsedPacket extra = endpoint.parseAndDecrypt(endpoint.initialPacket(2, QuicControlFrames.buildCryptoFrame(QuicCryptoReassembler.DEFAULT_LIMIT, helloType)), QuicAsyncChannelHandshake.LEVEL_INITIAL);
            QuicException invalid;
            if (client) {
                endpoint.handshake.processClientInitialResponse(duplicate);
                invalid = assertThrows(QuicException.class, () -> endpoint.handshake.processClientInitialResponse(extra));
            } else {
                endpoint.handshake.processServerInitial(duplicate, endpoint.peer.getLocalAddress());
                invalid = assertThrows(QuicException.class, () -> endpoint.handshake.processServerInitial(extra, endpoint.peer.getLocalAddress()));
            }
            assertEquals(QuicErrorCode.PROTOCOL_VIOLATION, invalid.getErrorCode());
        }
    }

    @Test
    public void derivingHandshakeKeysDoesNotDiscardInitialKeys() throws Exception {
        try (Endpoint endpoint = new Endpoint(true)) {
            endpoint.clientReceivesServerHello();
            assertNotNull(endpoint.handshake.getSendKeys(HANDSHAKE));
            assertNotNull(endpoint.handshake.getRecvKeys(HANDSHAKE));
            assertNotNull(endpoint.handshake.getSendKeys(INITIAL));
            byte[] late = endpoint.initialPacket(1, new byte[] { QuicFrameType.PING });
            assertTrue(endpoint.decrypt(late, QuicAsyncChannelHandshake.LEVEL_INITIAL));
        }
    }

    @Test
    public void clientFirstFinishedDiscardsInitialKeysAndRejectsOldPackets() throws Exception {
        try (Endpoint endpoint = new Endpoint(true)) {
            endpoint.clientReceivesServerHello();
            byte[][] write = endpoint.handshake.getSendKeys(INITIAL);
            byte[][] read = endpoint.handshake.getRecvKeys(INITIAL);
            byte[] late = endpoint.initialPacket(1, new byte[] { QuicFrameType.PING });
            long window = endpoint.handshake.getSentPacketTracker().getCongestionControl().getCwnd();

            endpoint.clientReceivesFinished();
            endpoint.readHandshake(endpoint.peerTls.getClientHandshakeKeys());

            assertDiscarded(endpoint.handshake.getSendKeys(INITIAL), write);
            assertDiscarded(endpoint.handshake.getRecvKeys(INITIAL), read);
            assertFalse(endpoint.decrypt(late, QuicAsyncChannelHandshake.LEVEL_INITIAL));
            assertEquals(window, endpoint.handshake.getSentPacketTracker().getCongestionControl().getCwnd());
            assertEquals(1, endpoint.handshake.getSentPacketTracker().getUnackedCount(), "only the client's Handshake packet remains after retiring Initial");
            assertNotNull(endpoint.handshake.getSendKeys(HANDSHAKE));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    public void initialPrefixAcknowledgedBeforeHelloIsComplete(boolean client) throws Exception {
        try (Endpoint endpoint = new Endpoint(client)) {
            if (client) {
                endpoint.handshake.initiateClientHandshake(endpoint.peer.getLocalAddress());
                assertNotNull(endpoint.poll(500));
            }
            byte[] prefix = QuicControlFrames.buildCryptoFrame(0, new byte[] { (byte) (client ? 2 : 1), 0 });
            byte[] wire = endpoint.initialPacket(4, prefix);
            endpoint.handshake.recordReceivedDatagram(wire.length);
            QuicPacket.ParsedPacket parsed = endpoint.parseAndDecrypt(wire, QuicAsyncChannelHandshake.LEVEL_INITIAL);
            QuicSentPacketTracker recovery = endpoint.handshake.getSentPacketTracker();
            long inFlight = recovery.getBytesInFlight();
            if (!client) {
                inFlight = recovery.getCongestionControl().getCwnd();
                recovery.onPacketSent(QuicSentPacketTracker.HANDSHAKE, 0, null, (int) inFlight, true, true);
            }
            parsed.receivedAt = System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(40);
            assertFalse(client ? endpoint.handshake.processClientInitialResponse(parsed) : endpoint.handshake.processServerInitial(parsed, endpoint.peer.getLocalAddress()));
            byte[] reply = endpoint.poll(500);
            assertNotNull(reply);
            QuicPacket.ParsedPacket packet = QuicPacket.parseLongHeader(reply, 0, reply.length);
            assertEquals(QuicPacket.TYPE_INITIAL, packet.packetType);
            byte[][] write = endpoint.handshake.getSendKeys(INITIAL);
            assertTrue(QuicPacket.decryptLongHeaderPacket(reply, 0, packet, write[0], write[1], write[2], 0));
            assertEquals(QuicFrameType.ACK, packet.payload[0]);
            QuicAckFrame ack = QuicAckFrames.decode(packet.payload, 1, false);
            assertArrayEquals(new long[] { 4, 4 }, ack.getRanges().get(0));
            assertTrue(ack.delayMicros(3) >= 40_000);
            if (client) {
                assertEquals(1200, reply.length);
                assertEquals(inFlight + reply.length, recovery.getBytesInFlight());
            } else {
                assertEquals(ack.getEnd(), packet.payload.length);
                assertEquals(inFlight, recovery.getBytesInFlight());
            }
        }
    }

    @ParameterizedTest
    @CsvSource({ "true,true", "false,true", "true,false", "false,false" })
    public void blockedLongHeaderAckIncludesLaterPadding(boolean client, boolean initial) throws Exception {
        try (Endpoint endpoint = new Endpoint(client, true, true)) {
            if (client) {
                endpoint.clientReceivesServerHello();
            } else {
                endpoint.serverReceivesClientHello();
            }
            int level = initial ? QuicAsyncChannelHandshake.LEVEL_INITIAL : QuicAsyncChannelHandshake.LEVEL_HANDSHAKE;
            ZeroWriteChannel socket = (ZeroWriteChannel) endpoint.local;
            socket.blocked = true;
            for (int pn = 4; pn <= 5; pn++) {
                byte[] frame = { (byte) (pn == 4 ? QuicFrameType.PING : QuicFrameType.PADDING) };
                if (initial) {
                    byte[] wire = endpoint.initialPacket(pn, frame);
                    endpoint.handshake.recordReceivedDatagram(wire.length);
                    QuicPacket.ParsedPacket parsed = endpoint.parseAndDecrypt(wire, level);
                    if (client) {
                        endpoint.handshake.processClientInitialResponse(parsed);
                    } else {
                        endpoint.handshake.processServerInitial(parsed, endpoint.peer.getLocalAddress());
                    }
                } else {
                    endpoint.deliverHandshake(frame, pn);
                }
            }
            assertTrue(socket.zeroWrites > 0);
            TimeUnit.MILLISECONDS.sleep(35);
            socket.blocked = false;
            assertTrue(endpoint.handshake.flushHandshakeOutput());
            byte[] reply = endpoint.poll(500);
            assertNotNull(reply);
            QuicPacket.ParsedPacket packet = QuicPacket.parseLongHeader(reply, 0, reply.length);
            assertEquals(initial ? QuicPacket.TYPE_INITIAL : QuicPacket.TYPE_HANDSHAKE, packet.packetType);
            byte[][] writeKeys = endpoint.handshake.getSendKeys(initial ? INITIAL : HANDSHAKE);
            assertTrue(QuicPacket.decryptLongHeaderPacket(reply, 0, packet, writeKeys[0], writeKeys[1], writeKeys[2], 0));
            assertEquals(QuicFrameType.ACK, packet.payload[0]);
            QuicAckFrame ack = QuicAckFrames.decode(packet.payload, 1, false);
            assertArrayEquals(new long[] { 4, 5 }, ack.getRanges().get(0));
            assertTrue(ack.delayMicros(3) >= 35_000);
            assertFalse(endpoint.handshake.flushHandshakeOutput());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    public void laterInitialAfterHelloAdvancesPacketNumberWindow(boolean client) throws Exception {
        try (Endpoint endpoint = new Endpoint(client)) {
            if (client) {
                endpoint.clientReceivesServerHello();
            } else {
                endpoint.serverReceivesClientHello();
            }
            byte[][] keys = endpoint.handshake.getRecvKeys(INITIAL);
            for (long pn : new long[] { 255, 256 }) {
                byte[] wire = QuicPacket.buildLongHeaderPacket(QuicVersion.V1, QuicPacket.TYPE_INITIAL, endpoint.handshake.getLocalCid(), new byte[8], null, pn, pn == 255 ? 2 : 1, new byte[] { QuicFrameType.PING }, keys[0], keys[1], keys[2], 1200);
                endpoint.handshake.recordReceivedDatagram(wire.length);
                QuicPacket.ParsedPacket parsed = endpoint.parseAndDecrypt(wire, QuicAsyncChannelHandshake.LEVEL_INITIAL);
                assertEquals(pn, parsed.packetNumber);
                if (client) {
                    endpoint.handshake.processClientInitialResponse(parsed);
                } else {
                    endpoint.handshake.processServerInitial(parsed, endpoint.peer.getLocalAddress());
                }
            }
            assertEquals(256, endpoint.handshake.getMaxInitialPacketNumber());
        }
    }

    @Test
    public void clientFirstAckOnlyHandshakeDiscardsInitialBeforeFinished() throws Exception {
        try (Endpoint endpoint = new Endpoint(true)) {
            endpoint.clientReceivesServerHello();
            byte[][] initial = endpoint.handshake.getSendKeys(INITIAL);
            byte[] partial = QuicControlFrames.buildCryptoFrame(0, Arrays.copyOf(endpoint.peerTls.getHandshakeBytes(), 2));
            assertFalse(endpoint.deliverHandshake(partial, 0));
            assertNull(endpoint.handshake.getTlsEngine().clientHandshakeFlight());

            // No recovery worker is running. Receipt itself must produce the ACK.
            QuicPacket.ParsedPacket sent = endpoint.readHandshake(endpoint.peerTls.getClientHandshakeKeys());
            assertEquals(QuicFrameType.ACK, sent.payload[0]);
            assertDiscarded(endpoint.handshake.getSendKeys(INITIAL), initial);
            assertNull(endpoint.handshake.getRecvKeys(INITIAL));
            assertEquals(0, endpoint.handshake.getSentPacketTracker().getBytesInFlight());
        }
    }

    @Test
    public void serverAcknowledgesPartialFinishedWithoutWaitingForRecovery() throws Exception {
        try (Endpoint endpoint = new Endpoint(false)) {
            endpoint.serverReceivesClientHello();
            byte[] prefix = QuicControlFrames.buildCryptoFrame(0, new byte[] { 20, 0 });
            assertFalse(endpoint.deliverHandshake(prefix, 0, System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(40)));
            QuicPacket.ParsedPacket sent = endpoint.readHandshake(endpoint.peerTls.getServerHandshakeKeys());
            assertEquals(QuicFrameType.ACK, sent.payload[0]);
            QuicAckFrame ack = QuicAckFrames.decode(sent.payload, 1, false);
            assertArrayEquals(new long[] { 0, 0 }, ack.getRanges().get(0));
            assertTrue(ack.delayMicros(3) >= 40_000);
            assertFalse(endpoint.handshake.isEstablished());
        }
    }

    @Test
    public void clientCongestionBlockedCryptoPreservesInitialUntilActualSend() throws Exception {
        try (Endpoint endpoint = new Endpoint(true)) {
            endpoint.clientReceivesServerHello();
            QuicSentPacketTracker tracker = endpoint.handshake.getSentPacketTracker();
            long remaining = tracker.getCongestionControl().getCwnd() - tracker.getBytesInFlight();
            tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, 0, null, (int) remaining, true, true);
            byte[][] before = endpoint.handshake.getSendKeys(INITIAL);

            assertFalse(endpoint.handshake.sendHandshakePacket(QuicAsyncChannelHandshake.LEVEL_HANDSHAKE, QuicControlFrames.buildCryptoFrame(0, new byte[] { 20 })));

            assertSame(before, endpoint.handshake.getSendKeys(INITIAL));
            assertNotNull(endpoint.handshake.getRecvKeys(INITIAL));
            assertNull(endpoint.poll(25));
        }
    }

    @ParameterizedTest
    @CsvSource({ "true,1199", "true,1200", "false,0" })
    public void onlyPaddedInitialCloseRequiresWindow(boolean client, int allowance) throws Exception {
        try (Endpoint endpoint = new Endpoint(client)) {
            if (client) {
                endpoint.handshake.initiateClientHandshake(endpoint.peer.getLocalAddress());
                assertNotNull(endpoint.poll(500));
            } else {
                endpoint.serverReceivesClientHello();
                endpoint.handshake.recordReceivedDatagram(1200);
            }
            QuicSentPacketTracker tracker = endpoint.handshake.getSentPacketTracker();
            tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, 0, null, (int) tracker.sendAllowance(null) - allowance, true, true);
            byte[][] keys = endpoint.handshake.getSendKeys(INITIAL);
            byte[][] initialKeys = { keys[0].clone(), keys[1].clone(), keys[2].clone() };
            endpoint.handshake.sendTransportClose(QuicErrorCode.CONNECTION_REFUSED, 0);
            assertTrue(endpoint.handshake.isRecoveryStopped());
            if (client && allowance < 1200) {
                assertNull(endpoint.poll(50));
                return;
            }
            if (!client) {
                assertNotNull(endpoint.readHandshake(endpoint.peerTls.getServerHandshakeKeys()));
            }
            byte[] wire = endpoint.poll(500);
            assertNotNull(wire);
            assertEquals(client, wire.length == 1200);
            QuicPacket.ParsedPacket packet = QuicPacket.parseLongHeader(wire, 0, wire.length);
            assertTrue(QuicPacket.decryptLongHeaderPacket(wire, 0, packet, initialKeys[0], initialKeys[1], initialKeys[2], 0));
            assertEquals(QuicFrameType.CONNECTION_CLOSE, packet.payload[0]);
            assertEquals(client, packet.payload.length > 4);
            for (int i = 4; i < packet.payload.length; i++) {
                assertEquals(QuicFrameType.PADDING, packet.payload[i]);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    public void initialAckPacingDependsOnPadding(boolean client) throws Exception {
        try (Endpoint endpoint = new Endpoint(client)) {
            if (client) {
                endpoint.clientReceivesServerHello();
            } else {
                endpoint.serverReceivesClientHello();
            }
            QuicSentPacketTracker tracker = endpoint.handshake.getSentPacketTracker();
            byte[] ping = endpoint.initialPacket(1, new byte[] { QuicFrameType.PING });
            QuicPacket.ParsedPacket parsed = endpoint.parseAndDecrypt(ping, QuicAsyncChannelHandshake.LEVEL_INITIAL);
            endpoint.handshake.recordReceivedDatagram(ping.length);
            // Charge in-flight padding without adding any ack-eliciting packets.
            for (int pn = 0; pn < 20; pn++) {
                tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, pn, null, 1200, false, true);
            }
            tracker.discardSpace(QuicSentPacketTracker.APPLICATION);
            assertTrue(tracker.pacingDelayNanos(1200, null) > 0);
            if (client) {
                endpoint.handshake.processClientInitialResponse(parsed);
                assertNull(endpoint.poll(5));
                TimeUnit.NANOSECONDS.sleep(tracker.pacingDelayNanos(1200, null));
                assertTrue(endpoint.handshake.flushHandshakeOutput());
            } else {
                endpoint.handshake.processServerInitial(parsed, endpoint.peer.getLocalAddress());
            }
            byte[] ack = endpoint.poll(100);
            assertNotNull(ack);
            assertEquals(client, ack.length >= 1200);
            byte[][] sendKeys = endpoint.handshake.getSendKeys(INITIAL);
            QuicPacket.ParsedPacket packet = QuicPacket.parseLongHeader(ack, 0, ack.length);
            assertTrue(QuicPacket.decryptLongHeaderPacket(ack, 0, packet, sendKeys[0], sendKeys[1], sendKeys[2], 0));
            assertEquals(QuicFrameType.ACK, packet.payload[0]);
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,false", "true,false", "false,true", "true,true" })
    public void handshakeWindowAdmissionUsesProtectedPacketSize(boolean fits, boolean withAck) throws Exception {
        try (Endpoint endpoint = new Endpoint(true)) {
            endpoint.clientReceivesServerHello();
            int level = QuicAsyncChannelHandshake.LEVEL_HANDSHAKE;
            byte[] crypto = QuicControlFrames.buildCryptoFrame(0, new byte[] { 20 });
            int packetSize = endpoint.handshake.protectedHandshakeSize(level, crypto.length, 0);
            QuicSentPacketTracker tracker = endpoint.handshake.getSentPacketTracker();
            int allowance = packetSize - (fits ? 0 : 1);
            tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, 0, null, (int) tracker.sendAllowance(null) - allowance, true, true);
            byte[] ack = { QuicFrameType.ACK, 0, 0, 0, 0 };
            if (withAck) {
                byte[] ping = endpoint.handshakePacket(0, new byte[] { QuicFrameType.PING });
                endpoint.handshake.receiveHandshakeFrames(endpoint.parseAndDecrypt(ping, level), level);
            }
            TimeUnit.NANOSECONDS.sleep(tracker.pacingDelayNanos(packetSize + ack.length, null));

            long before = endpoint.handshake.encryptedHandshakePacketCount(level);
            assertEquals(fits, endpoint.handshake.sendHandshakePacket(level, crypto));
            assertEquals(before + (fits ? 1 : 0), endpoint.handshake.encryptedHandshakePacketCount(level));
            if (fits) {
                byte[][] keys = endpoint.peerTls.getClientHandshakeKeys();
                QuicPacket.ParsedPacket packet = endpoint.readHandshake(keys);
                assertEquals(0, packet.packetNumber);
                assertArrayEquals(crypto, packet.payload);
                if (withAck) {
                    assertTrue(endpoint.handshake.flushHandshakeOutput());
                    QuicPacket.ParsedPacket standaloneAck = endpoint.readHandshake(keys);
                    assertEquals(1, standaloneAck.packetNumber);
                    assertEquals(QuicFrameType.ACK, standaloneAck.payload[0]);
                    assertArrayEquals(new long[] { 0, 0 }, QuicAckFrames.decode(standaloneAck.payload, 1, false).getRanges().get(0));
                }
            } else {
                assertNull(endpoint.poll(5));
            }
        }
    }

    @Test
    public void paddedInitialAckDoesNotPostponeSmallerHandshakePacket() throws Exception {
        try (Endpoint endpoint = new Endpoint(true)) {
            endpoint.clientReceivesServerHello();
            QuicSentPacketTracker tracker = endpoint.handshake.getSentPacketTracker();
            for (int pn = 0; pn < 20; pn++) {
                tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, pn, null, 1200, false, true);
            }
            tracker.discardSpace(QuicSentPacketTracker.APPLICATION);

            endpoint.handshake.enqueueHandshake(QuicAsyncChannelHandshake.LEVEL_HANDSHAKE, QuicControlFrames.buildCryptoFrame(0, new byte[] { 20 }));

            byte[] ping = endpoint.initialPacket(1, new byte[] { QuicFrameType.PING });
            endpoint.handshake.processClientInitialResponse(endpoint.parseAndDecrypt(ping, QuicAsyncChannelHandshake.LEVEL_INITIAL));
            long scheduled = endpoint.handshake.handshakePacingDelayNanos();
            assertTrue(scheduled > 0, "both packets wait for credit");
            assertTrue(scheduled < tracker.pacingDelayNanos(1200, null), "the smaller Handshake packet can send before the padded Initial ACK");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void firstHandshakeDoneRequiresRoomForItsPadding(boolean fits) throws Exception {
        try (Endpoint endpoint = new Endpoint(false)) {
            endpoint.serverReceivesClientHello();
            QuicSentPacketTracker tracker = endpoint.handshake.getSentPacketTracker();
            // Finished will retire the handshake spaces; only the application charge survives.
            tracker.discardSpace(QuicSentPacketTracker.INITIAL);
            tracker.discardSpace(QuicSentPacketTracker.HANDSHAKE);
            int size = 22 + endpoint.handshake.getLocalCid().length;
            int allowance = fits ? size : size - 1;
            long prior = endpoint.handshake.nextAppPacketNumber();
            int charged = (int) tracker.sendAllowance(null) - allowance;
            tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, prior, null, charged, true, true);
            TimeUnit.NANOSECONDS.sleep(tracker.pacingDelayNanos(size, null));
            assertTrue(endpoint.deliverHandshake(QuicControlFrames.buildCryptoFrame(0, endpoint.peerTls.clientHandshakeFlight()), 0));
            byte[] wire = endpoint.poll(fits ? 500 : 25);
            if (fits) {
                assertNotNull(wire);
                assertEquals(size, wire.length);
                assertEquals(prior + 1, endpoint.handshake.getLastSndAppPacketNumber());
                assertEquals(charged + size, tracker.getBytesInFlight());
            } else {
                assertNull(wire);
                assertEquals(prior, endpoint.handshake.getLastSndAppPacketNumber());
                assertEquals(charged, tracker.getBytesInFlight());
            }
        }
    }

    @Test
    public void handshakeDoneWaitsForPacingCreditBeforeAllocatingPacketNumber() throws Throwable {
        SoContextService context = WriteRetryTestHelper.createContextService();
        try (Endpoint endpoint = new Endpoint(false)) {
            endpoint.serverReceivesClientHello();
            QuicSentPacketTracker tracker = endpoint.handshake.getSentPacketTracker();
            // Charge the last Handshake flight. Discarding its number space frees the window,
            // while the path still owes pacing credit for the sent datagrams.
            int packetSize = 1200;
            for (int i = 0; i < 20; i++) {
                tracker.onPacketSent(QuicSentPacketTracker.HANDSHAKE, 100 + i, null, packetSize, true, true);
            }
            assertTrue(tracker.pacingDelayNanos(64, null) > 0);
            long previous = endpoint.handshake.getLastSndAppPacketNumber();
            assertTrue(endpoint.deliverHandshake(QuicControlFrames.buildCryptoFrame(0, endpoint.peerTls.clientHandshakeFlight()), 0));
            assertTrue(endpoint.handshake.isEstablished());
            assertEquals(previous, endpoint.handshake.getLastSndAppPacketNumber());
            assertEquals(0, tracker.getBytesInFlight());
            assertEquals(previous + 1, receivePromotedHandshakeDone(context, endpoint, -1));
        } finally {
            context.shutdown();
        }
    }

    @Test
    public void zeroWriteHandshakeDoneIsSentByPromotedConnection() throws Throwable {
        SoContextService context = WriteRetryTestHelper.createContextService();
        try (Endpoint endpoint = new Endpoint(false, true, true)) {
            endpoint.serverReceivesClientHello();
            ZeroWriteChannel udp = (ZeroWriteChannel) endpoint.local;
            udp.blocked = true;
            assertTrue(endpoint.deliverHandshake(QuicControlFrames.buildCryptoFrame(0, endpoint.peerTls.clientHandshakeFlight()), 0));
            assertEquals(1, udp.zeroWrites);
            assertNull(endpoint.poll(25, wire -> !QuicPacket.isLongHeader(wire)));
            assertEquals(0, endpoint.handshake.getSentPacketTracker().getBytesInFlight());
            long unsent = endpoint.handshake.getLastSndAppPacketNumber();
            udp.blocked = false;
            assertTrue(receivePromotedHandshakeDone(context, endpoint, unsent) > unsent);
        } finally {
            context.shutdown();
        }
    }

    private long receivePromotedHandshakeDone(SoContextService context, Endpoint endpoint, long skippedNumber) throws Throwable {
        QuicSoConfig config = new QuicSoConfig();
        config.setSslConfig(QuicTlsTestSupport.serverConfig());
        QuicInitConfigData init = endpoint.handshake.buildInitConfigData(endpoint.local.getLocalAddress(), endpoint.peer.getLocalAddress());
        QuicListen listen = new QuicListen(context.nextID(), (InetSocketAddress) endpoint.local.getLocalAddress(), null, channel -> {
        }, context, config);
        try (QuicChannelAsync connection = new QuicChannelAsync(init, endpoint.local, config, context, channel -> {
        }, listen, endpoint.handshake)) {
            new QuicChannel(connection);
            connection.startRecovery();
            byte[] wire = endpoint.poll(1500, data -> (data[0] & 0x80) == 0);
            assertNotNull(wire, "the promoted connection must send HANDSHAKE_DONE without additional input");
            byte[][] keys = QuicCrypto.derivePacketKeys(endpoint.peerTls.getServerAppTrafficSecret(), QuicVersion.V1);
            QuicPacket.ParsedPacket packet = QuicPacket.decryptShortHeaderPacket(wire, 0, wire.length, endpoint.handshake.getRemoteCid().length, keys[0], keys[1], keys[2], 0);
            assertNotNull(packet);
            assertEquals(QuicFrameType.HANDSHAKE_DONE, packet.payload[0]);
            if (skippedNumber >= 0) {
                QuicSentPacketTracker tracker = endpoint.handshake.getSentPacketTracker();
                QuicException skipped = assertThrows(QuicException.class, () -> tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, java.util.List.of(new long[] { skippedNumber, skippedNumber }), -1));
                assertEquals(QuicErrorCode.PROTOCOL_VIOLATION, skipped.getErrorCode());
            }
            return packet.packetNumber;
        }
    }

    @Test
    public void serverRetainsProtectedCloseWhenItsFirstWriteIsBlocked() throws Throwable {
        SoContextService context = WriteRetryTestHelper.createContextService();
        try (Endpoint endpoint = new Endpoint(false, true, true)) {
            endpoint.serverReceivesClientHello();
            assertTrue(endpoint.deliverHandshake(QuicControlFrames.buildCryptoFrame(0, endpoint.peerTls.clientHandshakeFlight()), 0));

            ZeroWriteChannel udp = (ZeroWriteChannel) endpoint.local;
            byte[][] keys = QuicCrypto.derivePacketKeys(endpoint.peerTls.getServerAppTrafficSecret(), QuicVersion.V1);
            // Pacing may defer HANDSHAKE_DONE. If sent, account for it explicitly before
            // blocking writes so a delayed handshake packet cannot be mistaken for CLOSE.
            if (udp.applicationWriteAttempts > 0) {
                byte[] wire = endpoint.poll(1000, data -> (data[0] & 0x80) == 0);
                assertNotNull(wire);
                var done = QuicPacket.decryptShortHeaderPacket(wire, 0, wire.length, endpoint.handshake.getRemoteCid().length, keys[0], keys[1], keys[2], 0);
                assertNotNull(done);
                assertEquals(QuicFrameType.HANDSHAKE_DONE, done.payload[0]);
            }

            QuicSoConfig config = new QuicSoConfig();
            config.setSslConfig(QuicTlsTestSupport.serverConfig());
            SocketAddress peerAddress = endpoint.peer.getLocalAddress();
            QuicInitConfigData init = endpoint.handshake.buildInitConfigData(udp.getLocalAddress(), peerAddress);
            QuicListen listen = new QuicListen(context.nextID(), (InetSocketAddress) udp.getLocalAddress(), null, channel -> {
            }, context, config);
            try (QuicChannelAsync connection = new QuicChannelAsync(init, udp, config, context, channel -> {
            }, listen, endpoint.handshake)) {
                new QuicChannel(connection);
                udp.blocked = true;
                connection.closeWithError(QuicErrorCode.NO_ERROR, "test close", null);
                assertEquals(1, udp.zeroWrites);
                assertTrue(connection.isClosed());
                assertNull(endpoint.poll(5));

                udp.blocked = false;
                assertTrue(connection.handleTerminalDatagram(peerAddress, 400));
                byte[] wire = endpoint.poll(100);
                assertNotNull(wire, "the server keeps the protected close for the next datagram");
                QuicPacket.ParsedPacket close = QuicPacket.decryptShortHeaderPacket(wire, 0, wire.length, endpoint.handshake.getRemoteCid().length, keys[0], keys[1], keys[2], 0);
                assertNotNull(close);
                assertEquals(QuicFrameType.CONNECTION_CLOSE, close.payload[0]);
                assertEquals(QuicErrorCode.NO_ERROR, QuicVarInt.decode(close.payload, 1)[0]);
            }
        } finally {
            context.shutdown();
        }
    }

    @Test
    public void blockedCloseRepeatDoesNotConsumeReplyBudgetOrBackoff() throws Exception {
        try (Endpoint endpoint = new Endpoint(false, true, true)) {
            ZeroWriteChannel udp = (ZeroWriteChannel) endpoint.local;
            SocketAddress path = endpoint.peer.getLocalAddress();
            QuicClosingResponse response = new QuicClosingResponse(path, new byte[1200], 1000);
            udp.blocked = true;
            response.reply(udp, path, 400, System.nanoTime());
            assertEquals(1, udp.zeroWrites);
            assertNull(endpoint.poll(5));

            udp.blocked = false;
            response.reply(udp, path, 1, System.nanoTime());
            assertNotNull(endpoint.poll(100), "the next input retries the blocked close using retained credit");
            response.reply(udp, path, 400, System.nanoTime());
            assertNull(endpoint.poll(5));
            response.reply(udp, path, 1, System.nanoTime());
            assertNotNull(endpoint.poll(100), "the regular reply backoff starts after the first successful repeat");
        }
    }

    @Test
    public void publicPathChallengeWaitsForUdpWriteAndThenSends() throws Throwable {
        SoContextService context = WriteRetryTestHelper.createContextService();
        try (Endpoint endpoint = new Endpoint(false, true, true)) {
            endpoint.serverReceivesClientHello();
            assertTrue(endpoint.deliverHandshake(QuicControlFrames.buildCryptoFrame(0, endpoint.peerTls.clientHandshakeFlight()), 0));
            while (endpoint.poll(5) != null) {
            }
            ZeroWriteChannel udp = (ZeroWriteChannel) endpoint.local;
            QuicSoConfig config = new QuicSoConfig();
            config.setSslConfig(QuicTlsTestSupport.serverConfig());
            QuicInitConfigData init = endpoint.handshake.buildInitConfigData(endpoint.local.getLocalAddress(), endpoint.peer.getLocalAddress());
            QuicListen listen = new QuicListen(context.nextID(), (InetSocketAddress) endpoint.local.getLocalAddress(), null, channel -> {
            }, context, config);
            try (QuicChannelAsync connection = new QuicChannelAsync(init, udp, config, context, channel -> {
            }, listen, endpoint.handshake)) {
                QuicChannel channel = new QuicChannel(connection);
                udp.blocked = true;
                var result = channel.pathChallenge();
                assertFalse(result.isDone(), "zero-byte UDP write must leave the challenge pending");
                assertNull(endpoint.poll(25, wire -> !QuicPacket.isLongHeader(wire)));
                udp.blocked = false;
                assertSame(channel, result.get(2, TimeUnit.SECONDS));
                byte[] wire = endpoint.poll(1000, data -> !QuicPacket.isLongHeader(data));
                assertNotNull(wire, "the recovered UDP output must contain the challenge");
                byte[][] keys = QuicCrypto.derivePacketKeys(endpoint.peerTls.getServerAppTrafficSecret(), QuicVersion.V1);
                QuicPacket.ParsedPacket packet = QuicPacket.decryptShortHeaderPacket(wire, 0, wire.length, endpoint.handshake.getRemoteCid().length, keys[0], keys[1], keys[2], 0);
                assertNotNull(packet);
                assertEquals(QuicFrameType.PATH_CHALLENGE, packet.payload[0]);
                assertTrue(packet.payload.length >= 9, "PATH_CHALLENGE must carry eight random bytes");
            }
        } finally {
            context.shutdown();
        }
    }

    @Test
    public void zeroWriteKeepsInitialKeysAndRecoveryUntilHandshakeIsActuallySent() throws Exception {
        try (Endpoint endpoint = new Endpoint(true, true, true)) {
            endpoint.clientReceivesServerHello();
            byte[][] before = endpoint.handshake.getSendKeys(INITIAL);
            ZeroWriteChannel transport = (ZeroWriteChannel) endpoint.local;
            // ClientHello and the padded Initial ACK for ServerHello both count as in flight.
            assertEquals(2400, endpoint.handshake.getSentPacketTracker().getBytesInFlight());
            transport.blocked = true;
            endpoint.clientReceivesFinished();

            assertTrue(transport.zeroWrites > 0);
            assertSame(before, endpoint.handshake.getSendKeys(INITIAL));
            assertEquals(2400, endpoint.handshake.getSentPacketTracker().getBytesInFlight());
            assertNull(endpoint.poll(25));

            transport.blocked = false;
            assertTrue(endpoint.handshake.flushHandshakeOutput());
            endpoint.readHandshake(endpoint.peerTls.getClientHandshakeKeys());
            assertDiscarded(endpoint.handshake.getSendKeys(INITIAL), before);
        }
    }

    @Test
    public void firstHandshakeProbeRetiresInitialButPreservesApplicationRecovery() throws Exception {
        try (Endpoint endpoint = new Endpoint(true)) {
            endpoint.clientReceivesServerHello();
            QuicSentPacketTracker tracker = endpoint.handshake.getSentPacketTracker();
            tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, 0, new byte[] { QuicFrameType.PING }, 77, true, true);
            long window = tracker.getCongestionControl().getCwnd();
            byte[][] initial = endpoint.handshake.getSendKeys(INITIAL);
            assertTrue(endpoint.handshake.sendHandshakePacket(QuicAsyncChannelHandshake.LEVEL_HANDSHAKE, new byte[] { QuicFrameType.PING }, true));
            QuicPacket.ParsedPacket packet = endpoint.readHandshake(endpoint.peerTls.getClientHandshakeKeys());
            assertEquals(QuicFrameType.PING, packet.payload[0]);

            assertDiscarded(endpoint.handshake.getSendKeys(INITIAL), initial);
            assertEquals(2, tracker.getUnackedCount());
            assertTrue(tracker.getBytesInFlight() > 77);
            assertEquals(window, tracker.getCongestionControl().getCwnd());
            assertArrayEquals(new byte[] { QuicFrameType.PING }, tracker.getProbePayload(QuicSentPacketTracker.APPLICATION));
        }
    }

    @Test
    public void retiringEmptyInitialSpaceResetsOtherSpaceProbeBackoffWithoutLosingPackets() {
        AtomicLong clock = new AtomicLong(0);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(clock::get);
        tracker.onPacketSent(QuicSentPacketTracker.HANDSHAKE, 0, new byte[] { QuicFrameType.PING }, 100, true, true);
        long initialDelay = tracker.getRecoveryDelay(QuicSentPacketTracker.HANDSHAKE);
        long window = tracker.getCongestionControl().getCwnd();
        tracker.onPtoSent();
        assertTrue(tracker.getRecoveryDelay(QuicSentPacketTracker.HANDSHAKE) > initialDelay);

        tracker.discardSpace(QuicSentPacketTracker.INITIAL);

        assertEquals(initialDelay, tracker.getRecoveryDelay(QuicSentPacketTracker.HANDSHAKE));
        assertEquals(100, tracker.getBytesInFlight());
        assertEquals(1, tracker.getUnackedCount());
        assertEquals(window, tracker.getCongestionControl().getCwnd());
    }

    @Test
    public void retryErasesSupersededInitialMaterialWithoutResettingPacketNumbers() throws Exception {
        try (Endpoint endpoint = new Endpoint(true)) {
            endpoint.handshake.initiateClientHandshake(endpoint.peer.getLocalAddress());
            byte[] first = endpoint.poll(1000);
            assertNotNull(first);
            byte[][] oldKeys = endpoint.handshake.getSendKeys(INITIAL);
            byte[][] oldReadKeys = endpoint.handshake.getRecvKeys(INITIAL);
            QuicPacket.ParsedPacket initial = QuicPacket.parseLongHeader(first, 0, first.length);
            assertTrue(QuicPacket.decryptLongHeaderPacket(first, 0, initial, oldKeys[0], oldKeys[1], oldKeys[2], 0));
            byte[] retryCid = { 7, 6, 5, 4, 3, 2, 1, 0 };
            byte[] clientCid = endpoint.handshake.getLocalCid();
            byte[] header = ByteBuffer.allocate(7 + clientCid.length + retryCid.length + 1).put((byte) 0xf0).putInt(1).put((byte) clientCid.length).put(clientCid).put((byte) retryCid.length).put(retryCid).put((byte) 1).array();
            byte[] tag = QuicCrypto.computeRetryIntegrityTag(initial.dcid, header, QuicVersion.V1);
            byte[] wire = ByteBuffer.allocate(header.length + tag.length).put(header).put(tag).array();

            assertTrue(endpoint.handshake.processRetry(QuicRetryPacket.decode(wire, 0, wire.length), wire));

            for (byte[] bytes : oldKeys)
                assertArrayEquals(new byte[bytes.length], bytes);
            for (byte[] bytes : oldReadKeys)
                assertArrayEquals(new byte[bytes.length], bytes);
            byte[][] updated = endpoint.handshake.getSendKeys(INITIAL);
            assertNotSame(oldKeys, updated);
            byte[] sent = endpoint.poll(1000);
            assertNotNull(sent);
            QuicPacket.ParsedPacket after = QuicPacket.parseLongHeader(sent, 0, sent.length);
            assertTrue(QuicPacket.decryptLongHeaderPacket(sent, 0, after, updated[0], updated[1], updated[2], 0));
            assertTrue(after.packetNumber > initial.packetNumber);
            assertArrayEquals(retryCid, after.dcid);
            assertArrayEquals(new byte[] { 1 }, after.token);
            endpoint.handshake.stopRecovery();
            synchronized (endpoint.handshake) {
                assertNull(readDeclaredField(endpoint.handshake, "pendingClientHello", true));
                assertNull(readDeclaredField(endpoint.handshake, "initialToken", true));
            }
        }
    }

    @Test
    public void privatePlaintextHandshakeRemainsSeparateFromTlsKeyRetirement() throws Exception {
        try (Endpoint server = new Endpoint(false, false, false)) {
            QuicAsyncChannelHandshake client = new QuicAsyncChannelHandshake(true, new QuicSoConfig(), server.peer, server.local.getLocalAddress(), false);
            try {
                client.initTlsEngine();
                client.initiateClientHandshake(server.local.getLocalAddress());
                ByteBuffer buffer = ByteBuffer.allocate(4096);
                assertNotNull(server.local.receive(buffer));
                QuicPacket.ParsedPacket request = QuicPacket.parseRawLongHeaderPacket(buffer.array(), 0, buffer.position());
                assertTrue(server.handshake.processServerInitial(request, server.peer.getLocalAddress()));
                byte[] response = server.poll(1000);
                assertNotNull(response);
                assertTrue(client.processClientInitialResponse(QuicPacket.parseRawLongHeaderPacket(response, 0, response.length)));
                assertTrue(client.isEstablished());
                assertTrue(server.handshake.isEstablished());
                assertNull(client.getTlsEngine());
                assertNull(server.handshake.getTlsEngine());
                byte[] raw = client.build1RttPacket(new byte[] { QuicFrameType.PING });
                assertArrayEquals(new byte[] { QuicFrameType.PING }, QuicPacket.parseRawShortHeader(raw, client.getRemoteCid().length).payload);
            } finally {
                client.stopRecovery();
            }
        }
    }

    @Test
    public void serverFirstValidHandshakeDiscardsInitialBeforeCompleteFinished() throws Exception {
        try (Endpoint endpoint = new Endpoint(false)) {
            endpoint.serverReceivesClientHello();
            byte[][] write = endpoint.handshake.getSendKeys(INITIAL);
            byte[][] read = endpoint.handshake.getRecvKeys(INITIAL);
            byte[] late = endpoint.initialPacket(1, new byte[] { QuicFrameType.PING });
            byte[] finished = endpoint.peerTls.clientHandshakeFlight();

            assertFalse(endpoint.deliverHandshake(QuicControlFrames.buildCryptoFrame(0, Arrays.copyOf(finished, 2)), 0));

            assertFalse(endpoint.handshake.isEstablished());
            assertDiscarded(endpoint.handshake.getSendKeys(INITIAL), write);
            assertDiscarded(endpoint.handshake.getRecvKeys(INITIAL), read);
            assertFalse(endpoint.decrypt(late, QuicAsyncChannelHandshake.LEVEL_INITIAL));
            assertNotNull(endpoint.handshake.getSendKeys(HANDSHAKE));
        }
    }

    @Test
    public void corruptHandshakeDoesNotDiscardServerInitialKeys() throws Exception {
        try (Endpoint endpoint = new Endpoint(false)) {
            endpoint.serverReceivesClientHello();
            byte[][] before = endpoint.handshake.getSendKeys(INITIAL);
            byte[] protectedPacket = endpoint.handshakePacket(0, QuicControlFrames.buildCryptoFrame(0, endpoint.peerTls.clientHandshakeFlight()));
            protectedPacket[protectedPacket.length - 1] ^= 1;

            assertFalse(endpoint.decrypt(protectedPacket, QuicAsyncChannelHandshake.LEVEL_HANDSHAKE));
            assertSame(before, endpoint.handshake.getSendKeys(INITIAL));
            assertTrue(endpoint.decrypt(endpoint.initialPacket(1, new byte[] { QuicFrameType.PING }), QuicAsyncChannelHandshake.LEVEL_INITIAL));
            assertFalse(endpoint.handshake.isEstablished());
        }
    }

    @Test
    public void clientConfirmationRetiresHandshakeKeysIncludingTlsAliases() throws Exception {
        try (Endpoint endpoint = new Endpoint(true)) {
            endpoint.clientReceivesServerHello();
            endpoint.clientReceivesFinished();
            endpoint.readHandshake(endpoint.peerTls.getClientHandshakeKeys());
            byte[][] read = endpoint.handshake.getRecvKeys(HANDSHAKE);
            byte[][] write = endpoint.handshake.getSendKeys(HANDSHAKE);
            byte[] late = endpoint.handshakePacket(1, new byte[] { QuicFrameType.PING });
            assertTrue(endpoint.decrypt(late, QuicAsyncChannelHandshake.LEVEL_HANDSHAKE));

            assertTrue(endpoint.handshake.processHandshakeDone());

            assertHandshakeDiscarded(endpoint, read, write);
            assertFalse(endpoint.decrypt(late, QuicAsyncChannelHandshake.LEVEL_HANDSHAKE));
            assertFalse(endpoint.handshake.processHandshakeDone());
            assertEquals(0, endpoint.handshake.getSentPacketTracker().getBytesInFlight());
        }
    }

    @Test
    public void serverConfirmationRetiresHandshakeKeysIncludingTlsAliases() throws Exception {
        try (Endpoint endpoint = new Endpoint(false)) {
            endpoint.serverReceivesClientHello();
            byte[][] read = endpoint.handshake.getRecvKeys(HANDSHAKE);
            byte[][] write = endpoint.handshake.getSendKeys(HANDSHAKE);
            byte[] late = endpoint.handshakePacket(1, new byte[] { QuicFrameType.PING });

            assertTrue(endpoint.deliverHandshake(QuicControlFrames.buildCryptoFrame(0, endpoint.peerTls.clientHandshakeFlight()), 0));

            assertTrue(endpoint.handshake.isEstablished());
            assertHandshakeDiscarded(endpoint, read, write);
            assertFalse(endpoint.decrypt(late, QuicAsyncChannelHandshake.LEVEL_HANDSHAKE));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    public void terminalCleanupErasesBothHandshakeLevels(boolean client) throws Exception {
        try (Endpoint endpoint = new Endpoint(client)) {
            if (client)
                endpoint.clientReceivesServerHello();
            else
                endpoint.serverReceivesClientHello();
            byte[][] initialWrite = endpoint.handshake.getSendKeys(INITIAL);
            byte[][] initialRead = endpoint.handshake.getRecvKeys(INITIAL);
            byte[][] read = endpoint.handshake.getRecvKeys(HANDSHAKE);
            byte[][] write = endpoint.handshake.getSendKeys(HANDSHAKE);

            SoTaskCaptureContext context = new SoTaskCaptureContext();
            endpoint.handshake.startRecovery(context, failure -> fail(failure));
            var recovery = context.nextSubmission();
            assertNotNull(recovery);
            var retiredAtCancellation = new java.util.concurrent.atomic.AtomicBoolean();
            recovery.onFinal(done -> {
                retiredAtCancellation.set(endpoint.handshake.getTlsEngine().getServerHandshakeKeys() == null);
                throw new AssertionError("recovery cancellation listener");
            });
            endpoint.handshake.stopRecovery();

            assertTrue(recovery.isCancelled());
            assertTrue(retiredAtCancellation.get());
            assertDiscarded(endpoint.handshake.getSendKeys(INITIAL), initialWrite);
            assertDiscarded(endpoint.handshake.getRecvKeys(INITIAL), initialRead);
            assertHandshakeDiscarded(endpoint, read, write);
            assertEquals(0, endpoint.handshake.getSentPacketTracker().getUnackedCount());
        }
    }

    @Test
    public void terminatedClientDoesNotProcessOrDeferLateHandshakePackets() throws Exception {
        SoContextService context = WriteRetryTestHelper.createContextService();
        try (Endpoint endpoint = new Endpoint(true)) {
            endpoint.clientReceivesServerHello();
            byte[] late = endpoint.handshakePacket(0, new byte[] { QuicFrameType.PING });
            QuicSoConfig config = new QuicSoConfig();
            config.setSslConfig(QuicTlsTestSupport.clientConfig());
            var deferred = new QuicDeferredHandshakePackets();
            try (QuicAsyncClientChannel client = new QuicAsyncClientChannel(context.nextID(), endpoint.local, context, endpoint.peer.getLocalAddress(), config, deferred)) {
                client.attachConnection(endpoint.handshake, null, null);
                endpoint.handshake.stopRecovery();

                client.onQuicDatagram(endpoint.local, endpoint.peer.getLocalAddress(), ByteBuffer.wrap(late));

                assertFalse(client.hasProcessedPeerPacket());
                assertNull(deferred.poll());
                assertNull(endpoint.poll(25));
            }
        } finally {
            context.shutdown();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 1, 2 })
    public void failedHandshakeDoneClosesAndErasesKeysEvenWhenCloseAlsoFails(int failedWrites) throws Exception {
        try (Endpoint endpoint = new Endpoint(false, true, true)) {
            endpoint.serverReceivesClientHello();
            byte[][] read = endpoint.handshake.getRecvKeys(HANDSHAKE);
            byte[][] write = endpoint.handshake.getSendKeys(HANDSHAKE);
            ZeroWriteChannel transport = (ZeroWriteChannel) endpoint.local;
            transport.failedApplicationWrites = failedWrites;
            byte[] finished = QuicControlFrames.buildCryptoFrame(0, endpoint.peerTls.clientHandshakeFlight());

            IOException failure = assertThrows(IOException.class, () -> endpoint.deliverHandshake(finished, 0));

            assertEquals("injected application write 1", failure.getMessage());
            assertEquals(2, transport.applicationWriteAttempts);
            assertEquals(failedWrites - 1, failure.getSuppressed().length);
            if (failedWrites == 1) {
                byte[] close = endpoint.poll(1000);
                assertNotNull(close);
                assertFalse(QuicPacket.isLongHeader(close));
                byte[][] applicationKeys = QuicCrypto.derivePacketKeys(endpoint.peerTls.getServerAppTrafficSecret(), QuicVersion.V1);
                QuicPacket.ParsedPacket parsed = QuicPacket.decryptShortHeaderPacket(close, 0, close.length, endpoint.handshake.getRemoteCid().length, applicationKeys[0], applicationKeys[1], applicationKeys[2], 0);
                assertNotNull(parsed);
                assertEquals(QuicFrameType.CONNECTION_CLOSE, parsed.payload[0]);
                assertEquals(QuicErrorCode.INTERNAL_ERROR, QuicVarInt.decode(parsed.payload, 1)[0]);
            } else {
                assertEquals("injected application write 2", failure.getSuppressed()[0].getMessage());
                assertNull(endpoint.poll(25));
            }
            assertTrue(endpoint.handshake.isAborted());
            assertTrue(endpoint.handshake.isRecoveryStopped());
            assertHandshakeDiscarded(endpoint, read, write);
            assertNull(endpoint.handshake.getTlsEngine().getClientAppTrafficSecret());
            assertNull(endpoint.handshake.getTlsEngine().getServerAppTrafficSecret());
            assertEquals(0, endpoint.handshake.getSentPacketTracker().getUnackedCount());
            assertThrows(QuicException.class, () -> endpoint.handshake.build1RttPacket(new byte[] { QuicFrameType.PING }));
        }
    }

    private static void assertHandshakeDiscarded(Endpoint endpoint, byte[][] readKeys, byte[][] writeKeys) {
        assertDiscarded(endpoint.handshake.getRecvKeys(HANDSHAKE), readKeys);
        assertDiscarded(endpoint.handshake.getSendKeys(HANDSHAKE), writeKeys);
        assertNull(endpoint.handshake.getTlsEngine().getServerHandshakeKeys());
        assertNull(endpoint.handshake.getTlsEngine().getClientHandshakeKeys());
    }

    private static void assertDiscarded(byte[][] installed, byte[][] previous) {
        assertNotNull(previous, "test must observe installed keys before retirement");
        assertNull(installed, "discarded keys must no longer be installed");
        for (byte[] bytes : previous)
            assertArrayEquals(new byte[bytes.length], bytes, "retiring a key must erase owned material");
    }

    @ParameterizedTest
    @ValueSource(ints = { 16, 2048 })
    void pendingEarlyPacketsAuthenticateDeduplicateAndBoundRetention(int payloadLength) throws Exception {
        try (Endpoint server = new Endpoint(false); var tickets = new QuicResumptionCache(1, System::nanoTime)) {
            byte[][] keys = server.serverReceivesResumedClientHello(tickets);
            try {
                checkEarlyPacketRetention(server, keys, payloadLength);
            } finally {
                for (byte[] key : keys) {
                    Arrays.fill(key, (byte) 0);
                }
            }
        }
    }

    private static void checkEarlyPacketRetention(Endpoint server, byte[][] keys, int payloadLength) throws Exception {
        byte[] payload = new byte[payloadLength];
        payload[0] = QuicFrameType.PING;
        for (int pn = 0; pn < 65; pn++) {
            byte[] wire = server.packet(QuicPacket.TYPE_0RTT, pn, payload, keys, 0);
            byte[] damaged = wire.clone();
            damaged[damaged.length - 1] ^= 1;
            server.handshake.deferEarlyPacket(damaged, 0, QuicPacket.parseLongHeader(damaged, 0, damaged.length));
            for (int copy = 0; copy < 2; copy++) {
                byte[] packet = wire.clone();
                server.handshake.deferEarlyPacket(packet, 0, QuicPacket.parseLongHeader(packet, 0, packet.length));
            }
        }
        assertEquals(Math.min(64, 65536 / payloadLength), server.handshake.bufferedEarlyPacketCount());
        var retained = server.handshake.takeEarlyPackets();
        assertEquals(0, server.handshake.bufferedEarlyPacketCount());
        assertEquals(Math.min(64, 65536 / payloadLength), retained.length);
        for (int pn = 0; pn < retained.length; pn++) {
            assertEquals(pn, retained[pn].packetNumber);
            assertArrayEquals(payload, retained[pn].payload);
        }
        assertEquals(0, server.handshake.takeEarlyPackets().length);
        server.handshake.destroyApplicationKeys();
        assertNull(server.handshake.getTlsEngine().earlyReadKeys());
    }

    @Test
    void firstAuthenticatedShortPacketRetiresEarlyKeysAfterFinished() throws Exception {
        try (Endpoint endpoint = new Endpoint(false); var tickets = new QuicResumptionCache(1, System::nanoTime)) {
            byte[][] writeKeys = endpoint.serverReceivesResumedClientHello(tickets);
            byte[][] early = endpoint.handshake.getTlsEngine().earlyReadKeys();
            assertNotNull(early);
            byte[] ping = { QuicFrameType.PING };
            byte[] late;
            try {
                late = endpoint.packet(QuicPacket.TYPE_0RTT, 12, ping, writeKeys, 0);
            } finally {
                for (byte[] key : writeKeys) {
                    Arrays.fill(key, (byte) 0);
                }
            }
            assertTrue(endpoint.deliverHandshake(QuicControlFrames.buildCryptoFrame(0, endpoint.peerTls.clientHandshakeFlight()), 0));
            byte[][] keys = QuicCrypto.derivePacketKeys(endpoint.peerTls.getClientAppTrafficSecret(), QuicVersion.V1);
            byte[] shortPacket = QuicPacket.buildShortHeaderPacket(endpoint.handshake.getLocalCid(), 13, ping, keys[0], keys[1], keys[2]);
            byte[] corrupt = shortPacket.clone();
            corrupt[corrupt.length - 1] ^= 1;
            assertNull(endpoint.handshake.decrypt1RttPacket(corrupt, 0, corrupt.length));
            byte[] copy = late.clone();
            var parsed = QuicPacket.parseLongHeader(copy, 0, copy.length);
            assertTrue(endpoint.handshake.decryptEarlyPacket(copy, 0, parsed));
            assertEquals(12, endpoint.handshake.getLastRcvAppPacketNumber());
            assertEquals(13, endpoint.handshake.decrypt1RttPacket(shortPacket, 0, shortPacket.length).packetNumber);
            assertFalse(endpoint.handshake.decryptEarlyPacket(late, 0, QuicPacket.parseLongHeader(late, 0, late.length)));
            for (byte[] key : early) {
                assertArrayEquals(new byte[key.length], key);
            }
        }
    }

    private static final class Endpoint implements AutoCloseable {
        private final DatagramChannel           local;
        private final DatagramChannel           peer = DatagramChannel.open();
        private final QuicAsyncChannelHandshake handshake;
        private final boolean                   client;
        private final QuicSoConfig              config;
        private       QuicTlsEngine             peerTls;

        private Endpoint(boolean client) throws Exception {
            this(client, false, true);
        }

        private Endpoint(boolean client, boolean zeroWriteTransport, boolean encrypted) throws Exception {
            this(client, zeroWriteTransport, encrypted, new QuicSoConfig());
        }

        private Endpoint(boolean client, boolean zeroWriteTransport, boolean encrypted, QuicSoConfig config) throws Exception {
            this(client, zeroWriteTransport, encrypted, config, QuicApplicationKeys.CONFIDENTIALITY_LIMIT);
        }

        private Endpoint(boolean client, boolean zeroWriteTransport, boolean encrypted, QuicSoConfig config, long handshakeEncryptionLimit) throws Exception {
            this.client = client;
            this.config = config;
            DatagramChannel transport = DatagramChannel.open();
            local = zeroWriteTransport ? new ZeroWriteChannel(transport) : transport;
            local.bind(new InetSocketAddress("127.0.0.1", 0));
            peer.bind(new InetSocketAddress("127.0.0.1", 0));
            peer.configureBlocking(false);
            if (encrypted)
                config.setSslConfig(client ? QuicTlsTestSupport.clientConfig() : QuicTlsTestSupport.serverConfig());
            handshake = new QuicAsyncChannelHandshake(client, config, new QuicProvider.EndpointSettings(config), config.getQuicVersion(), local, peer.getLocalAddress(), false, handshakeEncryptionLimit);
            if (!client)
                handshake.deriveInitialKeys(new byte[8]);
            handshake.initTlsEngine();
        }

        private void clientReceivesServerHello() throws Exception {
            handshake.initiateClientHandshake(peer.getLocalAddress());
            byte[] sent = poll(1000);
            assertNotNull(sent);
            QuicPacket.ParsedPacket initial = QuicPacket.parseLongHeader(sent, 0, sent.length);
            byte[][] clientKeys = QuicCrypto.derivePacketKeys(QuicCrypto.deriveInitialSecrets(initial.dcid, QuicVersion.V1)[0], QuicVersion.V1);
            assertTrue(QuicPacket.decryptLongHeaderPacket(sent, 0, initial, clientKeys[0], clientKeys[1], clientKeys[2], 0));
            long[] crypto = QuicControlFrames.parseCryptoFrame(initial.payload, 0);
            assertNotNull(crypto);
            peerTls = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
            peerTls.setConnectionIds(new byte[8], initial.dcid);
            assertTrue(peerTls.processClientHello(Arrays.copyOfRange(initial.payload, (int) crypto[1], (int) (crypto[1] + crypto[2]))));
            byte[] wire = initialPacket(0, QuicControlFrames.buildCryptoFrame(0, peerTls.getServerHelloBytes()));
            QuicPacket.ParsedPacket parsed = parseAndDecrypt(wire, QuicAsyncChannelHandshake.LEVEL_INITIAL);
            assertTrue(handshake.processClientInitialResponse(parsed));
            assertNotNull(poll(500), "client immediately acknowledges ServerHello at Initial level");
        }

        private void serverReceivesClientHello() throws Exception {
            peerTls = QuicTlsTestSupport.engine(QuicTlsTestSupport.clientConfig(), new QuicSoConfig(), null, true);
            peerTls.setConnectionIds(new byte[8], null);
            acceptClientHello(peerTls.generateClientHello());
        }

        private byte[][] serverReceivesResumedClientHello(QuicResumptionCache tickets) throws Exception {
            var clientSsl = QuicTlsTestSupport.clientConfig();
            var serverSsl = this.config.getSslConfig();
            var credentials = QuicTlsCredentials.load(serverSsl);
            var clientOptions = new QuicSoConfig();
            int port = ((InetSocketAddress) this.local.getLocalAddress()).getPort();
            var firstClient = QuicTlsTestSupport.engine(clientSsl, clientOptions, null, true, "localhost");
            var issuer = new QuicTlsEngine(serverSsl, this.handshake.localParameters, null, false, null, QuicVersion.V1, 0, credentials);
            issuer.setServerResumptionCache(tickets);
            issuer.setResumptionLocalPort(port);
            QuicTlsTestSupport.configureTicketPolicy(issuer, QuicTicketPolicy.ACCEPT, this.peer.getLocalAddress());
            try {
                assertTrue(issuer.processClientHello(firstClient.generateClientHello()));
                assertTrue(firstClient.processServerHello(issuer.getServerHelloBytes()));
                assertTrue(firstClient.processServerHandshakeMessages(issuer.getHandshakeBytes()));
                issuer.verifyClientFinished(firstClient.clientHandshakeFlight());
                byte[] ticket = issuer.issueNewSessionTicket(issuer.decideNewSessionTicket());
                assertNotNull(ticket);
                firstClient.acceptNewSessionTicket(Arrays.copyOfRange(ticket, 4, ticket.length), port);
            } finally {
                issuer.discardHandshakeKeys();
                issuer.discardApplicationKeys();
                issuer.destroyResumptionSecret();
                firstClient.discardHandshakeKeys();
                firstClient.discardApplicationKeys();
                firstClient.destroyResumptionSecret();
            }

            this.handshake.initTlsEngine(0, credentials, tickets);
            QuicTlsTestSupport.configureTicketPolicy(this.handshake.getTlsEngine(), QuicTicketPolicy.ACCEPT, this.peer.getLocalAddress());
            this.peerTls = QuicTlsTestSupport.engine(clientSsl, clientOptions, null, true, "localhost");
            this.peerTls.setConnectionIds(new byte[8], null);
            this.peerTls.setResumptionPeerPort(port);
            QuicTlsTestSupport.offerEarlyData(this.peerTls, QuicEarlyData.bidirectional(new byte[] { 1 }));
            byte[] hello = this.peerTls.generateClientHello();
            byte[][] keys = this.peerTls.clientEarlyWriteKeys(hello);
            assertNotNull(keys);
            acceptClientHello(hello);
            assertTrue(this.peerTls.isSessionResumed());
            assertTrue(this.peerTls.acceptedClientEarlyData());
            return keys;
        }

        private void acceptClientHello(byte[] hello) throws Exception {
            byte[] wire = initialPacket(0, QuicControlFrames.buildCryptoFrame(0, hello));
            handshake.recordReceivedDatagram(wire.length);
            assertTrue(handshake.processServerInitial(parseAndDecrypt(wire, QuicAsyncChannelHandshake.LEVEL_INITIAL), peer.getLocalAddress()));
            assertTrue(peerTls.processServerHello(handshake.getTlsEngine().getServerHelloBytes()));
            assertTrue(peerTls.processServerHandshakeMessages(handshake.getTlsEngine().getHandshakeBytes()));
            while (poll(5) != null) {
            }
        }

        private void clientReceivesFinished() throws Exception {
            assertTrue(deliverHandshake(QuicControlFrames.buildCryptoFrame(0, peerTls.getHandshakeBytes()), 0));
        }

        private boolean deliverHandshake(byte[] payload, long pn) throws Exception {
            return deliverHandshake(payload, pn, System.nanoTime());
        }

        private boolean deliverHandshake(byte[] payload, long pn, long receivedAt) throws Exception {
            byte[] wire = handshakePacket(pn, payload);
            QuicPacket.ParsedPacket parsed = parseAndDecrypt(wire, QuicAsyncChannelHandshake.LEVEL_HANDSHAKE);
            parsed.receivedAt = receivedAt;
            return client ? handshake.processClientHandshakeResponse(parsed) : handshake.processServerHandshake(parsed, peer.getLocalAddress());
        }

        private byte[] initialPacket(long pn, byte[] payload) throws Exception {
            return packet(QuicPacket.TYPE_INITIAL, pn, payload, handshake.getRecvKeys(INITIAL), 1200);
        }

        private byte[] handshakePacket(long pn, byte[] payload) throws Exception {
            return packet(QuicPacket.TYPE_HANDSHAKE, pn, payload, client ? peerTls.getServerHandshakeKeys() : peerTls.getClientHandshakeKeys(), 0);
        }

        private byte[] packet(int type, long pn, byte[] payload, byte[][] packetKeys, int minimum) throws Exception {
            return QuicPacket.buildLongHeaderPacket(QuicVersion.V1, type, handshake.getLocalCid(), new byte[8], null, pn, payload, packetKeys[0], packetKeys[1], packetKeys[2], minimum);
        }

        private QuicPacket.ParsedPacket parseAndDecrypt(byte[] wire, int level) throws Exception {
            byte[] copy = wire.clone();
            QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(copy, 0, copy.length);
            assertNotNull(parsed);
            assertTrue(handshake.decryptLongHeaderPacket(copy, 0, parsed, level));
            return parsed;
        }

        private boolean decrypt(byte[] wire, int level) throws Exception {
            byte[] copy = wire.clone();
            QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(copy, 0, copy.length);
            assertNotNull(parsed);
            return handshake.decryptLongHeaderPacket(copy, 0, parsed, level);
        }

        private QuicPacket.ParsedPacket readHandshake(byte[][] packetKeys) throws Exception {
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
            while (System.nanoTime() < end) {
                byte[] wire = poll(25);
                if (wire == null)
                    continue;
                QuicPacket.ParsedPacket parsed = QuicPacket.parseLongHeader(wire, 0, wire.length);
                assertNotNull(parsed);
                // Initial ACKs may precede the first Handshake transmission.
                if (parsed.packetType == QuicPacket.TYPE_INITIAL)
                    continue;
                assertEquals(QuicPacket.TYPE_HANDSHAKE, parsed.packetType);
                assertTrue(QuicPacket.decryptLongHeaderPacket(wire, 0, parsed, packetKeys[0], packetKeys[1], packetKeys[2], 0));
                return parsed;
            }
            return fail("No Handshake packet received");
        }

        private byte[] poll(int millis) throws Exception {
            return poll(millis, data -> true);
        }

        private byte[] poll(int millis, java.util.function.Predicate<byte[]> accepts) throws Exception {
            ByteBuffer buffer = ByteBuffer.allocate(4096);
            long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
            while (System.nanoTime() < end) {
                if (peer.receive(buffer) != null) {
                    byte[] data = Arrays.copyOf(buffer.array(), buffer.position());
                    if (accepts.test(data))
                        return data;
                    buffer.clear();
                    continue;
                }
                Thread.sleep(1);
            }
            return null;
        }

        @Override
        public void close() throws Exception {
            handshake.stopRecovery();
            try {
                local.close();
            } finally {
                peer.close();
            }
        }
    }

    private static final class ZeroWriteChannel extends DatagramChannel {
        private final    DatagramChannel delegate;
        private volatile boolean         blocked;
        private          int             zeroWrites;
        private          int             sendAttempts;
        private          int             failedApplicationWrites;
        private          int             applicationWriteAttempts;

        private ZeroWriteChannel(DatagramChannel delegate) {
            super(delegate.provider());
            this.delegate = delegate;
        }

        @Override
        public int send(ByteBuffer src, SocketAddress target) throws IOException {
            sendAttempts++;
            if ((src.get(src.position()) & 0x80) == 0) {
                if (++applicationWriteAttempts <= failedApplicationWrites) {
                    throw new IOException("injected application write " + applicationWriteAttempts);
                }
            }
            if (blocked) {
                zeroWrites++;
                return 0;
            }
            return delegate.send(src, target);
        }

        @Override
        public DatagramChannel bind(SocketAddress local) throws IOException {
            delegate.bind(local);
            return this;
        }

        @Override
        public <T> DatagramChannel setOption(SocketOption<T> name, T value) throws IOException {
            delegate.setOption(name, value);
            return this;
        }

        @Override
        public <T> T getOption(SocketOption<T> name) throws IOException {
            return delegate.getOption(name);
        }

        @Override
        public Set<SocketOption<?>> supportedOptions() {
            return delegate.supportedOptions();
        }

        @Override
        public DatagramSocket socket() {
            return delegate.socket();
        }

        @Override
        public boolean isConnected() {
            return delegate.isConnected();
        }

        @Override
        public DatagramChannel connect(SocketAddress remote) throws IOException {
            delegate.connect(remote);
            return this;
        }

        @Override
        public DatagramChannel disconnect() throws IOException {
            delegate.disconnect();
            return this;
        }

        @Override
        public SocketAddress getRemoteAddress() throws IOException {
            return delegate.getRemoteAddress();
        }

        @Override
        public SocketAddress getLocalAddress() throws IOException {
            return delegate.getLocalAddress();
        }

        @Override
        public SocketAddress receive(ByteBuffer dst) throws IOException {
            return delegate.receive(dst);
        }

        @Override
        public int read(ByteBuffer dst) throws IOException {
            return delegate.read(dst);
        }

        @Override
        public long read(ByteBuffer[] dsts, int offset, int length) throws IOException {
            return delegate.read(dsts, offset, length);
        }

        @Override
        public int write(ByteBuffer src) throws IOException {
            return delegate.write(src);
        }

        @Override
        public long write(ByteBuffer[] srcs, int offset, int length) throws IOException {
            return delegate.write(srcs, offset, length);
        }

        @Override
        public MembershipKey join(InetAddress group, NetworkInterface network) throws IOException {
            return delegate.join(group, network);
        }

        @Override
        public MembershipKey join(InetAddress group, NetworkInterface network, InetAddress source) throws IOException {
            return delegate.join(group, network, source);
        }

        @Override
        protected void implCloseSelectableChannel() throws IOException {
            delegate.close();
        }

        @Override
        protected void implConfigureBlocking(boolean block) throws IOException {
            delegate.configureBlocking(block);
        }
    }
}
