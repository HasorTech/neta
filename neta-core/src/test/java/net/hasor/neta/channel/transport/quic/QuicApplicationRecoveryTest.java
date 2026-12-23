/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.frame.QuicAckFrame;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicAckFrames;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicControlFrames;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicDataFrames;
import net.hasor.neta.channel.transport.quic.tls.QuicTlsEngine;
import net.hasor.neta.channel.transport.udp.UdpTransport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

public class QuicApplicationRecoveryTest {
    @ParameterizedTest
    @ValueSource(ints = { QuicFrameType.ACK, QuicFrameType.ACK_ECN, QuicFrameType.CRYPTO, QuicFrameType.HANDSHAKE_DONE, QuicFrameType.NEW_TOKEN, QuicFrameType.PATH_RESPONSE, QuicFrameType.RETIRE_CONNECTION_ID })
    void forbiddenEarlyFrameClosesWithItsType(int type) throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            f.transport.dispatchReceivedFrames(0, new byte[] { (byte) type }, f.handshake.getLocalCid(), null, System.nanoTime(), true);
            var close = f.receive(500);
            assertNotNull(close);
            assertEquals(QuicFrameType.CONNECTION_CLOSE, close.payload[0]);
            long[] code = QuicVarInt.decode(close.payload, 1);
            assertEquals(QuicErrorCode.PROTOCOL_VIOLATION, code[0]);
            assertEquals(type, QuicVarInt.decode(close.payload, 1 + (int) code[1])[0]);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void applicationPingUsesRemainingPathCreditWithOrWithoutPendingAck(boolean fitsAck) throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            synchronized (f.transport) {
                QuicPathValidator budget = f.transport.incomingPath(f.local, f.local.getLocalAddress(), f.peer.getLocalAddress()).budget;
                budget.onMigrationStart(null);
                QuicAckTracker acks = f.transport.getAckTracker();
                acks.onPacketReceived(1, true);
                int pingSize = f.handshake.applicationPacketSize(1);
                // ACK delay can grow to a wider varint before the actual write.
                int allowance = fitsAck ? pingSize + 16 : pingSize;
                budget.recordIncoming(100);
                budget.recordOutgoing(300 - allowance);
                int sent = f.transport.sendDataFrame(new byte[] { QuicFrameType.PING }, null);
                assertTrue(sent >= pingSize && sent <= allowance, "sent " + sent + " with allowance " + allowance);
                assertEquals(!fitsAck, acks.hasPendingAck());
                QuicPacket.ParsedPacket packet = f.receive(500);
                assertNotNull(packet);
                if (fitsAck) {
                    QuicAckFrame ack = QuicAckFrames.decode(packet.payload, 1, false);
                    assertEquals(QuicFrameType.ACK, packet.payload[0]);
                    assertArrayEquals(new long[] { 1, 1 }, ack.getRanges().get(0));
                    assertEquals(QuicFrameType.PING, packet.payload[ack.getEnd()]);
                } else {
                    assertEquals(QuicFrameType.PING, packet.payload[0]);
                    budget.recordIncoming(100);
                    assertTrue(f.transport.sendDataFrame(new byte[] { QuicFrameType.PING }, null) > pingSize);
                    QuicPacket.ParsedPacket next = f.receive(500);
                    assertNotNull(next);
                    assertEquals(QuicFrameType.ACK, next.payload[0]);
                    assertArrayEquals(new long[] { 1, 1 }, QuicAckFrames.decode(next.payload, 1, false).getRanges().get(0));
                    assertFalse(acks.hasPendingAck());
                }
            }
        }
    }

    @Test
    public void alternatePathResponseIsNotBlockedByActivePathAmplificationLimit() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE); DatagramChannel migrated = DatagramChannel.open()) {
            migrated.bind(new InetSocketAddress("127.0.0.1", 0));
            QuicPeerPath original = f.transport.incomingPath(f.local, f.local.getLocalAddress(), f.peer.getLocalAddress());
            QuicPeerPath active = f.transport.incomingPath(f.local, f.local.getLocalAddress(), migrated.getLocalAddress());
            active.lastLocalCid = original.lastLocalCid;
            f.transport.usePeerPath(active, new java.util.ArrayList<>());
            active.budget.prepareMigrationStart(null, true);

            byte[] first = { QuicFrameType.PATH_CHALLENGE, 1, 2, 3, 4, 5, 6, 7, 8 };
            f.transport.dispatchReceivedFrames(200, first, f.handshake.getLocalCid(), original, System.nanoTime());
            QuicPacket.ParsedPacket response = f.receive(1000);
            assertNotNull(response, "the original path must be sendable before the active queue is blocked");
            assertEquals(QuicFrameType.PATH_RESPONSE, response.payload[0]);

            BasicFuture<QuicChannel> pending = new BasicFuture<>();
            f.transport.sendControlFrame(new byte[] { QuicFrameType.PING }, pending);
            assertFalse(pending.isDone(), "active path has no amplification credit");
            byte[] second = { QuicFrameType.PATH_CHALLENGE, 8, 7, 6, 5, 4, 3, 2, 1 };
            f.transport.dispatchReceivedFrames(201, second, f.handshake.getLocalCid(), original, System.nanoTime());
            response = f.receive(500);
            assertNotNull(response, "active-path amplification exhaustion must not delay another path's response");
            assertEquals(QuicFrameType.PATH_RESPONSE, response.payload[0]);
            assertArrayEquals(Arrays.copyOfRange(second, 1, 9), Arrays.copyOfRange(response.payload, 1, 9));
            assertFalse(pending.isDone(), "the blocked active-path control must remain pending");
        }
    }

    @Test
    public void protectedResponseIsDispatchedOnTheSocketThatReceivedIt() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE); QuicAsyncClientChannel bootstrap = new QuicAsyncClientChannel(f.context.nextID(), f.local, f.context, f.peer.getLocalAddress(), f.config); UdpTransport candidate = UdpTransport.open(f.context, 2048, f.transport)) {
            candidate.bind(new InetSocketAddress("127.0.0.1", 0));
            BasicFuture<NetChannel> connected = new BasicFuture<>();
            connected.completed(f.channel);
            bootstrap.attachConnection(f.handshake, f.transport, connected);

            var remote = f.peer.getLocalAddress();
            QuicPeerPath path = f.transport.incomingPath(candidate.getChannel(), candidate.getChannel().getLocalAddress(), remote);
            byte[] spare = { 1, 2, 3, 4, 5, 6, 7, 8 };
            f.transport.getCidManager().onNewConnectionId(1, 0, spare, new byte[16]);
            f.transport.usePeerPath(path, new java.util.ArrayList<>());
            BasicFuture<Long> validated = new BasicFuture<>();
            byte[] challenge = path.budget.initiateChallenge(validated, 1000);
            path.budget.challengeSent(challenge, 1200);
            byte[] response = challenge.clone();
            response[0] = QuicFrameType.PATH_RESPONSE;
            byte[] protectedResponse = f.peerKeys.encrypt(f.handshake.getLocalCid(), 500, response, 100);

            bootstrap.onQuicDatagram(f.local, remote, ByteBuffer.wrap(protectedResponse));
            assertFalse(validated.isDone(), "retired socket must not consume the packet number or the PATH_RESPONSE");

            candidate.startReceiveLoop((source, data) -> bootstrap.onQuicDatagram(candidate.getChannel(), source, data), () -> false, () -> {
            }, validated::failed);
            f.peer.send(ByteBuffer.wrap(protectedResponse), candidate.getLocalAddress());
            assertTrue(validated.get(2, TimeUnit.SECONDS) >= 0);
        }
    }

    @Test
    public void samePeerAddressOnAnotherSocketUsesItsOwnPathAndCid() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE); DatagramChannel candidate = DatagramChannel.open()) {
            candidate.bind(new InetSocketAddress("127.0.0.1", 0));
            var target = f.peer.getLocalAddress();
            QuicPeerPath active = f.transport.clientReceivePath(f.local, target);
            assertNotNull(active);
            assertNull(f.transport.clientReceivePath(candidate, target));
            QuicPeerPath newPath = f.transport.incomingPath(candidate, candidate.getLocalAddress(), target);
            assertNotSame(active, newPath);
            assertSame(newPath, f.transport.incomingPath(candidate, candidate.getLocalAddress(), target));

            byte[] spare = { 1, 2, 3, 4, 5, 6, 7, 8 };
            f.transport.getCidManager().recordActiveCidSent(f.local, target);
            assertNull(f.transport.getCidManager().cidForPeerAddress(candidate, target, false));
            f.transport.getCidManager().onNewConnectionId(1, 0, spare, new byte[16]);
            newPath.budget.recordIncoming(1200);
            byte[] challenge = { QuicFrameType.PATH_CHALLENGE, 8, 7, 6, 5, 4, 3, 2, 1 };
            f.transport.dispatchReceivedFrames(200, challenge, f.handshake.getLocalCid(), newPath, System.nanoTime());

            ByteBuffer buffer = ByteBuffer.allocate(2048);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
            boolean received = false;
            while (!received && System.nanoTime() < deadline) {
                var source = f.peer.receive(buffer);
                if (candidate.getLocalAddress().equals(source)) {
                    byte[] wire = Arrays.copyOf(buffer.array(), buffer.position());
                    var packet = f.peerKeys.decrypt(wire, 0, wire.length, spare.length, -1, 100);
                    assertNotNull(packet);
                    assertArrayEquals(spare, packet.dcid);
                    assertEquals(QuicFrameType.PATH_RESPONSE, packet.payload[0]);
                    received = true;
                }
                buffer.clear();
                if (source == null) {
                    Thread.sleep(1);
                }
            }
            assertTrue(received, "expected protected PATH_RESPONSE from the second UDP socket");
            assertArrayEquals(spare, f.transport.getCidManager().cidForPeerAddress(candidate, candidate.getLocalAddress(), target, false));
            assertSame(active, f.transport.clientReceivePath(f.local, target));
        }
    }

    @Test
    public void supersededValidationListenerCannotPreventNewChallenge() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            QuicPathValidator budget = f.transport.getPathValidator();
            Future<Long> first = f.transport.migrate();
            byte[] obsolete = pathChallenge(budget).clone();
            AtomicBoolean callbackOutsideLock = new AtomicBoolean();
            first.onFinal(done -> {
                callbackOutsideLock.set(!Thread.holdsLock(f.transport));
                throw new AssertionError("superseded validation listener");
            });

            Future<Long> replacement = f.transport.migrate();
            assertTrue(first.isCancelled());
            assertTrue(callbackOutsideLock.get());
            byte[] current = pathChallenge(budget).clone();
            assertFalse(Arrays.equals(obsolete, current));
            obsolete[0] = QuicFrameType.PATH_RESPONSE;
            f.transport.dispatchReceivedFrames(200, obsolete);
            assertFalse(replacement.isDone());
            current[0] = QuicFrameType.PATH_RESPONSE;
            f.transport.dispatchReceivedFrames(201, current);
            assertTrue(replacement.get(2, TimeUnit.SECONDS) >= 0);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void closingDiscardsOutstandingReverseProbe(boolean drain) throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE); DatagramChannel alternate = DatagramChannel.open()) {
            alternate.bind(new InetSocketAddress("127.0.0.1", 0));
            QuicPeerPath candidate = f.transport.incomingPath(f.local, f.local.getLocalAddress(), alternate.getLocalAddress());
            f.transport.getCidManager().onNewConnectionId(1, 0, new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 }, new byte[16]);
            candidate.budget.recordIncoming(1200);
            f.transport.probePeerPath(candidate, new byte[] { QuicFrameType.PADDING });
            alternate.socket().setSoTimeout(2000);
            byte[] bytes = new byte[1200];
            java.net.DatagramPacket wire = new java.net.DatagramPacket(bytes, bytes.length);
            alternate.socket().receive(wire);
            QuicPacket.ParsedPacket probe = f.peerKeys.decrypt(bytes, 0, wire.getLength(), 8, -1, 100);
            assertNotNull(probe);
            assertEquals(QuicFrameType.PATH_CHALLENGE, probe.payload[0]);
            byte[] response = Arrays.copyOfRange(probe.payload, 1, 9);
            assertTrue(candidate.budget.matchesSentChallenge(response));
            if (drain) {
                f.transport.dispatchReceivedFrames(50, new byte[] { QuicFrameType.CONNECTION_CLOSE, 0, 0, 0 });
            } else {
                f.transport.close();
            }
            assertTrue(f.transport.isClosed());
            assertFalse(candidate.budget.hasPendingChallenge());
            assertFalse(candidate.budget.matchesSentChallenge(response));
        }
    }

    @Test
    public void migratedPreviousPathMatchesOnlyItsOwnChallenge() throws Throwable {
        try (Fixture f = new Fixture(); DatagramChannel migrated = DatagramChannel.open()) {
            migrated.bind(new InetSocketAddress("127.0.0.1", 0));
            QuicPeerPath oldPath = f.transport.incomingPath(f.local, f.local.getLocalAddress(), f.peer.getLocalAddress());
            QuicPeerPath newPath = f.transport.incomingPath(f.local, f.local.getLocalAddress(), migrated.getLocalAddress());
            newPath.lastLocalCid = oldPath.lastLocalCid;
            f.transport.usePeerPath(newPath, new java.util.ArrayList<>());
            newPath.budget.prepareMigrationStart(null, true);
            newPath.budget.recordIncoming(1200);
            f.transport.startMigratedPathValidation(newPath);

            byte[] challenge = pathChallenge(oldPath.budget);
            assertTrue(oldPath.budget.hasPendingChallenge());
            assertTrue(newPath.budget.hasPendingChallenge());

            byte[] response = Arrays.copyOf(challenge, 9);
            response[0] = QuicFrameType.PATH_RESPONSE;
            response[1] ^= 1;
            f.transport.dispatchReceivedFrames(200, response);
            assertTrue(oldPath.budget.hasPendingChallenge());
            assertTrue(newPath.budget.hasPendingChallenge());
            response[1] ^= 1;
            f.transport.dispatchReceivedFrames(201, response);
            assertFalse(oldPath.budget.hasPendingChallenge());
            assertTrue(newPath.budget.hasPendingChallenge());
            assertEquals(migrated.getLocalAddress(), f.transport.getRemoteAddress());
        }
    }

    @Test
    public void migrationBackCancelsTheSupersededPreviousPathChallenge() throws Throwable {
        try (Fixture f = new Fixture(); DatagramChannel migrated = DatagramChannel.open()) {
            migrated.bind(new InetSocketAddress("127.0.0.1", 0));
            QuicPeerPath oldPath = f.transport.incomingPath(f.local, f.local.getLocalAddress(), f.peer.getLocalAddress());
            QuicPeerPath newPath = f.transport.incomingPath(f.local, f.local.getLocalAddress(), migrated.getLocalAddress());
            newPath.lastLocalCid = oldPath.lastLocalCid;
            f.transport.usePeerPath(newPath, new java.util.ArrayList<>());
            newPath.budget.prepareMigrationStart(null, true);
            newPath.budget.recordIncoming(1200);
            f.transport.startMigratedPathValidation(newPath);
            byte[] staleResponse = Arrays.copyOf(pathChallenge(oldPath.budget), 9);
            staleResponse[0] = QuicFrameType.PATH_RESPONSE;

            f.transport.usePeerPath(oldPath, new java.util.ArrayList<>());
            oldPath.budget.prepareMigrationStart(null, true);
            oldPath.budget.recordIncoming(1200);
            f.transport.startMigratedPathValidation(oldPath);
            assertTrue(oldPath.budget.hasPendingChallenge());
            assertTrue(newPath.budget.hasPendingChallenge());
            f.transport.dispatchReceivedFrames(200, staleResponse);
            assertTrue(oldPath.budget.hasPendingChallenge());
            assertTrue(newPath.budget.hasPendingChallenge());
            assertEquals(f.peer.getLocalAddress(), f.transport.getRemoteAddress());
        }
    }

    @Test
    public void confirmedPreviousPathIsAvailableWhenNewValidationFails() throws Throwable {
        try (Fixture f = new Fixture(); DatagramChannel migrated = DatagramChannel.open()) {
            migrated.bind(new InetSocketAddress("127.0.0.1", 0));
            QuicPeerPath oldPath = f.transport.incomingPath(f.local, f.local.getLocalAddress(), f.peer.getLocalAddress());
            QuicPeerPath newPath = f.transport.incomingPath(f.local, f.local.getLocalAddress(), migrated.getLocalAddress());
            newPath.lastLocalCid = oldPath.lastLocalCid;
            f.transport.usePeerPath(newPath, new java.util.ArrayList<>());
            newPath.budget.prepareMigrationStart(null, true);
            newPath.budget.recordIncoming(1200);
            f.transport.startMigratedPathValidation(newPath);
            byte[] response = Arrays.copyOf(pathChallenge(oldPath.budget), 9);
            response[0] = QuicFrameType.PATH_RESPONSE;
            f.transport.dispatchReceivedFrames(200, response);
            f.transport.abandonPeerPath(newPath);
            assertEquals(f.peer.getLocalAddress(), f.transport.getRemoteAddress());
            assertTrue(f.transport.isOpen());
        }
    }

    @Test
    public void timedOutPreviousPathIsNotUsedAsFallback() throws Throwable {
        try (Fixture f = new Fixture(); DatagramChannel migrated = DatagramChannel.open()) {
            migrated.bind(new InetSocketAddress("127.0.0.1", 0));
            QuicPeerPath oldPath = f.transport.incomingPath(f.local, f.local.getLocalAddress(), f.peer.getLocalAddress());
            QuicPeerPath newPath = f.transport.incomingPath(f.local, f.local.getLocalAddress(), migrated.getLocalAddress());
            newPath.lastLocalCid = oldPath.lastLocalCid;
            f.transport.usePeerPath(newPath, new java.util.ArrayList<>());
            newPath.budget.prepareMigrationStart(null, true);
            newPath.budget.recordIncoming(1200);
            f.transport.startMigratedPathValidation(newPath);
            assertSame(oldPath, f.transport.previousPathProbe());
            f.transport.maintainPreviousPath(oldPath, System.nanoTime() + TimeUnit.MINUTES.toNanos(1));
            assertNull(f.transport.previousPathProbe());
            assertNull(f.transport.validatedFallback());
            f.transport.abandonPeerPath(newPath);
            assertNotEquals(f.peer.getLocalAddress(), f.transport.getRemoteAddress());
        }
    }

    private static byte[] pathChallenge(QuicPathValidator validator) {
        byte[] challenge = validator.recordPendingChallengeSend(1200);
        assertNotNull(challenge);
        return challenge;
    }

    @ParameterizedTest
    @CsvSource({ "'',10,0", "4001,10,1", "c000000100000000,7,4294967296", "01c0,7,0", "011040,7,16", "04010040,7,4", "050140,7,5", "110140,7,17", "1440,7,20", "150140,7,21", "1740,7,23", "1c000040,7,28", "1d40,7,29", "1d000241,7,29", "1dc000000000000000c000000100000000,7,29", "0f0040,7,15", "0a000241,7,10", "0c00ffffffffffffffff00,7,12", "3140,7,49", "310241,7,49" })
    public void applicationFrameEnvelopeErrorsUseTransportCloseCodes(String hex, int error, long trigger) throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            f.transport.dispatchReceivedFrames(0, java.util.HexFormat.of().parseHex(hex));
            QuicPacket.ParsedPacket close = f.receive(500);
            assertNotNull(close);
            assertEquals(QuicFrameType.CONNECTION_CLOSE, close.payload[0]);
            long[] code = QuicVarInt.decode(close.payload, 1);
            assertEquals(error, code[0]);
            assertEquals(trigger, QuicVarInt.decode(close.payload, 1 + (int) code[1])[0]);
        }
    }

    @Test
    public void finalStreamIdIsAllocatedOnceAtMaximumCount() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            long count = 1L << 60;
            byte[] encoded = QuicVarInt.encode(count);
            byte[] limits = new byte[2 * (1 + encoded.length)];
            limits[0] = QuicFrameType.MAX_STREAMS_BIDI;
            limits[1 + encoded.length] = QuicFrameType.MAX_STREAMS_UNI;
            System.arraycopy(encoded, 0, limits, 1, encoded.length);
            System.arraycopy(encoded, 0, limits, 2 + encoded.length, encoded.length);
            f.transport.dispatchReceivedFrames(200, limits);
            f.transport.dispatchReceivedFrames(201, new byte[] { QuicFrameType.MAX_STREAMS_BIDI, 0, QuicFrameType.MAX_STREAMS_UNI, 0 });
            assertEquals(count, f.channel.getBidiMaxStreams());
            assertEquals(count, f.channel.getUniMaxStreams());

            for (boolean bidi : new boolean[] { true, false }) {
                long finalId = ((count - 1) << 2) | (bidi ? 0 : 2);
                f.transport.registerStreamState(finalId - 4, true);
                java.util.function.LongSupplier allocate = bidi ? f.channel::allocateBidiStreamId : f.channel::allocateUniStreamId;
                assertEquals(finalId, allocate.getAsLong());
                assertThrows(IllegalStateException.class, allocate::getAsLong);
                assertThrows(IllegalStateException.class, allocate::getAsLong);
            }
        }
    }

    @Test
    public void onlyAdmittedLocalStreamsAdvanceTheirOwnAllocator() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            f.config.setStreamMode(QuicChannelMode.CHANNEL);
            long reserved = f.channel.allocateBidiStreamId();
            long overLimit = f.channel.getUniMaxStreams() << 2 | 2;
            assertThrows(IllegalStateException.class, () -> f.transport.registerStreamState(overLimit, true));
            f.transport.dispatchReceivedFrames(200, new byte[] { QuicFrameType.MAX_STREAM_DATA, 9, 42 });
            assertEquals(2, f.channel.allocateUniStreamId());
            assertEquals(4, f.channel.allocateBidiStreamId());
            QuicMessage high = QuicMessage.of(16, null);
            QuicMessage lower = QuicMessage.of(reserved, null);
            try {
                assertEquals(16, f.transport.prepareMessageWrite(high).streamId());
                assertEquals(reserved, f.transport.prepareMessageWrite(lower).streamId());
                assertEquals(20, f.channel.allocateBidiStreamId());
                assertEquals(6, f.channel.allocateUniStreamId());
            } finally {
                high.release();
                lower.release();
            }
        }
    }

    @Test
    public void streamCountSignalTracksIncreasesForExplicitIds() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            long limit = f.channel.getBidiMaxStreams();
            long streamId = limit << 2;
            assertThrows(IllegalStateException.class, () -> f.transport.registerStreamState(streamId, true));
            QuicPacket.ParsedPacket blocked = f.receive(500);
            assertNotNull(blocked);
            assertEquals(QuicFrameType.STREAMS_BLOCKED_BIDI, blocked.payload[0]);
            assertEquals(limit, QuicVarInt.decode(blocked.payload, 1)[0]);

            byte[] upgrade = new byte[1 + QuicVarInt.encodedLength(limit + 1)];
            upgrade[0] = QuicFrameType.MAX_STREAMS_BIDI;
            QuicVarInt.encodeTo(upgrade, 1, limit + 1);
            f.transport.dispatchReceivedFrames(200, upgrade);
            assertNotNull(f.transport.registerStreamState(streamId, true));
            assertThrows(IllegalStateException.class, () -> f.transport.registerStreamState(streamId + 4, true));
            QuicPacket.ParsedPacket next;
            do {
                next = f.receive(500);
                assertNotNull(next);
            } while (next.payload[0] != QuicFrameType.STREAMS_BLOCKED_BIDI);
            assertEquals(limit + 1, QuicVarInt.decode(next.payload, 1)[0]);
        }
    }

    @Test
    public void streamCreditControlsCheckDirectionAndLocalCreation() throws Throwable {
        byte[][] invalid = { { QuicFrameType.MAX_STREAM_DATA, 3, 42 }, { QuicFrameType.MAX_STREAM_DATA, 0, 42 }, { QuicFrameType.STREAM_DATA_BLOCKED, 2, 42 }, { QuicFrameType.STREAM_DATA_BLOCKED, 0, 42 } };
        for (byte[] frame : invalid) {
            try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
                f.transport.dispatchReceivedFrames(200, frame);
                QuicPacket.ParsedPacket close = f.receive(500);
                assertNotNull(close);
                assertEquals(QuicFrameType.CONNECTION_CLOSE, close.payload[0]);
                assertEquals(QuicErrorCode.STREAM_STATE_ERROR, QuicVarInt.decode(close.payload, 1)[0]);
                assertEquals(frame[0], QuicVarInt.decode(close.payload, 2)[0]);
            }
        }
    }

    @Test
    public void firstCreditControlCanOpenPeerStream() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            f.transport.dispatchReceivedFrames(200, new byte[] { QuicFrameType.MAX_STREAM_DATA, 1, 42 });
            f.transport.dispatchReceivedFrames(201, new byte[] { QuicFrameType.STREAM_DATA_BLOCKED, 3, 0 });
            assertThrows(IllegalStateException.class, () -> f.transport.registerStreamState(1, true));
            assertThrows(IllegalStateException.class, () -> f.transport.registerStreamState(3, true));
            assertTrue(f.transport.isOpen());
        }
    }

    @Test
    public void sentCreditControlOpensLowerBidirectionalStreams() throws Throwable {
        for (byte type : new byte[] { QuicFrameType.MAX_STREAM_DATA, QuicFrameType.STREAM_DATA_BLOCKED }) {
            try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
                f.transport.registerStreamState(4, true);
                assertTrue(f.transport.sendDataFrame(new byte[] { type, 4, 42 }, null) > 0);
                f.transport.dispatchReceivedFrames(200, new byte[] { QuicFrameType.MAX_STREAM_DATA, 0, 42 });
                assertTrue(f.transport.isOpen());
                assertThrows(IllegalStateException.class, () -> f.transport.registerStreamState(0, true));
            }
        }
    }

    @Test
    public void rejectsStreamCountAboveTheMaximum() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            byte[] invalid = new byte[9];
            invalid[0] = QuicFrameType.MAX_STREAMS_BIDI;
            QuicVarInt.encodeTo(invalid, 1, (1L << 60) + 1);
            f.transport.dispatchReceivedFrames(200, invalid);
            QuicPacket.ParsedPacket close = f.receive(500);
            assertNotNull(close);
            assertEquals(QuicFrameType.CONNECTION_CLOSE, close.payload[0]);
            assertEquals(QuicErrorCode.FRAME_ENCODING_ERROR, QuicVarInt.decode(close.payload, 1)[0]);
        }
    }

    @Test
    public void receiveCreditCountsHighestOffsetOnceAcrossGapsAndRetransmissions() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            long peerStream = 1;
            byte[] tail = new byte[20];
            byte[] high = QuicDataFrames.encodeStream(peerStream, 40, tail, 0, tail.length, true);
            f.transport.dispatchReceivedFrames(200, high);
            assertEquals(60, f.transport.getFlowControl().getConnectionBytesReceived());
            f.transport.dispatchReceivedFrames(201, high);
            assertEquals(60, f.transport.getFlowControl().getConnectionBytesReceived());

            byte[] prefix = new byte[50];
            byte[] low = QuicDataFrames.encodeStream(peerStream, 0, prefix, 0, prefix.length, false);
            f.transport.dispatchReceivedFrames(202, low);
            f.transport.dispatchReceivedFrames(203, high);
            assertEquals(60, f.transport.getFlowControl().getConnectionBytesReceived());

            byte[] secondStream = QuicDataFrames.encodeStream(5, 0, tail, 0, tail.length, true);
            f.transport.dispatchReceivedFrames(204, secondStream);
            assertEquals(80, f.transport.getFlowControl().getConnectionBytesReceived());
        }
    }

    @Test
    public void inboundStreamCreditIsCheckedBeforeInitializingItsChannel() throws Throwable {
        for (String scenario : new String[] { "empty", "at-limit", "overflow" }) {
            boolean exceedsCredit = scenario.equals("overflow");
            AtomicInteger initialized = new AtomicInteger();
            ProtoInitializer initializer = ctx -> {
                if (ctx.getChannel() instanceof QuicStreamChannel) {
                    initialized.incrementAndGet();
                }
            };
            try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE, 0, initializer)) {
                long limit = f.config.getTpInitialMaxStreamDataBidiRemote();
                long end = exceedsCredit ? limit + 1 : limit;
                byte[] data = scenario.equals("empty") ? new byte[0] : new byte[] { 1 };
                if (data.length == 0) {
                    end = 0;
                }
                byte[] frame = QuicDataFrames.encodeStream(1, end - data.length, data, 0, data.length, false);
                f.transport.dispatchReceivedFrames(200, frame);
                assertEquals(exceedsCredit ? 0 : 1, initialized.get());
                assertEquals(exceedsCredit ? 0 : end, f.transport.getFlowControl().getConnectionBytesReceived());
                if (exceedsCredit) {
                    QuicPacket.ParsedPacket close = f.receive(500);
                    assertNotNull(close);
                    assertEquals(QuicFrameType.CONNECTION_CLOSE, close.payload[0]);
                    long[] code = QuicVarInt.decode(close.payload, 1);
                    assertEquals(QuicErrorCode.FLOW_CONTROL_ERROR, code[0]);
                    assertEquals(frame[0], QuicVarInt.decode(close.payload, 1 + (int) code[1])[0]);
                } else {
                    assertTrue(f.transport.isOpen());
                }
            }
        }
    }

    @Test
    public void implicitLocalControlsRequireOpenedStreamAndCorrectDirection() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            for (int high : new int[] { 4, 6 }) {
                f.transport.registerStreamState(high, true);
                long low = high - 4;
                assertInstanceOf(IllegalStateException.class, f.channel.sendReset(low, 42, 0).getCause());
                assertFalse(f.channel.getOpenStreams().contains(low));
                assertEquals(1, f.transport.sendStreamBytes(f.channel, high, new byte[] { 7 }, 0, 1, false));
                assertNotNull(f.receive(500));
                if (low == 0) {
                    f.channel.sendStop(low, 41).get(1, TimeUnit.SECONDS);
                } else {
                    assertInstanceOf(IllegalStateException.class, f.channel.sendStop(low, 41).getCause());
                    assertFalse(f.channel.getOpenStreams().contains(low));
                    f.channel.sendReset(low, 42, 0).get(1, TimeUnit.SECONDS);
                }
                QuicPacket.ParsedPacket control = f.receive(500);
                assertNotNull(control);
                assertEquals(low == 0 ? QuicFrameType.STOP_SENDING : QuicFrameType.RESET_STREAM, control.payload[0]);
                assertEquals(low, QuicVarInt.decode(control.payload, 1)[0]);
            }
        }
    }

    @Test
    public void peerOpeningFramesEnableLazyReverseWritesOnlyOnLowerBidiStreams() throws Throwable {
        byte[][] openings = { QuicDataFrames.encodeStream(9, 0, new byte[0], 0, 0, false), { QuicFrameType.RESET_STREAM, 9, 0, 0 }, { QuicFrameType.STOP_SENDING, 9, 0 }, { QuicFrameType.MAX_STREAM_DATA, 9, 42 }, { QuicFrameType.STREAM_DATA_BLOCKED, 9, 0 } };
        for (byte[] opening : openings) {
            try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
                f.config.setStreamMode(QuicChannelMode.CHANNEL);
                f.transport.dispatchReceivedFrames(200, opening);
                assertEquals(1, QuicReceiveCreditTestSupport.retainedStreamStates(f.channel));
                for (long id : new long[] { 13, 3, 5, 1 }) {
                    QuicMessage message = QuicMessage.of(id, null);
                    try {
                        if (id == 13 || id == 3) {
                            assertThrows(IllegalStateException.class, () -> f.transport.prepareMessageWrite(message));
                        } else {
                            assertEquals(id, f.transport.prepareMessageWrite(message).streamId());
                        }
                    } finally {
                        message.release();
                    }
                }
                assertEquals(3, QuicReceiveCreditTestSupport.retainedStreamStates(f.channel));
            }
        }
    }

    @Test
    public void finalSizeRemainsFixedAfterFinOrReset() throws Throwable {
        for (boolean reset : new boolean[] { false, true }) {
            try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
                byte[] fin = QuicDataFrames.encodeStream(1, 20, new byte[0], 0, 0, true);
                f.transport.dispatchReceivedFrames(200, reset ? new byte[] { QuicFrameType.RESET_STREAM, 1, 0, 20 } : fin);
                assertEquals(20, f.transport.getFlowControl().getConnectionBytesReceived());
                f.transport.dispatchReceivedFrames(201, reset ? new byte[] { QuicFrameType.RESET_STREAM, 1, 0, 20 } : fin);
                assertEquals(20, f.transport.getFlowControl().getConnectionBytesReceived());
                f.transport.dispatchReceivedFrames(202, new byte[] { QuicFrameType.RESET_STREAM, 1, 0, 21 });
                QuicPacket.ParsedPacket packet;
                do {
                    packet = f.receive(500);
                    assertNotNull(packet, "expected protected CONNECTION_CLOSE");
                } while (packet.payload[0] != QuicFrameType.CONNECTION_CLOSE);
                assertEquals(QuicErrorCode.FINAL_SIZE_ERROR, QuicVarInt.decode(packet.payload, 1)[0]);
                assertEquals(20, f.transport.getFlowControl().getConnectionBytesReceived());
            }
        }
    }

    @Test
    public void stoppedUnidirectionalStreamFinishesWhenTheGapFills() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            byte[] bytes = new byte[4];
            f.transport.dispatchReceivedFrames(200, QuicDataFrames.encodeStream(3, 8, bytes, 0, 4, true));
            f.transport.dispatchReceivedFrames(201, QuicDataFrames.encodeStream(3, 0, bytes, 0, 4, false));
            f.transport.stopStreamReceive(3, 123, null);
            Set<Long> open = f.channel.getOpenStreams();
            assertEquals(Set.of(3L), open);
            assertThrows(UnsupportedOperationException.class, () -> open.remove(3L));
            f.transport.dispatchReceivedFrames(202, QuicDataFrames.encodeStream(3, 4, bytes, 0, 4, false));
            assertTrue(open.isEmpty(), "the read-only view must follow stream retirement");
            assertNull(f.transport.streamState(3));
            assertEquals(12, QuicReceiveCreditTestSupport.received(f.channel));
        }
    }

    @Test
    public void stoppedStreamKeepsOneFinalSizeAcrossLateDataAndReset() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            byte[] payload = new byte[10];
            f.transport.dispatchReceivedFrames(200, QuicDataFrames.encodeStream(1, 10, payload, 0, 10, false));
            f.transport.stopStreamReceive(1, 123, null);
            f.transport.dispatchReceivedFrames(201, QuicDataFrames.encodeStream(1, 20, payload, 0, 5, false));
            f.transport.dispatchReceivedFrames(202, new byte[] { QuicFrameType.RESET_STREAM, 1, 0, 25 });
            f.transport.dispatchReceivedFrames(203, QuicDataFrames.encodeStream(1, 0, payload, 0, 10, false));
            assertEquals(25, f.transport.getFlowControl().getConnectionBytesReceived());
            assertTrue(f.transport.isOpen());

            f.transport.dispatchReceivedFrames(204, QuicDataFrames.encodeStream(1, 26, payload, 0, 0, true));
            QuicPacket.ParsedPacket packet;
            do {
                packet = f.receive(500);
                assertNotNull(packet);
            } while (packet.payload[0] != QuicFrameType.CONNECTION_CLOSE);
            assertEquals(QuicErrorCode.FINAL_SIZE_ERROR, QuicVarInt.decode(packet.payload, 1)[0]);
            assertEquals(25, f.transport.getFlowControl().getConnectionBytesReceived());
        }
    }

    @Test
    public void duplicatesAfterStreamRetirementCannotReopenOrChargeCreditAgain() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            byte[] fin = QuicDataFrames.encodeStream(3, 0, new byte[] { 1, 2, 3 }, 0, 3, true);
            f.transport.dispatchReceivedFrames(200, fin);
            f.transport.dispatchReceivedFrames(201, fin);
            f.transport.dispatchReceivedFrames(202, new byte[] { QuicFrameType.RESET_STREAM, 3, 0, 3, QuicFrameType.STREAM_DATA_BLOCKED, 3, 3 });
            assertTrue(f.transport.isOpen());
            assertTrue(f.channel.getOpenStreams().isEmpty());
            assertNull(f.transport.streamState(3));
            assertEquals(3, f.transport.getFlowControl().getConnectionBytesReceived());
            assertThrows(IllegalStateException.class, () -> f.transport.registerStreamState(3, true));
            f.transport.dispatchReceivedFrames(203, new byte[] { QuicFrameType.RESET_STREAM, 3, 1, 4 });
            QuicPacket.ParsedPacket packet;
            do {
                packet = f.receive(500);
                assertNotNull(packet);
            } while (packet.payload[0] != QuicFrameType.CONNECTION_CLOSE);
            assertEquals(QuicErrorCode.FINAL_SIZE_ERROR, QuicVarInt.decode(packet.payload, 1)[0]);
        }
    }

    @Test
    public void retiredRangesMergeWithoutLosingHolesOrCrossingStreamTypes() {
        QuicRetiredStreams history = new QuicRetiredStreams();
        for (int type = 0; type < 4; type++) {
            for (int number : new int[] { 1, 3, 2, 0, 3 }) {
                history.add(number * 4L + type, 1);
            }
            assertFalse(history.contains(16 + type));
            for (int number = 0; number < 4; number++) {
                assertTrue(history.contains(number * 4L + type));
            }
        }
        for (int number = 4; number < 300; number++) {
            history.add(number * 4L, number);
        }
        assertTrue(history.contains(0));
        assertTrue(history.matchesFinalSize(0, 2, true));
        assertFalse(history.matchesFinalSize(299 * 4L, 2, true));
        assertTrue(history.matchesFinalSize(299 * 4L, 299, true));
        assertTrue(history.matchesFinalSize(299 * 4L, 200, false));
        assertFalse(history.matchesFinalSize(299 * 4L, 300, false));
        assertFalse(history.contains(299 * 4L + 1));
        long last = (1L << 62) - 1;
        history.add(last, 0);
        assertTrue(history.contains(last));
        assertFalse(history.contains(last - 4));
        assertEquals(1, history.retainedRangeCount(0));
        assertEquals(2, history.retainedRangeCount(3));
        history.clear();
        assertFalse(history.contains(0));
    }

    @Test
    public void olderCreditCannotBeSentAgainAfterAnIncrease() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            f.transport.registerStreamState(0, true);
            long limit = 1L << 40;
            for (byte type : new byte[] { QuicFrameType.MAX_DATA, QuicFrameType.MAX_STREAM_DATA, QuicFrameType.MAX_STREAMS_BIDI, QuicFrameType.MAX_STREAMS_UNI }) {
                int offset = type == QuicFrameType.MAX_STREAM_DATA ? 2 : 1;
                byte[] current = new byte[offset + QuicVarInt.encodedLength(limit)];
                current[0] = type;
                QuicVarInt.encodeTo(current, offset, limit);
                byte[] old = current.clone();
                QuicVarInt.encodeTo(old, offset, limit - 1);
                BasicFuture<QuicChannel> committed = new BasicFuture<>();
                f.transport.sendControlFrame(current, committed);
                committed.get(3, TimeUnit.SECONDS);
                synchronized (f.transport) {
                    long before = f.handshake.getLastSndAppPacketNumber();
                    BasicFuture<QuicChannel> superseded = new BasicFuture<>();
                    f.transport.sendControlFrame(old, superseded);
                    assertTrue(superseded.isDone());
                    assertNull(superseded.getCause());
                    assertEquals(before, f.handshake.getLastSndAppPacketNumber(), "frame type " + type);
                }
            }
        }
    }

    @Test
    public void staleStreamCreditCannotEnterSendHistoryAfterFinalSizeKnown() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            for (boolean reset : new boolean[] { false, true }) {
                int streamId = reset ? 5 : 1;
                byte[] terminal = reset ? new byte[] { QuicFrameType.RESET_STREAM, 5, 0, 20 } : QuicDataFrames.encodeStream(streamId, 20, new byte[0], 0, 0, true);
                f.transport.dispatchReceivedFrames(200 + streamId, terminal);
                synchronized (f.transport) {
                    int unacked = f.tracker().getUnackedCount();
                    BasicFuture<QuicChannel> result = new BasicFuture<>();
                    f.transport.sendControlFrame(QuicFlowControl.buildMaxStreamDataFrame(streamId, 1024), result);
                    assertTrue(result.isDone());
                    assertNull(result.getCause());
                    assertEquals(unacked, f.tracker().getUnackedCount());
                }
            }
        }
    }

    @Test
    public void closingConnectionReleasesGappedStreamBuffers() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            for (int streamId : new int[] { 1, 3 }) {
                byte[] tail = QuicDataFrames.encodeStream(streamId, 40, new byte[16], 0, 16, false);
                f.transport.dispatchReceivedFrames(200 + streamId, tail);
            }
            assertEquals(2, f.transport.retainedReassemblers());
            f.transport.close();
            assertEquals(0, f.transport.retainedReassemblers());
        }
    }

    @Test
    public void finAcknowledgementMustWaitForEarlierStreamDataToRetire() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            long id = f.channel.allocateUniStreamId();
            f.transport.registerStreamState(id, true);
            assertEquals(1, f.transport.sendStreamBytes(f.channel, id, new byte[] { 42 }, 0, 1, false));
            QuicPacket.ParsedPacket data = f.receive(500);
            assertNotNull(data);
            assertEquals(0, f.transport.sendStreamBytes(f.channel, id, new byte[0], 0, 0, true));
            QuicPacket.ParsedPacket fin = f.receive(500);
            assertNotNull(fin);
            assertTrue(QuicFrameType.streamFin(fin.payload[0]));
            f.transport.dispatchReceivedFrames(200, QuicControlFrames.buildAckFrame(fin.packetNumber, 0));
            assertTrue(f.channel.getOpenStreams().contains(id));
            f.transport.dispatchReceivedFrames(201, QuicControlFrames.buildAckFrame(data.packetNumber, 0));
            assertFalse(f.channel.getOpenStreams().contains(id));
        }
    }

    @Test
    public void deferredAckMeasuresDelayUntilTransmission() throws Throwable {
        try (Fixture f = new Fixture(30000, new SoTaskCaptureContext(), true, ProtectionFailure.NONE)) {
            // Keep the recovery task from sending a standalone ACK between the two writes.
            synchronized (f.transport) {
                QuicAckTracker tracker = f.transport.getAckTracker();
                tracker.onPacketReceived(100, true);
                byte[] large = QuicDataFrames.encodeStream(0, 0, new byte[1100], 0, 1100, false);
                assertTrue(f.transport.sendDataFrame(large, null) > 0);
                assertArrayEquals(large, f.receive(500).payload);
                long start = System.nanoTime();
                Thread.sleep(40);
                long minimumDelay = TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - start) - 8;
                assertTrue(f.transport.sendDataFrame(new byte[] { QuicFrameType.PING }, null) > 0);
                byte[] payload = f.receive(500).payload;
                assertEquals(QuicFrameType.ACK, payload[0]);
                QuicAckFrame ack = QuicAckFrames.decode(payload, 1, false);
                assertArrayEquals(new long[] { 100, 100 }, ack.getRanges().get(0));
                assertEquals(QuicFrameType.PING, payload[ack.getEnd()]);
                assertTrue(ack.delayMicros(3) >= minimumDelay, () -> "reported " + ack.delayMicros(3) + " us, expected at least " + minimumDelay);
            }
        }
    }

    @Test
    public void pendingAckFitsNextSmallPacketAfterFullPayload() throws Throwable {
        try (Fixture f = new Fixture(30000, new SoTaskCaptureContext(), true, ProtectionFailure.NONE)) {
            QuicAckTracker tracker = f.transport.getAckTracker();
            tracker.onPacketReceived(100, true);
            tracker.generateAckFrame();
            byte[] large = QuicDataFrames.encodeStream(0, 0, new byte[1100], 0, 1100, false);
            tracker.onPacketReceived(101, true);
            assertTrue(f.transport.sendDataFrame(large, null) > 0);
            assertTrue(f.transport.sendDataFrame(new byte[] { QuicFrameType.PING }, null) > 0);
            QuicPacket.ParsedPacket first = f.receive(500);
            assertNotNull(first);
            assertArrayEquals(large, first.payload);
            QuicPacket.ParsedPacket second = f.receive(500);
            assertNotNull(second);
            assertEquals(QuicFrameType.ACK, second.payload[0]);
            QuicAckFrame ack = QuicAckFrames.decode(second.payload, 1, false);
            assertArrayEquals(new long[] { 100, 101 }, ack.getRanges().get(0));
            assertEquals(QuicFrameType.PING, second.payload[ack.getEnd()]);
            assertFalse(tracker.hasPendingAck());
        }
    }

    @Test
    public void closeRetiresApplicationAckHistoryAndRejectsLatePackets() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), false, ProtectionFailure.NONE, 9)) {
            QuicAckTracker tracker = f.transport.getAckTracker();
            assertTrue(tracker.admit(10));
            tracker.onPacketReceived(10, true);
            tracker.ackSent(8, tracker.encodeAckFrame(false));
            f.transport.close();
            assertNull(tracker.encodeAckFrame(false));
            assertFalse(tracker.hasPendingAck());
            assertFalse(tracker.confirmAcks(java.util.List.of(new long[] { 8, 8 })));
            assertFalse(tracker.admit(11));
            tracker.onPacketReceived(11, true);
            assertFalse(tracker.hasPendingAck());
            assertEquals(10, tracker.getLargestReceivedPn());
        }
    }

    @Test
    public void closingAndDrainingRouteTimersRecheckDeadlineAfterSchedulerWakeup() {
        SocketAddress address = new InetSocketAddress("127.0.0.1", 31000);
        for (byte[] flight : new byte[][] { null, new byte[30] }) {
            QuicAsyncChannelHandshake.TerminalRoute route = new QuicAsyncChannelHandshake.TerminalRoute(1, address, flight, 1_000_000_000L);
            QuicCloseExpiry expiry = new QuicCloseExpiry(route.deadline);
            expiry.doWork(0);
            assertEquals(Integer.MAX_VALUE, expiry.getDelayTime());
            expiry.doWork(1);
            assertEquals(Integer.MAX_VALUE, expiry.getDelayTime());
            assertEquals(TimeUnit.MILLISECONDS, expiry.getDelayUnit());
        }
        QuicCloseExpiry expired = new QuicCloseExpiry(System.nanoTime());
        expired.doWork(1);
        assertEquals(0, expired.getDelayTime());
    }

    @Test
    public void closingResponseRetainsThreePtosBeyondOneSchedulerInterval() throws Exception {
        try (DatagramChannel udp = DatagramChannel.open(); DatagramChannel peer = DatagramChannel.open()) {
            peer.bind(new InetSocketAddress("127.0.0.1", 0));
            SocketAddress address = peer.getLocalAddress();
            long pto = 1_000_000_000L;
            QuicClosingResponse response = new QuicClosingResponse(address, new byte[30], pto);
            assertTrue(response.deadline - System.nanoTime() > TimeUnit.MILLISECONDS.toNanos(Integer.MAX_VALUE));
            assertTrue(response.reply(udp, address, 30, response.deadline - 1));
            assertFalse(response.reply(udp, address, 30, response.deadline));
            assertFalse(response.reply(udp, address, 30, response.deadline));
        }
    }

    @Test
    public void closingResponsesRespectAddressByteBudgetBackoffAndExpiry() throws Exception {
        try (DatagramChannel udp = DatagramChannel.open(); DatagramChannel peer = DatagramChannel.open()) {
            peer.bind(new InetSocketAddress("127.0.0.1", 0));
            SocketAddress path = peer.getLocalAddress();
            SocketAddress other = new InetSocketAddress("127.0.0.2", 31001);
            QuicClosingResponse response = new QuicClosingResponse(path, new byte[1200], 1000);
            long now = System.nanoTime();
            assertFalse(response.reply(udp, other, 1200, now));
            assertFalse(response.reply(udp, path, 399, now));
            assertTrue(response.reply(udp, path, 1, now));
            assertFalse(response.reply(udp, path, 400, now));
            assertTrue(response.reply(udp, path, 400, now));
            for (int i = 0; i < 3; i++) {
                assertFalse(response.reply(udp, path, 1200, now));
            }
            assertFalse(response.reply(udp, path, 1200, now + TimeUnit.SECONDS.toNanos(3)));
        }
    }

    @Test
    public void closeReasonBudgetAccountsForErrorCodeWidthAndWholeUtf8Characters() {
        for (int width : new int[] { 1, 2, 4, 8 }) {
            int limit = 1200 - 41 - 4 - width;
            String exact = "x".repeat(limit);
            assertSame(exact, QuicChannelAsync.boundedCloseReason(exact, width, 1));
            assertEquals(exact, QuicChannelAsync.boundedCloseReason(exact + "y", width, 1));
            for (int frameWidth : new int[] { 1, 2, 4, 8 }) {
                assertEquals(limit - frameWidth + 1, QuicChannelAsync.boundedCloseReason(exact + "y", width, frameWidth).length());
            }
            String prefix = "x".repeat(limit - 3);
            assertEquals(prefix, QuicChannelAsync.boundedCloseReason(prefix + "🙂", width, 1));
            assertEquals(prefix + "停", QuicChannelAsync.boundedCloseReason(prefix + "停🙂", width, 1));
        }
        assertEquals("", QuicChannelAsync.boundedCloseReason("", 1, 1));
    }

    @Test
    public void applicationCloseAcceptsZeroCodeAndEmptyReason() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            assertThrows(IllegalArgumentException.class, () -> f.channel.closeWithApplicationError(-1, null));
            f.channel.closeWithApplicationError(0, null).get(3, TimeUnit.SECONDS);
            byte[] frame = f.receive(500).payload;
            assertTrue(frame.length >= 3);
            assertArrayEquals(Arrays.copyOf(new byte[] { QuicFrameType.CONNECTION_CLOSE_APP, 0, 0 }, frame.length), frame);
        }
    }

    @Test
    public void datagramWriteEnqueuedAsPreviousTaskFinishesIsSent() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), false, ProtectionFailure.NONE, 9)) {
            CompletableFuture<Future<?>> second = new CompletableFuture<>();
            AtomicBoolean inject = new AtomicBoolean(true);
            QuicDatagramChannelAsync transport = new QuicDatagramChannelAsync(f.context.nextID(), f.channel, f.context) {
                @Override
                protected void asyncWrite(NetChannel channel, SoSndContext queue) {
                    if (!inject.get()) {
                        super.asyncWrite(channel, queue);
                        return;
                    }
                    super.asyncWrite(channel, new SoSndContext() {
                        @Override
                        public boolean tryStartWrite() {
                            return queue.tryStartWrite();
                        }

                        @Override
                        public boolean finishWrite() {
                            // Enqueue in the gap between the final empty check and releasing the writer.
                            if (queue.isEmpty() && inject.compareAndSet(true, false)) {
                                assertTrue(queue.isWriting());
                                second.complete(channel.sendData(ByteBuf.wrap(new byte[] { 42 })));
                            }
                            return queue.finishWrite();
                        }

                        @Override
                        public SoSndData peekData() {
                            return queue.peekData();
                        }

                        @Override
                        public SoSndData popData() {
                            return queue.popData();
                        }

                        @Override
                        public void purge(Throwable cause) {
                            queue.purge(cause);
                        }
                    });
                }
            };
            QuicDatagramChannel datagram = new QuicDatagramChannel(f.channel, transport, ctx -> {
            });
            assertThrows(java.util.concurrent.ExecutionException.class, () -> datagram.sendData(ByteBuf.wrap(new byte[10])).get(2, TimeUnit.SECONDS));
            second.get(2, TimeUnit.SECONDS).get(2, TimeUnit.SECONDS);
            assertArrayEquals(new byte[] { QuicFrameType.DATAGRAM_LEN, 1, 42 }, f.receive(1000).payload);
        }
    }

    @Test
    public void sendOnlyStreamCannotAdvertiseReceiveCredit() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            QuicStreamChannel stream = f.channel.newUniStreamAsync().get(3, TimeUnit.SECONDS);
            long packetNumber = f.handshake.getLastSndAppPacketNumber();
            assertThrows(IllegalStateException.class, () -> stream.sendMaxDataSize(2048));
            assertEquals(packetNumber, f.handshake.getLastSndAppPacketNumber());
        }
    }

    @Test
    public void streamInitializerSeesItsAssignedIdParentAndNegotiatedTls() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            QuicStreamChannelAsync transport = new QuicStreamChannelAsync(f.context.nextID(), 4, f.channel, f.context);
            AtomicBoolean configured = new AtomicBoolean();
            new QuicStreamChannel(f.channel, transport, ctx -> {
                QuicStreamChannel stream = (QuicStreamChannel) ctx.getChannel();
                assertSame(f.channel, stream.getParent());
                assertSame(f.channel.getSslContext(), stream.getSslContext());
                assertEquals(4, stream.getStreamId());
                assertEquals(1024, stream.getMaxDataSize());
                assertTrue(configured.compareAndSet(false, true));
            }, 1024);
            assertTrue(configured.get());
        }
    }

    @Test
    public void datagramSizeTracksPacketNumberWidthBeforeCheckingCongestion() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            while (f.handshake.getLastSndAppPacketNumber() < 254) {
                f.handshake.nextAppPacketNumber();
            }
            // No LEN: every byte after the type is application payload.
            byte[] frame = new byte[1200 - f.handshake.applicationPacketSize(100) + 100];
            frame[0] = QuicFrameType.DATAGRAM;
            assertEquals(1200, f.transport.sendDataFrame(frame, null));
            assertEquals(255, f.handshake.getLastSndAppPacketNumber());
            assertThrows(IllegalArgumentException.class, () -> f.transport.sendDataFrame(frame, null));
            assertEquals(255, f.handshake.getLastSndAppPacketNumber());
            assertEquals(1200, f.transport.sendDataFrame(Arrays.copyOf(frame, frame.length - 1), null));

            f.tracker().onPacketSent(1000, null, (int) f.transport.getCongestionControl().getCwnd(), true);
            assertThrows(IllegalArgumentException.class, () -> f.transport.sendDataFrame(frame, null));
            assertEquals(0, f.transport.sendDataFrame(Arrays.copyOf(frame, frame.length - 1), null));
            assertFalse(f.transport.isClosed());
        }
    }

    @Test
    public void datagramReceiveLimitIncludesTypeAndEncodedLength() throws Throwable {
        // Three bytes of payload use four bytes without LEN, or six with a two-byte LEN.
        int noLen = QuicFrameType.DATAGRAM;
        int withLen = QuicFrameType.DATAGRAM_LEN;
        byte[][] frames = { { (byte) noLen, 1, 2, 3 }, { (byte) withLen, 0x40, 3, 1, 2, 3 }, { (byte) noLen, 1, 2, 3, 4 }, { (byte) withLen, 4, 1 } };
        long[] limits = { 4, 5, 4, 4 };
        long[] errors = { 0, QuicErrorCode.PROTOCOL_VIOLATION, QuicErrorCode.PROTOCOL_VIOLATION, QuicErrorCode.FRAME_ENCODING_ERROR };
        for (int i = 0; i < frames.length; i++) {
            try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE, limits[i])) {
                f.transport.dispatchReceivedFrames(1, frames[i]);
                assertEquals(errors[i] != 0, f.transport.isClosed());
                if (errors[i] != 0) {
                    QuicPacket.ParsedPacket close = f.receive(500);
                    assertNotNull(close);
                    assertEquals(QuicFrameType.CONNECTION_CLOSE, close.payload[0]);
                    assertEquals(errors[i], QuicVarInt.decode(close.payload, 1)[0]);
                }
            }
        }
    }

    @Test
    public void applicationCryptoChecksWireLengthBeforeNarrowing() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            byte[] frame = ByteBuffer.allocate(11).put((byte) QuicFrameType.CRYPTO).put((byte) 0).put(QuicVarInt.encode((1L << 32) + 1)).put((byte) 4).array();
            f.transport.dispatchReceivedFrames(0, frame);
            assertTrue(f.transport.isClosed());
            QuicPacket.ParsedPacket close = f.receive(500);
            assertNotNull(close);
            assertEquals(QuicFrameType.CONNECTION_CLOSE, close.payload[0]);
            assertEquals(QuicErrorCode.FRAME_ENCODING_ERROR, QuicVarInt.decode(close.payload, 1)[0]);
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void idleConnectionExpiresPreviousKeysWithoutMorePackets() throws Throwable {
        SoTaskCaptureContext context = new SoTaskCaptureContext();
        try (Fixture f = new Fixture(30000, context, true, ProtectionFailure.NONE)) {
            f.tracker().onPacketSent(QuicSentPacketTracker.INITIAL, 0, null, 100, true, true);
            f.tracker().onAckReceived(QuicSentPacketTracker.INITIAL, Collections.singletonList(new long[] { 0, 0 }), -1);
            f.tracker().setApplicationAckDelay(150);
            long pto = f.tracker().getApplicationProbeTimeout();
            byte[] inOrder = f.peerPacket(1);
            byte[] reordered = f.peerPacket(2);
            byte[] tooLate = f.peerPacket(3);
            assertNotNull(f.handshake.decrypt1RttPacket(inOrder, 0, inOrder.length));
            f.peerKeys.sent(1, null);
            f.peerKeys.acknowledged(1);
            assertTrue(f.peerKeys.requestUpdate(pto));
            byte[] update = f.peerPacket(4);
            assertNotNull(f.handshake.decrypt1RttPacket(update, 0, update.length));
            assertNotNull(f.handshake.decrypt1RttPacket(reordered, 0, reordered.length));

            f.transport.startRecovery();
            assertNotNull(context.nextSubmission(), "idle registration");
            Future<?> recovery = context.nextSubmission();
            assertNotNull(recovery, "key expiry needs a recovery task");
            // The idle recovery task continues while the previous keys are retained and finishes on expiry.
            assertThrows(java.util.concurrent.TimeoutException.class, () -> recovery.get(20, TimeUnit.MILLISECONDS));
            recovery.get(3, TimeUnit.SECONDS);

            assertNull(f.handshake.decrypt1RttPacket(tooLate, 0, tooLate.length));
            assertFalse(f.transport.isClosed());
            assertNull(f.receive(50));
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fragmentedTlsKeyUpdateIsRejected() throws Throwable {
        try (Fixture f = new Fixture()) {
            f.transport.dispatchReceivedFrames(0, QuicControlFrames.buildCryptoFrame(0, new byte[] { 0x18 }));
            assertFalse(f.transport.isClosed());
            f.transport.dispatchReceivedFrames(1, QuicControlFrames.buildCryptoFrame(1, new byte[] { 0, 0, 1, 0 }));
            assertTrue(f.transport.isClosed());
            QuicPacket.ParsedPacket packet = f.receive(500);
            if (packet.payload[0] == QuicFrameType.ACK) {
                packet = f.receive(500);
            }

            assertEquals(QuicFrameType.CONNECTION_CLOSE, packet.payload[0]);
            assertEquals(QuicErrorCode.CRYPTO_ERROR_UNEXPECTED_MESSAGE, QuicVarInt.decode(packet.payload, 1)[0]);
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void tlsKeyUpdateFollowingAnotherMessageIsRejected() throws Throwable {
        try (Fixture f = new Fixture()) {
            f.transport.dispatchReceivedFrames(0, QuicControlFrames.buildCryptoFrame(0, new byte[] { 4, 0, 0, 2, 0x18, 0 }));
            assertFalse(f.transport.isClosed());
            f.transport.dispatchReceivedFrames(1, QuicControlFrames.buildCryptoFrame(6, new byte[] { 4, 0, 0, 1, 0, 0x18, 0, 0, 1, 0 }));
            assertTrue(f.transport.isClosed());
            QuicPacket.ParsedPacket packet = f.receive(500);
            if (packet.payload[0] == QuicFrameType.ACK) {
                packet = f.receive(500);
            }
            assertEquals(QuicErrorCode.CRYPTO_ERROR_UNEXPECTED_MESSAGE, QuicVarInt.decode(packet.payload, 1)[0]);
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void exhaustedConfidentialitySendsReservedCloseAndDestroysKeys() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.DATA)) {
            BasicFuture<QuicChannel> sent = new BasicFuture<>();
            assertEquals(0, f.transport.sendDataFrame(new byte[] { QuicFrameType.PING }, sent));
            assertEquals(QuicErrorCode.AEAD_LIMIT_REACHED, ((QuicException) sent.getCause()).getErrorCode());
            QuicPacket.ParsedPacket close = f.receive(500);
            assertNotNull(close);
            byte[] expected = { QuicFrameType.CONNECTION_CLOSE, (byte) QuicErrorCode.AEAD_LIMIT_REACHED, 0, 0 };
            assertArrayEquals(expected, close.payload);
            assertTrue(f.transport.isClosed());
            assertThrows(QuicException.class, () -> f.handshake.build1RttPacket(expected));
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void exhaustedIntegrityTerminatesWithoutSendingClose() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.ALL)) {
            BasicFuture<QuicChannel> sent = new BasicFuture<>();
            assertEquals(0, f.transport.sendDataFrame(new byte[] { QuicFrameType.PING }, sent));
            assertEquals(QuicErrorCode.AEAD_LIMIT_REACHED, ((QuicException) sent.getCause()).getErrorCode());
            assertTrue(f.transport.isClosed());
            assertNull(f.receive(100));
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void throwingSendObserverDoesNotDiscardFollowingStreamData() throws Throwable {
        try (Fixture f = new Fixture()) {
            f.tracker().onPacketSent(999, null, (int) f.transport.getCongestionControl().getCwnd(), true);
            f.transport.registerStreamState(0, true);
            QuicStreamChannelAsync async = new QuicStreamChannelAsync(f.context.nextID(), 0, f.channel, f.context);
            QuicStreamChannel stream = new QuicStreamChannel(f.channel, async, c -> {
            }, 100000);
            Future<?> first = stream.sendData(net.hasor.neta.bytebuf.ByteBuf.wrap(new byte[] { 42 }));
            first.onCompleted(done -> {
                throw new AssertionError("observer failure");
            });
            Future<?> second = stream.sendData(net.hasor.neta.bytebuf.ByteBuf.wrap(new byte[] { 43 }));
            f.transport.dispatchReceivedFrames(0, QuicControlFrames.buildAckFrame(999, 0));
            second.get(2, TimeUnit.SECONDS);

            assertNotNull(f.receive(500));
            assertNotNull(f.receive(500));
            async.close();
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void streamChunksAdvanceOffsetsOnlyAfterSendAndFinFollowsData() throws Throwable {
        assertStreamChunks(false);
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rawStreamChunksAdvanceOffsetsOnlyAfterSendAndFinFollowsData() throws Throwable {
        assertStreamChunks(true);
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void rawAndEncodedStreamDataShareOffsetsWhileRawBypassesPipeline() throws Throwable {
        try (Fixture f = new Fixture()) {
            f.tracker().onPacketSent(999, null, (int) f.transport.getCongestionControl().getCwnd(), true);
            f.transport.registerStreamState(0, true);
            QuicStreamChannelAsync async = new QuicStreamChannelAsync(f.context.nextID(), 0, f.channel, f.context);
            ProtoHandler<Integer, ByteBuf> encoder = (context, src, dst) -> {
                while (src.hasMore() && dst.hasSlot()) {
                    dst.offerMessage(ByteBuf.wrap(new byte[] { (byte) (src.takeMessage() + 10) }));
                }
                return ProtoStatus.Next;
            };
            QuicStreamChannel stream = new QuicStreamChannel(f.channel, async, c -> c.addLastEncoder("encode", encoder), 100000);
            byte[] content = { 1, 2 };
            Future<QuicChannel> first = stream.sendRawData(content);
            java.util.Arrays.fill(content, (byte) 0);
            Future<?> second = stream.sendData(3);
            Future<QuicChannel> third = stream.sendRawData(new byte[] { 4 });
            assertFalse(first.isDone());
            assertFalse(third.isDone());
            f.transport.dispatchReceivedFrames(0, QuicControlFrames.buildAckFrame(999, 0));
            assertSame(f.channel, first.get(2, TimeUnit.SECONDS));
            second.get(2, TimeUnit.SECONDS);

            assertSame(f.channel, third.get(2, TimeUnit.SECONDS));
            assertArrayEquals(new byte[] { 0x0a, 0, 2, 1, 2 }, f.receive(500).payload);
            assertArrayEquals(new byte[] { 0x0e, 0, 2, 1, 13 }, f.receive(500).payload);
            assertArrayEquals(new byte[] { 0x0e, 0, 3, 1, 4 }, f.receive(500).payload);
            async.close();
            assertArrayEquals(new byte[] { 0x0f, 0, 4, 0 }, f.receive(500).payload);
            synchronized (f.transport) {
                long packetNumber = f.handshake.getLastSndAppPacketNumber();
                Future<QuicChannel> closed = stream.sendRawData(new byte[] { 5 });
                assertTrue(closed.isDone());
                assertNotNull(closed.getCause());
                assertEquals(packetNumber, f.handshake.getLastSndAppPacketNumber());
            }
        }
    }

    @Test
    public void payloadlessFinFollowsTheLastStreamChunk() throws Throwable {
        try (Fixture f = new Fixture()) {
            f.transport.registerStreamState(0, true);
            QuicStreamChannelAsync async = new QuicStreamChannelAsync(f.context.nextID(), 0, f.channel, f.context);
            QuicStreamChannel stream = new QuicStreamChannel(f.channel, async, c -> {
            }, 100000);

            stream.sendRawData(new byte[] { 42 }).get(2, TimeUnit.SECONDS);
            assertArrayEquals(new byte[] { 0x0a, 0, 1, 42 }, f.receive(500).payload);
            stream.sendData(QuicMessage.of(null, true)).get(2, TimeUnit.SECONDS);
            assertArrayEquals(new byte[] { 0x0f, 0, 1, 0 }, f.receive(500).payload);
            assertTrue(async.isOutputShutdown());
            async.close();
        }
    }

    private void assertStreamChunks(boolean raw) throws Throwable {
        try (Fixture f = new Fixture()) {
            f.transport.registerStreamState(0, true);
            QuicStreamChannelAsync async = new QuicStreamChannelAsync(f.context.nextID(), 0, f.channel, f.context);
            QuicStreamChannel stream = new QuicStreamChannel(f.channel, async, c -> {
            }, 100000);
            f.recordStreamWrites = true;
            Future<?> sent = raw ? stream.sendRawData(new byte[2500]) : stream.sendData(net.hasor.neta.bytebuf.ByteBuf.wrap(new byte[2500]));
            sent.get(2, TimeUnit.SECONDS);
            Map<Long, Long> sentOffsets;
            synchronized (f.handshake) {
                f.recordStreamWrites = false;
                sentOffsets = new LinkedHashMap<>(f.sentStreamOffsets);
            }
            var packets = new TreeMap<Long, QuicPacket.ParsedPacket>();
            List<Long> arrivalOrder = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                var received = f.receive(500);
                assertNotNull(received, () -> "Sent PN/offset " + sentOffsets + ", received PN order " + arrivalOrder);
                arrivalOrder.add(received.packetNumber);
                assertNull(packets.put(received.packetNumber, received), () -> "Duplicate packet in UDP arrival order " + arrivalOrder);
            }
            assertEquals(List.of(0L, 1000L, 2000L), new ArrayList<>(sentOffsets.values()));
            assertEquals(sentOffsets.keySet(), packets.keySet(), () -> "UDP arrival order " + arrivalOrder);
            int i = 0;
            for (var packet : packets.values()) {
                byte[] frame = packet.payload;
                int pos = 1 + (int) QuicVarInt.decode(frame, 1)[1];
                long offset = 0;
                if ((frame[0] & QuicFrameType.STREAM_OFF_BIT) != 0) {
                    long[] decoded = QuicVarInt.decode(frame, pos);
                    offset = decoded[0];
                    pos += (int) decoded[1];
                }

                assertEquals(i * 1000L, offset);
                assertEquals(i == 2 ? 500 : 1000, QuicVarInt.decode(frame, pos)[0]);
                assertEquals(0, frame[0] & QuicFrameType.STREAM_FIN_BIT);
                i++;
            }
            async.close();
            byte[] fin = f.receive(500).payload;
            assertEquals(QuicFrameType.STREAM_FIN_BIT, fin[0] & QuicFrameType.STREAM_FIN_BIT);
            assertEquals(2500, QuicVarInt.decode(fin, 2)[0]);
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closingBlockedStreamDoesNotCommitUnsentOffset() throws Throwable {
        assertBlockedStreamClose(false);
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closingBlockedRawStreamDoesNotCommitUnsentOffset() throws Throwable {
        assertBlockedStreamClose(true);
    }

    private void assertBlockedStreamClose(boolean raw) throws Throwable {
        try (Fixture f = new Fixture()) {
            f.tracker().onPacketSent(999, null, (int) f.transport.getCongestionControl().getCwnd(), true);
            f.transport.registerStreamState(0, true);
            QuicStreamChannelAsync async = new QuicStreamChannelAsync(f.context.nextID(), 0, f.channel, f.context);
            QuicStreamChannel stream = new QuicStreamChannel(f.channel, async, c -> {
            }, 100000);
            Future<?> sending = raw ? stream.sendRawData(new byte[2500]) : stream.sendData(net.hasor.neta.bytebuf.ByteBuf.wrap(new byte[2500]));
            Thread.sleep(30);
            assertFalse(sending.isDone());
            async.close();
            try {
                sending.get(2, TimeUnit.SECONDS);
                fail("unsent body completed successfully");
            } catch (java.util.concurrent.ExecutionException expected) {
            }
            f.transport.dispatchReceivedFrames(0, QuicControlFrames.buildAckFrame(999, 0));
            byte[] fin = f.receive(500).payload;
            assertEquals(QuicFrameType.STREAM_BASE | QuicFrameType.STREAM_LEN_BIT | QuicFrameType.STREAM_FIN_BIT, fin[0]);
            assertEquals(0, QuicVarInt.decode(fin, 2)[0]);
        }
    }

    @Test
    public void unidirectionalInputShutdownOnlyStopsTheReceiveSide() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            f.transport.registerStreamState(3, true);
            QuicStreamChannelAsync sender = new QuicStreamChannelAsync(f.context.nextID(), 2, f.channel, f.context);
            QuicStreamChannelAsync receiver = new QuicStreamChannelAsync(f.context.nextID(), 3, f.channel, f.context);
            assertFalse(sender.supportsInputShutdown());
            assertThrows(UnsupportedOperationException.class, sender::shutdownInput);
            assertTrue(receiver.supportsInputShutdown());
            receiver.shutdownInput().get(3, TimeUnit.SECONDS);
            byte[] stop = { QuicFrameType.STOP_SENDING, 3, 0 };
            byte[] packet = f.receive(500).payload;
            assertTrue(packet.length >= stop.length);
            assertArrayEquals(Arrays.copyOf(stop, packet.length), packet);
            assertTrue(receiver.isInputShutdown());
            assertFalse(receiver.isOutputShutdown());
        }
    }

    @Test
    public void unidirectionalOutputShutdownOnlyFinishesTheSendSide() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            f.transport.registerStreamState(2, true);
            QuicStreamChannelAsync sender = new QuicStreamChannelAsync(f.context.nextID(), 2, f.channel, f.context);
            QuicStreamChannelAsync receiver = new QuicStreamChannelAsync(f.context.nextID(), 3, f.channel, f.context);
            assertFalse(receiver.supportsOutputShutdown());
            assertThrows(UnsupportedOperationException.class, receiver::shutdownOutput);
            assertTrue(sender.supportsOutputShutdown());
            sender.shutdownOutput();
            sender.shutdownOutput();
            assertTrue(sender.isOutputShutdown());
            byte[] fin = QuicDataFrames.encodeStream(2, 0, new byte[0], 0, 0, true);
            byte[] packet = f.receive(500).payload;
            assertTrue(packet.length >= fin.length);
            assertArrayEquals(Arrays.copyOf(fin, packet.length), packet, "FIN followed only by PADDING");
            assertFalse(receiver.isOutputShutdown());
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void queuedControlsHaveBoundedAdmissionAndFailTogetherOnClose() throws Throwable {
        try (Fixture f = new Fixture()) {
            f.tracker().onPacketSent(999, null, (int) f.transport.getCongestionControl().getCwnd(), true);
            java.util.List<Future<QuicChannel>> pending = new java.util.ArrayList<>();
            synchronized (f.transport) {
                for (int i = 0; i < 256; i++) {
                    Future<QuicChannel> sent = f.channel.sendMaxDataSize(2000000 + i);
                    assertFalse(sent.isDone());
                    pending.add(sent);
                }
            }
            Future<QuicChannel> rejected = f.channel.sendMaxDataSize(3000000);
            assertTrue(rejected.isDone());
            assertNotNull(rejected.getCause());
            assertFalse(f.transport.isOpen());
            for (Future<?> future : pending) {
                assertTrue(future.isDone());
                assertNotNull(future.getCause());
            }
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void canceledControlIsNotSentAfterWindowReopens() throws Throwable {
        try (Fixture f = new Fixture()) {
            f.tracker().onPacketSent(999, null, (int) f.transport.getCongestionControl().getCwnd(), true);
            Future<QuicChannel> pending = f.channel.sendMaxDataSize(2000000);
            pending.cancel();
            f.transport.dispatchReceivedFrames(0, QuicControlFrames.buildAckFrame(999, 0));
            QuicPacket.ParsedPacket packet = f.receive(100);
            assertNull(packet, () -> "unexpected payload after cancellation: " + QuicCrypto.bytesToHex(packet.payload));
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellationBeforeAckOpensWindowCannotUseStaleFutureSnapshot() throws Throwable {
        try (Fixture f = new Fixture()) {
            f.tracker().onPacketSent(999, null, (int) f.transport.getCongestionControl().getCwnd(), true);
            CountDownLatch checkedFuture = new CountDownLatch(1);
            CountDownLatch resumeRecovery = new CountDownLatch(1);
            AtomicBoolean firstCheck = new AtomicBoolean(true);
            AtomicLong recoveryThreadId = new AtomicLong();
            BasicFuture<QuicChannel> pending = new BasicFuture<>() {
                @Override
                public boolean isDone() {
                    boolean snapshot = super.isDone();
                    if (!snapshot && Thread.holdsLock(f.transport) && firstCheck.compareAndSet(true, false)) {
                        recoveryThreadId.set(Thread.currentThread().getId());
                        checkedFuture.countDown();
                        try {
                            if (!resumeRecovery.await(5, TimeUnit.SECONDS)) {
                                throw new AssertionError("recovery was not released");
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                    }
                    return snapshot;
                }
            };
            CompletableFuture<Void> ackFinished = new CompletableFuture<>();
            Thread ackThread = new Thread(() -> {
                try {
                    f.transport.dispatchReceivedFrames(0, QuicControlFrames.buildAckFrame(999, 0));
                    ackFinished.complete(null);
                } catch (Throwable e) {
                    ackFinished.completeExceptionally(e);
                }
            }, "quic-cancel-window-ack");
            // Recovery can take the connection monitor before the submitting thread returns.
            CompletableFuture<Void> submitted = CompletableFuture.runAsync(() -> f.transport.sendControlFrame(QuicFlowControl.buildMaxDataFrame(2000000), pending));
            try {
                assertTrue(checkedFuture.await(2, TimeUnit.SECONDS), "recovery must capture the uncancelled future");
                assertTrue(pending.cancel());
                ackThread.start();

                // Both implementations block on this monitor, but only the old path has already freed the window.
                boolean ackWaitingForConnection = false;
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                while (System.nanoTime() < deadline) {
                    ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(ackThread.getId());
                    if (info != null && info.getThreadState() == Thread.State.BLOCKED && info.getLockInfo() != null && info.getLockInfo().getIdentityHashCode() == System.identityHashCode(f.transport) && info.getLockOwnerId() == recoveryThreadId.get()) {
                        ackWaitingForConnection = true;
                        break;
                    }
                    Thread.yield();
                }
                assertTrue(ackWaitingForConnection, "ACK processing must reach the connection monitor");
                resumeRecovery.countDown();
                ackFinished.get(2, TimeUnit.SECONDS);

                deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(100);
                do {
                    QuicPacket.ParsedPacket packet = f.receive(Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())));
                    if (packet == null) {
                        break;
                    }
                    assertNotEquals(QuicFrameType.MAX_DATA, QuicVarInt.decode(packet.payload, 0)[0], () -> "cancelled MAX_DATA reached UDP: " + QuicCrypto.bytesToHex(packet.payload));
                } while (System.nanoTime() < deadline);
                assertTrue(pending.isCancelled());
            } finally {
                resumeRecovery.countDown();
                submitted.get(2, TimeUnit.SECONDS);
                ackThread.join(2000);
                assertFalse(ackThread.isAlive(), "ACK thread must terminate");
            }
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ptoCanProbePastWindowWithoutReleasingFlightAccounting() throws Throwable {
        try (Fixture f = new Fixture()) {
            long window = f.transport.getCongestionControl().getCwnd();
            f.tracker().onPacketSent(999, null, (int) window, true);
            f.transport.startRecovery();
            QuicPacket.ParsedPacket probe = f.receive(2500);
            assertNotNull(probe);
            assertEquals(QuicFrameType.PING, probe.payload[0]);
            assertTrue(f.tracker().getBytesInFlight() > window);
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ordinaryPacketCannotExceedRemainingCongestionWindow() throws Throwable {
        try (Fixture f = new Fixture()) {
            long window = f.transport.getCongestionControl().getCwnd();
            f.tracker().onPacketSent(999, null, (int) window - 1, true);

            assertEquals(0, f.transport.sendDataFrame(new byte[] { 1 }, null), "one remaining byte cannot admit a whole packet");
            assertEquals(window - 1, f.tracker().getBytesInFlight());
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void packetFittingWindowExactlyDoesNotWaitOrAllocateAnotherPacketNumber() throws Throwable {
        try (Fixture f = new Fixture()) {
            int size = f.handshake.applicationPacketSize(1);
            long window = f.transport.getCongestionControl().getCwnd();
            f.tracker().onPacketSent(999, null, (int) window - size, true);
            assertEquals(size, f.transport.sendDataFrame(new byte[] { 1 }, null));
            long pn = f.handshake.getLastSndAppPacketNumber();
            assertEquals(0, f.transport.sendDataFrame(new byte[] { 1 }, null));
            assertEquals(pn, f.handshake.getLastSndAppPacketNumber());
            assertEquals(window, f.tracker().getBytesInFlight());
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void controlFrameWaitsForWindowAndCompletesAfterSend() throws Throwable {
        try (Fixture f = new Fixture()) {
            f.tracker().onPacketSent(999, null, (int) f.transport.getCongestionControl().getCwnd(), true);
            Future<QuicChannel> sent = f.channel.sendMaxDataSize(2000000);
            assertFalse(sent.isDone(), "control frame must wait instead of overrunning cwnd");
            f.transport.dispatchReceivedFrames(0, QuicControlFrames.buildAckFrame(999, 0));
            sent.get(2, TimeUnit.SECONDS);
            assertNotNull(f.receive(500));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    public void closePaddingUsesOnlyAvailableWindow(boolean fits) throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE)) {
            int minimum = f.handshake.minimumResetTriggerSize();
            int allowance = fits ? minimum : minimum - 1;
            byte[] close = { QuicFrameType.CONNECTION_CLOSE, 0, 0, 0 };
            f.handshake.useRemoteApplicationCid(new byte[] { 9 });
            int unpadded = f.handshake.applicationPacketSize(close.length);
            assertTrue(unpadded < minimum);
            QuicSentPacketTracker tracker = f.tracker();
            int charge = (int) tracker.sendAllowance(null) - allowance;
            tracker.onPacketSent(QuicSentPacketTracker.APPLICATION, f.handshake.nextAppPacketNumber(), null, charge, true, true);
            TimeUnit.NANOSECONDS.sleep(tracker.pacingDelayNanos(minimum, null));
            synchronized (f.transport) {
                long before = tracker.getBytesInFlight();
                assertEquals(fits ? minimum : unpadded, f.transport.sendDataFrame(close, null));
                assertEquals(before + (fits ? minimum : 0), tracker.getBytesInFlight());
            }
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void ackOnlyPacketBypassesFullWindowWithoutIncreasingFlight() throws Throwable {
        try (Fixture f = new Fixture()) {
            long window = f.transport.getCongestionControl().getCwnd();
            f.tracker().onPacketSent(999, null, (int) window, true);

            assertTrue(f.transport.sendDataFrame(QuicControlFrames.buildAckFrame(0, 0), null) > 0);
            assertEquals(window, f.tracker().getBytesInFlight());
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void idleExpiryWithoutIncomingPacketsClosesSilently() throws Throwable {
        try (Fixture f = new Fixture(20)) {
            f.tracker().onPacketSent(QuicSentPacketTracker.INITIAL, 100, null, 100, true, true);
            f.tracker().onAckReceived(QuicSentPacketTracker.INITIAL, Collections.singletonList(new long[] { 100, 100 }), -1);
            f.transport.startRecovery();

            assertNull(f.receive(500), "idle expiration must not emit CONNECTION_CLOSE");
            assertFalse(f.transport.isOpen(), "idle deadline requires no inbound trigger");
            assertEquals(0, f.tracker().getBytesInFlight());
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void explicitCloseCancelsPendingIdleAndRecoveryRegistrations() throws Throwable {
        SoTaskCaptureContext context = new SoTaskCaptureContext();
        try (Fixture f = new Fixture(30000, context, true, ProtectionFailure.NONE)) {
            synchronized (f.transport) {
                f.tracker().onPacketSent(1, null, 100, true);
                f.transport.startRecovery();
                Future<?> idle = context.nextSubmission();
                assertNotNull(idle);
                assertFalse(idle.isDone());
                Future<?> recovery = context.nextSubmission();
                assertNotNull(recovery);
                assertFalse(recovery.isDone());
                f.transport.close();

                assertTrue(idle.isCancelled());
                assertTrue(recovery.isCancelled());
                assertEquals(0, f.tracker().getBytesInFlight());
                assertFalse(f.transport.isOpen());
            }
        }
    }

    @Test
    @Timeout(value = 8000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void applicationTailIsProbedWithoutInboundTraffic() throws Throwable {
        try (Fixture f = new Fixture()) {
            byte[] stream = { 0x0a, 0, 3, 4, 5, 6 };
            assertTrue(f.transport.sendDataFrame(stream, null) > 0);
            QuicPacket.ParsedPacket first = f.receive(500);
            QuicPacket.ParsedPacket probe = f.receive(2500);
            assertNotNull(probe, "PTO requires an autonomous callback");
            assertTrue(probe.packetNumber > first.packetNumber);
            assertArrayEquals(stream, probe.payload);
        }
    }

    @Test
    public void closeFailsPingAndReleasesSendHistory() throws Throwable {
        try (Fixture f = new Fixture()) {
            Future<Long> ping = f.channel.ping();
            assertFalse(ping.isDone());
            f.transport.close();

            assertTrue(ping.isDone(), "unbounded PING must terminate on close");
            assertNotNull(ping.getCause());
            assertEquals(0, f.transport.getPendingPingCount());
            assertEquals(0, f.tracker().getUnackedCount());
            assertEquals(0, f.tracker().getBytesInFlight());
        }
    }

    @Test
    public void maxDataWakesBothStreamsWhenAWriterListenerThrows() throws Throwable {
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE, 0, c -> {
        }, init -> init.setPeerMaxData(0))) {
            f.transport.dispatchReceivedFrames(200, new byte[] { QuicFrameType.MAX_STREAM_DATA, 1, 42, QuicFrameType.MAX_STREAM_DATA, 5, 42 });
            Future<Void> first = f.transport.awaitStreamCredit(1);
            Future<Void> second = f.transport.awaitStreamCredit(5);
            assertNotNull(first);
            assertNotNull(second);
            for (Future<Void> waiting : java.util.List.of(first, second)) {
                waiting.onFinal(ignored -> {
                    throw new AssertionError("write resubmission failed");
                });
            }
            f.transport.dispatchReceivedFrames(201, QuicFlowControl.buildMaxDataFrame(128));
            assertTrue(first.isDone() && second.isDone(), "each eligible waiter must receive its credit notification");
            assertTrue(f.transport.isOpen());
        }
    }

    @Test
    public void writerListenerFailureDoesNotInterruptConnectionCleanup() throws Throwable {
        try (Fixture f = new Fixture()) {
            Future<Long> ping = f.channel.ping();
            QuicCleanupPeerSupport.closeWithThrowingWriterListener(f.channel);
            assertTrue(ping.isDone());
            assertNotNull(ping.getCause());
            assertEquals(0, f.tracker().getBytesInFlight());
            assertFalse(f.local.isOpen());
        }
    }

    @Test
    public void timerListenerFailureDoesNotInterruptConnectionCleanup() throws Throwable {
        SoTaskCaptureContext context = new SoTaskCaptureContext();
        try (Fixture f = new Fixture(30000, context, true, ProtectionFailure.NONE)) {
            Future<Long> ping = f.channel.ping();
            Future<?> idle = context.nextSubmission();
            Future<?> recovery = context.nextSubmission();
            assertNotNull(idle);
            assertNotNull(recovery);
            idle.onFinal(ignored -> {
                throw new AssertionError("idle listener");
            });
            recovery.onFinal(ignored -> {
                throw new AssertionError("recovery listener");
            });
            // Keep the recovery task pending until close cancels it. Otherwise it can
            // observe the closed connection and finish normally before cancellation.
            synchronized (f.transport) {
                f.transport.close();
            }
            assertTrue(idle.isCancelled());
            assertTrue(recovery.isCancelled());
            assertTrue(ping.isDone());
            assertNotNull(ping.getCause());
            assertFalse(f.local.isOpen());
        }
    }

    @Test
    public void writerCleanupObservesRetiredActivePath() throws Throwable {
        try (Fixture f = new Fixture()) {
            QuicPathValidator path = f.transport.getPathValidator();
            BasicFuture<Long> validation = new BasicFuture<>();
            path.initiateChallenge(validation, 1000);
            assertTrue(path.hasPendingChallenge());
            AtomicBoolean retired = new AtomicBoolean();
            QuicCleanupPeerSupport.onWriterCleanup(f.channel, () -> {
                retired.set(!path.hasPendingChallenge());
                path.checkTimeouts(System.nanoTime() + TimeUnit.MINUTES.toNanos(1));
            });
            f.transport.close();
            assertTrue(retired.get());
            assertTrue(validation.isDone());
            assertInstanceOf(net.hasor.neta.channel.SoCloseException.class, validation.getCause());
        }
    }

    @Test
    public void pathListenerFailureDoesNotInterruptConnectionCleanup() throws Throwable {
        try (Fixture f = new Fixture()) {
            Future<Long> ping = f.channel.ping();
            QuicPathValidator validator = f.transport.getPathValidator();
            BasicFuture<Long> validation = new BasicFuture<>();
            validation.onFinal(ignored -> {
                throw new AssertionError("path listener");
            });
            validator.initiateChallenge(validation, 1000);
            assertTrue(validator.hasPendingChallenge());
            f.transport.close();
            assertTrue(validation.isDone());
            assertTrue(ping.isDone());
            assertNotNull(ping.getCause());
            assertEquals(0, f.tracker().getBytesInFlight());
            assertFalse(f.local.isOpen());
        }
    }

    @Test
    public void failedUdpSendDoesNotRemainInFlight() throws Throwable {
        try (Fixture f = new Fixture()) {
            f.local.close();
            assertEquals(0, f.transport.sendDataFrame(new byte[] { 1 }, null));
            assertEquals(0, f.tracker().getUnackedCount());
            assertEquals(0, f.tracker().getBytesInFlight());
        }
    }

    @Test
    public void datagramIsAckElicitingButNeverRetainedForRetransmission() throws Throwable {
        try (Fixture f = new Fixture(30000, new SoTaskCaptureContext(), true, ProtectionFailure.NONE)) {
            synchronized (f.transport) {
                byte[] datagram = { QuicFrameType.DATAGRAM_LEN, 1, 42 };
                int sent = f.transport.sendDataFrame(datagram, null);
                assertTrue(sent > 0);
                assertArrayEquals(datagram, Arrays.copyOf(f.receive(500).payload, datagram.length));
                assertEquals(sent, f.tracker().getBytesInFlight());
                assertNull(f.tracker().getProbePayload(QuicSentPacketTracker.APPLICATION));
                long original = f.handshake.getLastSndAppPacketNumber();
                for (int i = 0; i < 3; i++) {
                    assertTrue(f.transport.sendDataFrame(new byte[] { QuicFrameType.PING }, null) > 0);
                }
                long window = f.tracker().getCongestionControl().getCwnd();
                QuicSentPacketTracker.AckResult result = f.tracker().onAckReceived(QuicSentPacketTracker.APPLICATION, Collections.singletonList(new long[] { original + 3, original + 3 }), -1);
                assertTrue(result.lostPayloads.isEmpty());
                assertTrue(f.tracker().getCongestionControl().getCwnd() < window);
            }
        }
    }

    @Test
    public void ackOnlyPayloadIsNotRetainedForRecovery() throws Throwable {
        try (Fixture f = new Fixture()) {
            f.transport.sendDataFrame(QuicControlFrames.buildAckFrame(0, 0), null);
            long first = f.handshake.getLastSndAppPacketNumber();
            for (int i = 0; i < 4; i++)
                f.transport.sendDataFrame(new byte[] { 1 }, null);
            QuicSentPacketTracker.AckResult result = f.tracker().onAckReceived(QuicSentPacketTracker.APPLICATION, Collections.singletonList(new long[] { first + 4, first + 4 }), -1);
            assertTrue(result.lostPayloads.isEmpty(), "ACK/PING payloads must not be replayed as lost data");
        }
    }

    @Test
    public void acknowledgmentOfProbeStopsOtherCopiesOfItsData() throws Exception {
        AtomicLong now = new AtomicLong(1000);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        byte[] data = { 0x0a, 0, 1, 42 };
        tracker.onPacketSent(0, data, 100, true);
        tracker.onPacketSent(1, data, 100, true);
        now.set(1100);
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, Collections.singletonList(new long[] { 1, 1 }), -1);
        assertNull(tracker.getProbePayload(QuicSentPacketTracker.APPLICATION), "acknowledged data must not be probed again");
        now.set(1200);

        assertTrue(tracker.onLossTimeout(QuicSentPacketTracker.APPLICATION).lostPayloads.isEmpty());
        assertEquals(0, tracker.getBytesInFlight());
    }

    @Test
    public void timeThresholdLossSuppressesPtoUntilHandled() throws Exception {
        AtomicLong now = new AtomicLong(1000);
        QuicSentPacketTracker tracker = new QuicSentPacketTracker(now::get);
        tracker.onPacketSent(0, new byte[] { 1 }, 100, true);
        tracker.onPacketSent(1, new byte[] { 2 }, 100, true);
        now.set(1100);
        tracker.onAckReceived(QuicSentPacketTracker.APPLICATION, Collections.singletonList(new long[] { 1, 1 }), -1);
        now.set(1600);

        assertFalse(tracker.isPtoExpired());
        assertEquals(1, tracker.onLossTimeout(QuicSentPacketTracker.APPLICATION).lostPayloads.size());
        assertFalse(tracker.isPtoExpired());
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void delayedAckDoesNotNeedAnotherInboundPacket() throws Throwable {
        try (Fixture f = new Fixture()) {
            f.handshake.updateMaxAppPacketNumber(0);
            f.transport.dispatchReceivedFrames(0, new byte[] { 1 });
            assertNotNull(f.receive(500));
            f.handshake.updateMaxAppPacketNumber(1);
            f.transport.dispatchReceivedFrames(1, new byte[] { 1 });
            QuicPacket.ParsedPacket ack = f.receive(500);
            assertNotNull(ack, "delayed ACK must have a timer");
            assertEquals(QuicFrameType.ACK, ack.payload[0]);
            assertEquals(1, QuicAckFrames.decodeRanges(ack.payload, 1).get(0)[1]);
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void reorderedPacketIsAcknowledgedByItsOwnNumber() throws Throwable {
        try (Fixture f = new Fixture()) {
            f.handshake.updateMaxAppPacketNumber(10);
            f.transport.dispatchReceivedFrames(10, new byte[] { 1 });
            assertNotNull(f.receive(500));
            f.handshake.updateMaxAppPacketNumber(5);
            f.transport.dispatchReceivedFrames(5, new byte[] { 1 });
            QuicPacket.ParsedPacket ack = f.receive(500);
            assertNotNull(ack);
            assertTrue(QuicAckFrames.decodeRanges(ack.payload, 1).stream().anyMatch(range -> range[0] <= 5 && range[1] >= 5));
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void recoveryAndInboundDeliveryDoNotEmitStaleDuplicateAcks() throws Throwable {
        try (Fixture f = new Fixture()) {
            // A gap makes each of these 256 packets immediately eligible for an ACK.
            for (int packetNumber = 0; packetNumber < 512; packetNumber += 2) {
                f.handshake.updateMaxAppPacketNumber(packetNumber);
                f.transport.dispatchReceivedFrames(packetNumber, new byte[] { 1 });
                QuicPacket.ParsedPacket ack = f.receive(500);
                assertNotNull(ack);
                assertEquals(QuicFrameType.ACK, ack.payload[0]);
                assertEquals(packetNumber, QuicAckFrames.decodeRanges(ack.payload, 1).get(0)[1]);
            }
            assertNull(f.receive(50), "consumed ACK must not be emitted again");
        }
    }

    @Test
    public void pingWaitsForPathCreditThenCompletesOnAck() throws Throwable {
        try (Fixture f = new Fixture()) {
            var budget = f.transport.getPathValidator();
            budget.prepareMigrationStart(null, false);
            var ping = f.channel.ping(3000);
            assertFalse(ping.isDone());
            assertNull(f.receive(30));

            budget.recordIncoming(1200);
            var packet = f.receive(1000);
            assertNotNull(packet);
            assertEquals(QuicFrameType.PING, packet.payload[0]);
            assertFalse(ping.isDone());
            f.transport.dispatchReceivedFrames(0, QuicControlFrames.buildAckFrame(packet.packetNumber, 0));
            assertTrue(ping.get(1, TimeUnit.SECONDS) >= 0);
        }
    }

    @Test
    public void pingReportsFullCongestionWindowOnEstablishedPath() throws Throwable {
        try (Fixture f = new Fixture()) {
            f.tracker().onPacketSent(999, null, (int) f.transport.getCongestionControl().getCwnd(), true);
            var ping = f.channel.ping();
            assertTrue(ping.isDone());
            assertInstanceOf(java.io.IOException.class, ping.getCause());
        }
    }

    @Test
    public void closedSocketCannotQueueAnUnboundedPing() throws Throwable {
        try (Fixture f = new Fixture()) {
            f.transport.getPathValidator().prepareMigrationStart(null, false);
            f.local.close();
            var ping = f.channel.ping();
            assertTrue(ping.isDone());
            assertInstanceOf(IllegalStateException.class, ping.getCause());
        }
    }

    @Test
    public void blockedPingDoesNotHideLaterDeadline() throws Throwable {
        try (Fixture f = new Fixture()) {
            var budget = f.transport.getPathValidator();
            budget.prepareMigrationStart(null, false);
            var first = f.channel.ping();
            var second = f.channel.ping(50);
            var failure = assertThrows(java.util.concurrent.ExecutionException.class, () -> second.get(2, TimeUnit.SECONDS));
            assertInstanceOf(java.util.concurrent.TimeoutException.class, failure.getCause());
            assertFalse(first.isDone());
            assertTrue(first.cancel(false));
            budget.recordIncoming(1200);
            assertNull(f.receive(50));
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeIsolatesPingListenerErrorsAndDoesNotHoldOutputMonitor() throws Throwable {
        try (Fixture f = new Fixture()) {
            Future<Long> first = f.channel.ping();
            Future<Long> second = f.channel.ping();
            AtomicBoolean locked = new AtomicBoolean();
            first.onFailed(result -> {
                locked.set(Thread.holdsLock(f.transport));
                throw new AssertionError("listener failure");
            });
            f.transport.close();

            assertFalse(locked.get());
            assertTrue(first.isDone());
            assertTrue(second.isDone());
            assertNotNull(second.getCause());
            assertEquals(0, f.tracker().getUnackedCount());
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void sendCompletionDoesNotHoldOutputMonitor() throws Throwable {
        try (Fixture f = new Fixture()) {
            BasicFuture<QuicChannel> completion = new BasicFuture<>();
            AtomicBoolean locked = new AtomicBoolean();
            completion.onCompleted(result -> locked.set(Thread.holdsLock(f.transport)));

            assertTrue(f.transport.sendDataFrame(new byte[] { 1 }, completion) > 0);
            assertTrue(completion.isDone());
            assertFalse(locked.get());
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeRacingSendCannotRepopulateHistory() throws Throwable {
        try (Fixture f = new Fixture()) {
            CompletableFuture<Void> started = new CompletableFuture<>();
            CompletableFuture<Void> finished = new CompletableFuture<>();
            Thread sender = new Thread(() -> {
                try {
                    started.complete(null);
                    for (int i = 0; i < 100; i++)
                        f.transport.sendDataFrame(new byte[] { 0x0a, 0, 1, 42 }, null);
                    finished.complete(null);
                } catch (Throwable e) {
                    finished.completeExceptionally(e);
                }
            });
            sender.start();
            started.get(1, TimeUnit.SECONDS);
            f.transport.close();
            finished.get(2, TimeUnit.SECONDS);
            sender.join(1000);

            assertFalse(sender.isAlive());
            assertEquals(0, f.tracker().getUnackedCount());
            assertEquals(0, f.tracker().getBytesInFlight());
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void pingLongTimeoutDoesNotNarrowToInt() throws Throwable {
        try (Fixture f = new Fixture()) {
            Future<Long> ping = f.channel.ping(Long.MAX_VALUE);
            Thread.sleep(50);
            assertFalse(ping.isDone());
            f.transport.close();
            assertTrue(ping.isDone());
        }
    }

    @Test
    @Timeout(value = 5000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closedConnectionDoesNotSendFurtherProbes() throws Throwable {
        try (Fixture f = new Fixture()) {
            f.transport.sendDataFrame(new byte[] { 0x0a, 0, 1, 42 }, null);
            assertNotNull(f.receive(500));
            f.transport.close();
            assertNull(f.receive(1200));
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unvalidatedPathCloseCannotBypassSendBudget() throws Throwable {
        try (Fixture f = new Fixture()) {
            f.transport.getPathValidator().onMigrationStart(null);
            f.transport.closeWithError(QuicErrorCode.PROTOCOL_VIOLATION, "budget", null);

            assertTrue(f.transport.isClosed());
            assertNull(f.receive(100));
        }
    }

    private enum ProtectionFailure {
        NONE,
        DATA,
        ALL
    }

    @Test
    public void datagramInitializerDoesNotHoldConnectionMonitor() throws Throwable {
        CountDownLatch parentLocked = new CountDownLatch(1);
        CountDownLatch initializing = new CountDownLatch(1);
        ProtoInitializer initializer = context -> {
            if (context.getChannel() instanceof QuicDatagramChannel datagram) {
                initializing.countDown();
                synchronized (datagram.getParent()) {
                    // Exercise user initialization while another thread is holding the parent channel.
                }
            }
        };
        Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), false, ProtectionFailure.NONE, 1200, initializer);
        CompletableFuture<Void> holder = new CompletableFuture<>();
        CompletableFuture<Void> opener = new CompletableFuture<>();
        Thread first = new Thread(() -> {
            synchronized (f.channel) {
                parentLocked.countDown();
                try {
                    if (!initializing.await(3, TimeUnit.SECONDS)) {
                        throw new AssertionError("DATAGRAM initializer was not called");
                    }
                    synchronized (f.transport) {
                        holder.complete(null);
                    }
                } catch (Throwable error) {
                    holder.completeExceptionally(error);
                }
            }
        }, "quic-parent-lock");
        first.setDaemon(true);
        first.start();
        assertTrue(parentLocked.await(2, TimeUnit.SECONDS));
        Thread second = new Thread(() -> {
            try {
                f.channel.openDatagramChannel().get(3, TimeUnit.SECONDS);
                opener.complete(null);
            } catch (Throwable error) {
                opener.completeExceptionally(error);
            }
        }, "quic-datagram-init");
        second.setDaemon(true);
        second.start();
        holder.get(3, TimeUnit.SECONDS);
        opener.get(3, TimeUnit.SECONDS);
        f.close();
    }

    @Test
    public void concurrentDatagramOpenSharesOneInitialization() throws Throwable {
        var received = new java.util.concurrent.LinkedBlockingQueue<String>();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch proceed = new CountDownLatch(1);
        java.util.concurrent.atomic.AtomicInteger attempts = new java.util.concurrent.atomic.AtomicInteger();
        ProtoInitializer initializer = context -> {
            if (context.getChannel() instanceof QuicDatagramChannel datagram) {
                context.addLastDecoder(new net.hasor.neta.channel.transport.quic.QuicTestDatagramDecoder());
                context.addLast(new net.hasor.neta.codec.string.StringDuplex());
                datagram.subscribe(event -> {
                    if (event.getData() instanceof String value) {
                        received.add(value);
                    }
                });
                attempts.incrementAndGet();
                entered.countDown();
                try {
                    assertTrue(proceed.await(3, TimeUnit.SECONDS));
                } catch (InterruptedException interrupted) {
                    throw new RuntimeException(interrupted);
                }
            }
        };
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE, 1200, initializer)) {
            CompletableFuture<QuicDatagramChannel> first = CompletableFuture.supplyAsync(() -> {
                try {
                    return f.channel.openDatagramChannel().get(3, TimeUnit.SECONDS);
                } catch (Exception error) {
                    throw new RuntimeException(error);
                }
            });
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            Future<QuicDatagramChannel> second = f.channel.openDatagramChannel();
            assertFalse(second.isDone());
            second.onFinal(ignored -> {
                throw new AssertionError("open listener");
            });
            byte[] frames = new byte[65 * 3];
            for (int index = 0; index < 65; index++) {
                frames[index * 3] = QuicFrameType.DATAGRAM_LEN;
                frames[index * 3 + 1] = 1;
                frames[index * 3 + 2] = (byte) (32 + index);
            }
            f.transport.dispatchReceivedFrames(200, frames);
            proceed.countDown();
            assertSame(first.get(3, TimeUnit.SECONDS), second.get(3, TimeUnit.SECONDS));
            assertEquals(1, attempts.get());
            for (int index = 0; index < 64; index++) {
                assertEquals(String.valueOf((char) (32 + index)), received.poll(2, TimeUnit.SECONDS));
            }
            assertNull(received.poll(100, TimeUnit.MILLISECONDS));
        } finally {
            proceed.countDown();
        }
    }

    @Test
    public void connectionCloseDuringDatagramInitializationFailsWaiters() throws Throwable {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch proceed = new CountDownLatch(1);
        ProtoInitializer initializer = context -> {
            if (context.getChannel() instanceof QuicDatagramChannel) {
                entered.countDown();
                try {
                    assertTrue(proceed.await(3, TimeUnit.SECONDS));
                } catch (InterruptedException interrupted) {
                    throw new RuntimeException(interrupted);
                }
            }
        };
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), false, ProtectionFailure.NONE, 1200, initializer)) {
            CompletableFuture<Future<QuicDatagramChannel>> first = CompletableFuture.supplyAsync(() -> {
                try {
                    return f.channel.openDatagramChannel();
                } catch (java.io.IOException error) {
                    throw new RuntimeException(error);
                }
            });
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            Future<QuicDatagramChannel> second = f.channel.openDatagramChannel();
            second.onFinal(ignored -> {
                throw new IllegalStateException("listener failure");
            });
            f.transport.close();
            assertThrows(java.util.concurrent.ExecutionException.class, () -> second.get(1, TimeUnit.SECONDS));
            proceed.countDown();
            assertThrows(java.util.concurrent.ExecutionException.class, () -> first.get(3, TimeUnit.SECONDS).get(3, TimeUnit.SECONDS));
            assertNull(f.transport.onlyGetDatagramChannel());
        } finally {
            proceed.countDown();
        }
    }

    @Test
    public void failedDatagramInitializerPreservesFailureForConcurrentOpeners() throws Throwable {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        IllegalStateException failure = new IllegalStateException("first initialization failed");
        ProtoInitializer initializer = context -> {
            if (context.getChannel() instanceof QuicDatagramChannel && entered.getCount() != 0) {
                entered.countDown();
                try {
                    assertTrue(release.await(3, TimeUnit.SECONDS));
                } catch (InterruptedException interrupted) {
                    throw new AssertionError(interrupted);
                }
                throw failure;
            }
        };
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), true, ProtectionFailure.NONE, 1200, initializer)) {
            var owner = CompletableFuture.supplyAsync(f.transport::getOrCreateDatagramChannel);
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            var waiter = f.transport.getOrCreateDatagramChannel();
            waiter.onFinal(ignored -> {
                throw new AssertionError("failure listener");
            });
            release.countDown();
            assertSame(waiter, owner.get(3, TimeUnit.SECONDS));
            assertSame(failure, waiter.getCause());
            assertNotNull(f.transport.getOrCreateDatagramChannel().get(3, TimeUnit.SECONDS));
        } finally {
            release.countDown();
        }
    }

    @Test
    public void recursiveDatagramInitializationFailsWithoutBlocking() throws Throwable {
        CompletableFuture<Throwable> rejected = new CompletableFuture<>();
        ProtoInitializer initializer = context -> {
            if (context.getChannel() instanceof QuicDatagramChannel datagram) {
                try {
                    datagram.getParent().openDatagramChannel().get(1, TimeUnit.SECONDS);
                    rejected.completeExceptionally(new AssertionError("Recursive creation unexpectedly succeeded"));
                } catch (Throwable failure) {
                    rejected.complete(failure);
                }
            }
        };
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), false, ProtectionFailure.NONE, 1200, initializer)) {
            assertNotNull(f.channel.openDatagramChannel().get(3, TimeUnit.SECONDS));
            Throwable failure = rejected.get(3, TimeUnit.SECONDS);
            assertInstanceOf(java.util.concurrent.ExecutionException.class, failure);
            assertInstanceOf(IllegalStateException.class, failure.getCause());
        }
    }

    @Test
    public void failedDatagramInitializationAllowsRetry() throws Throwable {
        java.util.concurrent.atomic.AtomicInteger attempts = new java.util.concurrent.atomic.AtomicInteger();
        ProtoInitializer initializer = context -> {
            if (context.getChannel() instanceof QuicDatagramChannel && attempts.incrementAndGet() == 1) {
                throw new IllegalStateException("first initialization fails");
            }
        };
        try (Fixture f = new Fixture(30000, WriteRetryTestHelper.createContextService(), false, ProtectionFailure.NONE, 1200, initializer)) {
            assertThrows(java.util.concurrent.ExecutionException.class, () -> f.channel.openDatagramChannel().get(3, TimeUnit.SECONDS));
            assertNull(f.transport.onlyGetDatagramChannel());
            assertNotNull(f.channel.openDatagramChannel().get(3, TimeUnit.SECONDS));
            assertEquals(2, attempts.get());
        }
    }

    private static final class Fixture implements AutoCloseable {
        final    SoContextService          context;
        final    DatagramChannel           local             = DatagramChannel.open();
        final    DatagramChannel           peer              = DatagramChannel.open();
        final    QuicAsyncChannelHandshake handshake;
        final    QuicChannelAsync          transport;
        final    QuicChannel               channel;
        final    QuicSoConfig              config            = new QuicSoConfig();
        final    QuicApplicationKeys       peerKeys;
        volatile boolean                   recordStreamWrites;
        final    Map<Long, Long>           sentStreamOffsets = new LinkedHashMap<>();

        private Fixture() throws Throwable {
            this(30000);
        }

        private Fixture(long idleTimeout) throws Throwable {
            this(idleTimeout, WriteRetryTestHelper.createContextService(), false, ProtectionFailure.NONE);
        }

        private Fixture(long idleTimeout, SoContextService context, boolean tls, ProtectionFailure failure) throws Throwable {
            this(idleTimeout, context, tls, failure, 0);
        }

        private Fixture(long idleTimeout, SoContextService context, boolean tls, ProtectionFailure failure, long datagramLimit) throws Throwable {
            this(idleTimeout, context, tls, failure, datagramLimit, c -> {
            });
        }

        private Fixture(long idleTimeout, SoContextService context, boolean tls, ProtectionFailure failure, long datagramLimit, ProtoInitializer initializer) throws Throwable {
            this(idleTimeout, context, tls, failure, datagramLimit, initializer, init -> {
            });
        }

        private Fixture(long idleTimeout, SoContextService context, boolean tls, ProtectionFailure failure, long datagramLimit, ProtoInitializer initializer, java.util.function.Consumer<QuicInitConfigData> configurePeer) throws Throwable {
            this.context = context;
            config.setTpInitialDatagramFrameMaxData(datagramLimit);
            config.setTpMaxIdleTimeout(idleTimeout);
            local.bind(new InetSocketAddress("127.0.0.1", 0));
            peer.bind(new InetSocketAddress("127.0.0.1", 0));
            peer.configureBlocking(false);
            if (tls) {
                config.setSslConfig(QuicTlsTestSupport.clientConfig());
            }
            handshake = new QuicAsyncChannelHandshake(true, config, local, peer.getLocalAddress(), false) {
                @Override
                synchronized int sendPacket(DatagramChannel udp, byte[] packet, java.net.SocketAddress target, java.net.SocketAddress source) throws Exception {
                    int written = super.sendPacket(udp, packet, target, source);
                    if (recordStreamWrites && written > 0 && (packet[0] & 0x80) == 0) {
                        var parsed = QuicPacket.parseRawShortHeader(packet, config.getConnectionIdLength());
                        var frame = parsed.payload;
                        if (QuicFrameType.isStream(frame[0])) {
                            int offsetIndex = 1 + (int) QuicVarInt.decode(frame, 1)[1];
                            long offset = (frame[0] & QuicFrameType.STREAM_OFF_BIT) == 0 ? 0 : QuicVarInt.decode(frame, offsetIndex)[0];
                            sentStreamOffsets.put(parsed.packetNumber, offset);
                        }
                    }
                    return written;
                }

                @Override
                public synchronized byte[] build1RttPacket(byte[] payload) throws Exception {
                    if (failure == ProtectionFailure.ALL || failure == ProtectionFailure.DATA && payload[0] != QuicFrameType.CONNECTION_CLOSE) {
                        throw new QuicException(QuicErrorCode.AEAD_LIMIT_REACHED, "packet protection exhausted");
                    }
                    return super.build1RttPacket(payload);
                }
            };
            handshake.initTlsEngine();
            handshake.initiateClientHandshake(peer.getLocalAddress());
            if (tls) {
                peerKeys = finishTls();
            } else {
                QuicPacket.ParsedPacket response = new QuicPacket.ParsedPacket();
                response.scid = new byte[8];
                response.payload = new byte[0];
                handshake.processClientInitialResponse(response);
                peerKeys = null;
            }
            var init = handshake.buildInitConfigData(local.getLocalAddress(), peer.getLocalAddress());
            configurePeer.accept(init);
            transport = new QuicChannelAsync(init, local, config, context, initializer, null, handshake);
            channel = new QuicChannel(transport);
        }

        private QuicApplicationKeys finishTls() throws Exception {
            QuicTlsEngine server = QuicTlsTestSupport.engine(QuicTlsTestSupport.serverConfig(), new QuicSoConfig(), null);
            byte[] serverCid = new byte[8];
            byte[] wire = receiveDatagram(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(500));
            assertNotNull(wire, "client must send an Initial packet to the peer");
            QuicPacket.ParsedPacket initial = QuicPacket.parseLongHeader(wire, 0, wire.length);
            assertEquals(QuicPacket.TYPE_INITIAL, initial.packetType);
            byte[][] secrets = QuicCrypto.deriveInitialSecrets(initial.dcid, QuicVersion.V1);
            byte[][] initialKeys = QuicCrypto.derivePacketKeys(secrets[0], QuicVersion.V1);
            assertTrue(QuicPacket.decryptLongHeaderPacket(wire, 0, initial, initialKeys[0], initialKeys[1], initialKeys[2], 0));
            long[] crypto = QuicControlFrames.parseCryptoFrame(initial.payload, 0);
            assertNotNull(crypto);
            int start = (int) crypto[1];
            byte[] clientHello = Arrays.copyOfRange(initial.payload, start, start + (int) crypto[2]);
            server.setConnectionIds(serverCid, initial.dcid);
            assertTrue(server.processClientHello(clientHello));
            QuicPacket.ParsedPacket response = new QuicPacket.ParsedPacket();
            response.scid = serverCid;
            response.payload = QuicControlFrames.buildCryptoFrame(0, server.getServerHelloBytes());
            assertTrue(handshake.processClientInitialResponse(response));
            response.payload = QuicControlFrames.buildCryptoFrame(0, server.getHandshakeBytes());
            assertTrue(handshake.processClientHandshakeResponse(response));
            server.verifyClientFinished(handshake.getTlsEngine().clientHandshakeFlight());
            QuicApplicationKeys keys = new QuicApplicationKeys(QuicVersion.V1, server.getClientAppTrafficSecret(), server.getServerAppTrafficSecret(), System::nanoTime, new QuicAeadUsage());
            server.discardApplicationKeys();
            keys.confirmHandshake();
            byte[] done = keys.encrypt(handshake.getLocalCid(), 0, QuicControlFrames.buildHandshakeDoneFrame(), 100);
            assertNotNull(handshake.decrypt1RttPacket(done, 0, done.length));
            assertTrue(handshake.processHandshakeDone());
            return keys;
        }

        private byte[] peerPacket(long packetNumber) throws Exception {
            return peerKeys.encrypt(handshake.getLocalCid(), packetNumber, new byte[] { QuicFrameType.PING }, 100);
        }

        private QuicSentPacketTracker tracker() {
            return transport.getSentPacketTracker();
        }

        private QuicPacket.ParsedPacket receive(long timeoutMs) throws Exception {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
            byte[] bytes;
            do {
                bytes = receiveDatagram(deadline);
                if (bytes == null) {
                    return null;
                }
            } while ((bytes[0] & 0x80) != 0);

            if (peerKeys == null) {
                return QuicPacket.parseRawShortHeader(bytes, config.getConnectionIdLength());
            }
            QuicPacket.ParsedPacket packet = peerKeys.decrypt(bytes, 0, bytes.length, config.getConnectionIdLength(), -1, 100);
            assertNotNull(packet, "receiving peer must authenticate the protected packet");
            return packet;
        }

        private byte[] receiveDatagram(long deadline) throws Exception {
            ByteBuffer buffer = ByteBuffer.allocate(2048);
            do {
                if (peer.receive(buffer) != null) {
                    return Arrays.copyOf(buffer.array(), buffer.position());
                }
                Thread.sleep(1);
            } while (System.nanoTime() < deadline);

            return null;
        }

        @Override
        public void close() throws Exception {
            try {
                transport.close();
                if (peerKeys != null) {
                    peerKeys.destroy();
                }
            } finally {
                local.close();
                peer.close();
                context.shutdown();
            }
        }
    }
}
