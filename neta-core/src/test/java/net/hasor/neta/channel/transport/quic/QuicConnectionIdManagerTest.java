/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class QuicConnectionIdManagerTest {
    private final QuicConnectionIdManager ids = new QuicConnectionIdManager(new byte[] { 9 }, new byte[] { 0 }, 1);

    @Test
    void closedManagerReleasesCidStateAndIgnoresLateRegistration() throws Exception {
        assertTrue(ids.acceptsShortHeader(new byte[] { 0x40, 9 }));
        assertNotNull(ids.getActiveRemoteCid());
        assertNull(ids.closeLocalRoutes());
        assertFalse(ids.acceptsShortHeader(new byte[] { 0x40, 9 }));
        assertNull(ids.getActiveRemoteCid());
        assertTrue(add(1, 0).isEmpty());
        assertNull(ids.rotateRemoteCid(null, new InetSocketAddress("127.0.0.1", 4433)));
        ids.setLocalRoutes(cid -> true, cid -> fail("closed manager registered a route"), cid -> new byte[16]);
        assertNull(ids.closeLocalRoutes());
    }

    @Test
    void resetLookupBindsOwnerAndAddressAndReleasesTheLastReference() {
        QuicResetRoutes<Object> routes = new QuicResetRoutes<>();
        InetSocketAddress path = new InetSocketAddress("127.0.0.1", 4433);
        InetSocketAddress other = new InetSocketAddress("127.0.0.1", 4434);
        Object a = new Object();
        Object b = new Object();
        byte[] token = new byte[16];
        byte[] datagram = new byte[21];
        routes.register(path, token, a);
        routes.register(path, token, a);
        routes.register(other, token, b);
        assertNull(routes.lookup(path, new byte[20]));
        assertSame(a, routes.lookup(path, datagram));
        assertSame(b, routes.lookup(other, datagram));
        routes.register(path, token, b);
        assertNull(routes.lookup(path, datagram));
        routes.remove(path, token, b);
        routes.remove(path, token, a);
        assertSame(a, routes.lookup(path, datagram));
        routes.remove(path, token, a);
        assertNull(routes.lookup(path, datagram));
        assertSame(b, routes.lookup(other, datagram));
    }

    @Test
    void initialTransportTokenWorksForZeroLengthPeerCidAfterFirstSend() throws Exception {
        InetSocketAddress path = new InetSocketAddress("127.0.0.1", 4433);
        byte[] token = new byte[16];
        QuicConnectionIdManager manager = new QuicConnectionIdManager(new byte[] { 1 }, new byte[0], 1, token, null, null, null, null);
        assertFalse(manager.isStatelessReset(token, path));
        manager.recordActiveCidSent(null, path);
        assertTrue(manager.isStatelessReset(token, path));
        assertThrows(QuicException.class, () -> manager.onNewConnectionId(1, 0, new byte[] { 2 }, new byte[16]));
        manager.closeLocalRoutes();
        assertFalse(manager.isStatelessReset(token, path));
    }

    @Test
    void activeLimitCountsInitialAndAppliesAfterRetirement() throws Exception {
        for (int seq = 1; seq <= 7; seq++) {
            add(seq, 0);
        }
        assertTrue(add(7, 0).isEmpty());
        assertEquals(9, assertThrows(QuicException.class, () -> add(8, 0)).getErrorCode());
        assertEquals(1, add(8, 1).size());
    }

    @Test
    void reorderedRetiredCidIsImmediatelyRetired() throws Exception {
        assertEquals(1, add(3, 3).size());
        List<byte[]> retire = add(2, 0);
        assertEquals(1, retire.size());
        assertArrayEquals(new byte[] { 0x19, 2 }, retire.get(0));
    }

    @Test
    void retirementLimitCountsDistinctUnacknowledgedFrames() throws Exception {
        byte[] initialRetirement = add(32, 32).get(0);
        for (int seq = 1; seq < 16; seq++) {
            assertEquals(1, add(seq, 0).size());
        }
        assertTrue(add(1, 0).isEmpty());
        assertEquals(QuicErrorCode.CONNECTION_ID_LIMIT_ERROR, assertThrows(QuicException.class, () -> add(16, 0)).getErrorCode());
        assertEquals(QuicErrorCode.CONNECTION_ID_LIMIT_ERROR, assertThrows(QuicException.class, () -> add(33, 33)).getErrorCode());
        assertTrue(add(32, 32).isEmpty());
        ids.acknowledgeRetirement(initialRetirement.clone());
        assertTrue(ids.isPendingRetirement(initialRetirement));
        ids.acknowledgeRetirement(initialRetirement);
        assertFalse(ids.isPendingRetirement(initialRetirement));
        assertEquals(1, add(16, 0).size());
    }

    @Test
    void retirePriorToCannotExceedSequence() {
        assertEquals(7, assertThrows(QuicException.class, () -> add(1, 2)).getErrorCode());
    }

    @Test
    void rejectsConflictingSequenceMapping() throws Exception {
        add(1, 0);
        assertEquals(10, assertThrows(QuicException.class, () -> ids.onNewConnectionId(1, 0, new byte[] { 2 }, new byte[16])).getErrorCode());
    }

    @Test
    void sameResetTokenCannotMoveToAnotherCidDuringRetirement() throws Exception {
        add(1, 0);
        byte[] reused = new byte[16];
        reused[0] = 1;
        QuicException failure = assertThrows(QuicException.class, () -> ids.onNewConnectionId(2, 2, new byte[] { 2 }, reused));
        assertEquals(QuicErrorCode.PROTOCOL_VIOLATION, failure.getErrorCode());
        assertTrue(add(1, 0).isEmpty());
        assertEquals(2, add(2, 2).size());
    }

    @Test
    void resetTokenRequiresAnActiveCidUsedAtTheSourceAddress() throws Exception {
        InetSocketAddress original = new InetSocketAddress("127.0.0.1", 4433);
        InetSocketAddress alternate = new InetSocketAddress("127.0.0.1", 4434);
        byte[] firstToken = new byte[16];
        byte[] preferredToken = new byte[16];
        preferredToken[0] = 1;
        byte[] preferred = { 1 };
        QuicConnectionIdManager manager = new QuicConnectionIdManager(new byte[] { 8 }, new byte[] { 0 }, 1, firstToken, original, null, preferred, preferredToken);
        assertTrue(manager.isStatelessReset(firstToken, original));
        assertFalse(manager.isStatelessReset(firstToken, alternate));
        assertFalse(manager.isStatelessReset(preferredToken, original));
        assertTrue(manager.onNewConnectionId(1, 0, preferred, preferredToken).isEmpty());
        assertEquals(1, manager.onNewConnectionId(1, 1, preferred, preferredToken).size());
        assertFalse(manager.isStatelessReset(firstToken, original));
        assertFalse(manager.isStatelessReset(preferredToken, original));
        assertArrayEquals(preferred, manager.cidForPeerAddress(null, original, true));
        manager.recordActiveCidSent(null, original);
        assertTrue(manager.isStatelessReset(preferredToken, original));
        assertFalse(manager.isStatelessReset(preferredToken, alternate));
    }

    @Test
    void rotationAndRetirementKeepCidsBoundToTheirPaths() throws Exception {
        InetSocketAddress original = new InetSocketAddress("127.0.0.1", 4433);
        InetSocketAddress alternate = new InetSocketAddress("127.0.0.1", 4434);
        byte[] first = { 0 };
        byte[] preferred = { 1 };
        QuicConnectionIdManager manager = new QuicConnectionIdManager(new byte[] { 8 }, first, 1, null, original, null, preferred, null);
        assertArrayEquals(preferred, manager.cidForPeerAddress(null, alternate, true));
        manager.recordActiveCidSent(null, alternate);
        assertArrayEquals(preferred, manager.rotateRemoteCid(null, alternate));

        assertArrayEquals(first, manager.cidForPeerAddress(null, original, true));
        assertEquals(1, manager.onNewConnectionId(1, 1, preferred, new byte[16]).size());
        assertNull(manager.getActiveRemoteCid());
        assertNull(manager.cidForPeerAddress(null, original, true));
        byte[] spare = { 2 };
        byte[] spareToken = new byte[16];
        spareToken[0] = 2;
        assertTrue(manager.onNewConnectionId(2, 1, spare, spareToken).isEmpty());
        assertArrayEquals(spare, manager.cidForPeerAddress(null, original, true));
        manager.recordActiveCidSent(null, original);
        assertArrayEquals(spare, manager.rotateRemoteCid(null, original));
    }

    @Test
    void samePeerAtDifferentLocalIpsRequiresDifferentConnectionIds() throws Exception {
        InetSocketAddress peer = new InetSocketAddress("127.0.0.3", 4433);
        InetSocketAddress firstLocal = new InetSocketAddress("127.0.0.1", 4444);
        InetSocketAddress secondLocal = new InetSocketAddress("127.0.0.2", 4444);
        QuicConnectionIdManager manager = new QuicConnectionIdManager(new byte[] { 8 }, new byte[] { 0 }, 1, null, peer, null, null, null);
        manager.setInitialLocal(firstLocal);
        assertArrayEquals(new byte[] { 0 }, manager.cidForPeerAddress(null, firstLocal, peer, false));
        assertNull(manager.cidForPeerAddress(null, secondLocal, peer, false), "reused CID on a second local IP");
        assertTrue(manager.onNewConnectionId(1, 0, new byte[] { 1 }, new byte[16]).isEmpty());
        assertArrayEquals(new byte[] { 1 }, manager.cidForPeerAddress(null, secondLocal, peer, true));
        manager.recordActiveCidSent(null, secondLocal, peer);
        assertArrayEquals(new byte[] { 0 }, manager.cidForPeerAddress(null, firstLocal, peer, false));
        assertArrayEquals(new byte[] { 1 }, manager.cidForPeerAddress(null, secondLocal, peer, false));
    }

    @Test
    void acknowledgedPathRetirementCannotBeReopenedByLateAnnouncement() throws Exception {
        InetSocketAddress peer = new InetSocketAddress("127.0.0.1", 4433);
        try (var abandoned = java.nio.channels.DatagramChannel.open(); var fallback = java.nio.channels.DatagramChannel.open(); var active = java.nio.channels.DatagramChannel.open()) {
            ids.recordActiveCidSent(abandoned, peer);
            add(1, 0);
            assertArrayEquals(new byte[] { 1 }, ids.cidForPeerAddress(fallback, peer, true));
            ids.recordActiveCidSent(fallback, peer);
            add(2, 0);
            assertArrayEquals(new byte[] { 2 }, ids.cidForPeerAddress(active, peer, true));
            ids.recordActiveCidSent(active, peer);
            add(3, 0);

            List<byte[]> retire = ids.retireUnusedPathCids((socket, address) -> peer.equals(address) && (socket == active || socket == fallback));
            assertEquals(1, retire.size());
            assertArrayEquals(new byte[] { 0x19, 0 }, retire.get(0));
            assertTrue(ids.acknowledgeRetirement(retire.get(0)));
            assertTrue(add(0, 0).isEmpty());
            assertArrayEquals(new byte[] { 1 }, ids.cidForPeerAddress(fallback, peer, false));
            assertArrayEquals(new byte[] { 2 }, ids.getActiveRemoteCid());
            assertArrayEquals(new byte[] { 3 }, ids.cidForPeerAddress(abandoned, peer, false));
        }
    }

    @Test
    void retiredLocalRoutesAreRemovedBeforeReplacementIsAdvertised() throws Exception {
        Set<ByteBuffer> routes = new HashSet<>();
        byte[] initial = { 9 };
        routes.add(ByteBuffer.wrap(initial));
        ids.setLocalRoutes(cid -> routes.add(ByteBuffer.wrap(cid)), cid -> routes.remove(ByteBuffer.wrap(cid)), cid -> new byte[16]);
        byte[] first = ids.issueNewConnectionId();
        byte[] spare = { first[4] };
        assertTrue(routes.contains(ByteBuffer.wrap(spare)));
        assertTrue(ids.acceptsShortHeader(new byte[] { 0x40, spare[0] }));
        assertNull(ids.issueNewConnectionId());
        assertEquals(10, assertThrows(QuicException.class, () -> ids.onRetireConnectionId(0, initial)).getErrorCode());
        assertEquals(10, assertThrows(QuicException.class, () -> ids.onRetireConnectionId(2, spare)).getErrorCode());
        byte[] replacement = ids.onRetireConnectionId(0, spare);
        assertEquals(2, replacement[1]);
        assertFalse(routes.contains(ByteBuffer.wrap(initial)));
        assertFalse(ids.acceptsShortHeader(new byte[] { 0x40, initial[0] }));
        assertTrue(routes.contains(ByteBuffer.wrap(new byte[] { replacement[4] })));
        assertNull(ids.onRetireConnectionId(0, spare));
        assertEquals(2, routes.size());
        Runnable cleanup = ids.closeLocalRoutes();
        assertNull(ids.issueNewConnectionId());
        assertEquals(2, routes.size());
        cleanup.run();
        assertTrue(routes.isEmpty());
    }

    @Test
    void zeroLengthLocalCidCannotBeIssuedOrRetired() {
        QuicConnectionIdManager zero = new QuicConnectionIdManager(new byte[0], new byte[] { 1 }, 0);
        assertNull(zero.issueNewConnectionId());
        assertEquals(10, assertThrows(QuicException.class, () -> zero.onRetireConnectionId(0, new byte[0])).getErrorCode());
    }

    private List<byte[]> add(int sequence, int floor) throws Exception {
        byte[] token = new byte[16];
        token[0] = (byte) sequence;
        return ids.onNewConnectionId(sequence, floor, new byte[] { (byte) sequence }, token);
    }
}
