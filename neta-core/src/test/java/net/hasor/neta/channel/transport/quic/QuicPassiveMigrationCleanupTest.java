/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.ArrayList;
import java.util.Set;
import java.util.concurrent.*;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.WriteRetryTestHelper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

class QuicPassiveMigrationCleanupTest {
    @Test
    void callbackErrorRemovesReservedRouteAndPreservesSequence() {
        Set<ByteBuffer> routes = ConcurrentHashMap.newKeySet();
        QuicConnectionIdManager manager = new QuicConnectionIdManager(new byte[] { 9, 8 }, new byte[] { 7, 6 }, 8);
        AssertionError expected = new AssertionError("token callback failed");
        manager.setLocalRoutes(cid -> routes.add(ByteBuffer.wrap(cid.clone())), cid -> routes.remove(ByteBuffer.wrap(cid)), cid -> {
            throw expected;
        });
        assertSame(expected, assertThrows(AssertionError.class, manager::issueNewConnectionId));
        assertTrue(routes.isEmpty(), "failed token callback must remove the reserved route");
        manager.setLocalRoutes(cid -> routes.add(ByteBuffer.wrap(cid.clone())), cid -> routes.remove(ByteBuffer.wrap(cid)), cid -> new byte[16]);
        assertEquals(1, QuicVarInt.decode(manager.issueNewConnectionId(), 1)[0]);
    }

    @Test
    @Timeout(15)
    void listenerCloseDuringPassiveMigrationReleasesPathChallenges() throws Throwable {
        SoContextService context = WriteRetryTestHelper.createContextService();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CountDownLatch reserved = new CountDownLatch(1);
        CountDownLatch proceed = new CountDownLatch(1);
        try (DatagramChannel listenerSocket = DatagramChannel.open(); DatagramChannel local = DatagramChannel.open(); DatagramChannel peer = DatagramChannel.open(); DatagramChannel migrated = DatagramChannel.open()) {
            listenerSocket.bind(new InetSocketAddress("127.0.0.1", 0));
            local.bind(new InetSocketAddress("127.0.0.1", 0));
            peer.bind(new InetSocketAddress("127.0.0.1", 0));
            migrated.bind(new InetSocketAddress("127.0.0.1", 0));
            QuicSoConfig config = new QuicSoConfig();
            QuicAsyncServerChannel listener = new QuicAsyncServerChannel(context.nextID(), listenerSocket, context, listenerSocket.getLocalAddress(), config);
            QuicAsyncChannelHandshake handshake = new QuicAsyncChannelHandshake(true, config, local, peer.getLocalAddress(), false);
            handshake.initTlsEngine();
            handshake.initiateClientHandshake(peer.getLocalAddress());
            QuicPacket.ParsedPacket response = new QuicPacket.ParsedPacket();
            response.scid = new byte[8];
            response.payload = new byte[0];
            handshake.processClientInitialResponse(response);
            QuicChannelAsync transport = new QuicChannelAsync(handshake.buildInitConfigData(local.getLocalAddress(), peer.getLocalAddress()), local, config, context, channel -> {
            }, null, handshake);
            try {
                new QuicChannel(transport);
                Set<ByteBuffer> routes = ConcurrentHashMap.newKeySet();
                transport.getCidManager().setLocalRoutes(cid -> {
                    routes.add(ByteBuffer.wrap(cid.clone()));
                    reserved.countDown();
                    try {
                        if (!proceed.await(5, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("route registration was not released");
                        }
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(interrupted);
                    }
                    return true;
                }, cid -> routes.remove(ByteBuffer.wrap(cid)), listener::computeStatelessResetToken);
                QuicPeerPath oldPath = transport.incomingPath(local, local.getLocalAddress(), peer.getLocalAddress());
                QuicPeerPath newPath = transport.incomingPath(local, local.getLocalAddress(), migrated.getLocalAddress());
                newPath.lastLocalCid = oldPath.lastLocalCid;
                transport.usePeerPath(newPath, new ArrayList<>());
                newPath.budget.prepareMigrationStart(null, true);
                newPath.budget.recordIncoming(1200);

                Future<?> moving = executor.submit(() -> transport.startMigratedPathValidation(newPath));
                assertTrue(reserved.await(3, TimeUnit.SECONDS));
                listener.close();
                proceed.countDown();
                moving.get(3, TimeUnit.SECONDS);
                assertTrue(routes.isEmpty(), "listener close must roll back the reserved CID route");
                transport.close();
                assertFalse(oldPath.budget.hasPendingChallenge());
                assertFalse(newPath.budget.hasPendingChallenge());
            } finally {
                proceed.countDown();
                transport.close();
                listener.close();
            }
        } finally {
            proceed.countDown();
            executor.shutdownNow();
            context.shutdown();
        }
    }
}
