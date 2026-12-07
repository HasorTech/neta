/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.Set;
import java.util.concurrent.*;
import net.hasor.neta.channel.SoCloseException;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.WriteRetryTestHelper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

class QuicMigrationListenerCloseRaceTest {
    @Test
    @Timeout(15)
    void migrateReturnsFailedFutureAndRollsBackRouteWhenListenerCloses() throws Throwable {
        SoContextService context = WriteRetryTestHelper.createContextService();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CountDownLatch reserved = new CountDownLatch(1);
        CountDownLatch continueRegistration = new CountDownLatch(1);
        try (DatagramChannel listenerSocket = DatagramChannel.open(); DatagramChannel local = DatagramChannel.open(); DatagramChannel peer = DatagramChannel.open()) {
            listenerSocket.bind(new InetSocketAddress("127.0.0.1", 0));
            local.bind(new InetSocketAddress("127.0.0.1", 0));
            peer.bind(new InetSocketAddress("127.0.0.1", 0));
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
                QuicChannel channel = new QuicChannel(transport);
                Set<ByteBuffer> routes = ConcurrentHashMap.newKeySet();
                transport.getCidManager().setLocalRoutes(cid -> {
                    routes.add(ByteBuffer.wrap(cid.clone()));
                    reserved.countDown();
                    try {
                        if (!continueRegistration.await(5, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("route reservation was not released");
                        }
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(interrupted);
                    }
                    return true;
                }, cid -> routes.remove(ByteBuffer.wrap(cid)), listener::computeStatelessResetToken);

                java.util.concurrent.Future<net.hasor.cobble.concurrent.future.Future<Long>> call = executor.submit(channel::migrate);
                assertTrue(reserved.await(3, TimeUnit.SECONDS), "migration did not reserve a route");
                listener.close();
                continueRegistration.countDown();
                net.hasor.cobble.concurrent.future.Future<Long> outcome = call.get(3, TimeUnit.SECONDS);
                ExecutionException failure = assertThrows(ExecutionException.class, () -> outcome.get(3, TimeUnit.SECONDS));
                assertInstanceOf(SoCloseException.class, failure.getCause());
                assertTrue(routes.isEmpty(), "failed reset token derivation left a CID route");
            } finally {
                continueRegistration.countDown();
                transport.close();
                listener.close();
            }
        } finally {
            continueRegistration.countDown();
            executor.shutdownNow();
            context.shutdown();
        }
    }
}
