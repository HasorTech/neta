/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.nio.channels.DatagramChannel;
import java.util.Arrays;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.WriteRetryTestHelper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static net.hasor.cobble.reflect.FieldUtils.readDeclaredField;
import static org.junit.jupiter.api.Assertions.*;

class QuicListenerKeyCleanupTest {
    private static final InetSocketAddress ADDRESS  = new InetSocketAddress("127.0.0.1", 1200);
    private static final byte[]            ORIGINAL = { 1, 2, 3, 4, 5, 6, 7, 8 };
    private static final byte[]            RETRY    = { 8, 7, 6, 5, 4, 3, 2, 1 };
    private static final byte[]            CLIENT   = { 11, 12, 13, 14, 15, 16, 17, 18 };

    @Test
    void listenerCloseErasesStatelessResetKeyAndRejectsFurtherDerivation() throws Exception {
        SoContextService context = WriteRetryTestHelper.createContextService();
        try (DatagramChannel socket = DatagramChannel.open()) {
            socket.bind(new InetSocketAddress("127.0.0.1", 0));
            QuicAsyncServerChannel listener = new QuicAsyncServerChannel(context.nextID(), socket, context, socket.getLocalAddress(), new QuicSoConfig());
            byte[] key = QuicCleanupPeerSupport.resetTokenKey(listener);
            assertFalse(Arrays.equals(key, new byte[key.length]));
            byte[] first = listener.computeStatelessResetToken(ORIGINAL);
            assertArrayEquals(first, listener.computeStatelessResetToken(ORIGINAL));
            listener.close();
            assertArrayEquals(new byte[key.length], key);
            assertThrows(IllegalStateException.class, () -> listener.computeStatelessResetToken(ORIGINAL));
        } finally {
            context.shutdown();
        }
    }

    @Test
    void listenerCloseReleasesResetIndexAndIgnoresLateRouteUpdates() throws Throwable {
        SoContextService context = WriteRetryTestHelper.createContextService();
        try (DatagramChannel socket = DatagramChannel.open()) {
            socket.bind(new InetSocketAddress("127.0.0.1", 0));
            var address = (InetSocketAddress) socket.getLocalAddress();
            var config = new QuicSoConfig();
            try (var listener = new QuicAsyncServerChannel(context.nextID(), socket, context, address, config)) {
                var listen = new QuicListen(listener.getChannelId(), address, listener, ignored -> {
                }, context, config);
                var handshake = new QuicAsyncChannelHandshake(false, config, socket, ADDRESS, false);
                try (var owner = new QuicChannelAsync(new QuicInitConfigData(), socket, config, context, listen.getInitializer(), listen, handshake)) {
                    new QuicChannel(owner);
                    var routes = listener.resetRoutes();
                    byte[] token = new byte[16];
                    byte[] datagram = new byte[21];
                    routes.register(ADDRESS, token, owner);
                    assertSame(owner, routes.lookup(ADDRESS, datagram));
                    listener.close();
                    assertNull(routes.lookup(ADDRESS, datagram));
                    routes.remove(ADDRESS, token, owner);
                    routes.register(ADDRESS, token, owner);
                    assertNull(routes.lookup(ADDRESS, datagram));
                    assertTrue(routes.isClosed());
                }
            }
        } finally {
            context.shutdown();
        }
    }

    @Test
    void failedBindDoesNotRetainLoadedTlsCredentials() throws Exception {
        SoContextService context = WriteRetryTestHelper.createContextService();
        QuicSoConfig config = new QuicSoConfig().setTicketPolicy(QuicTicketPolicy.REJECT);
        config.setSslConfig(QuicTlsTestSupport.serverConfig());
        try (DatagramChannel socket = DatagramChannel.open()) {
            socket.bind(new InetSocketAddress("127.0.0.1", 0));
            try (QuicAsyncServerChannel listener = new QuicAsyncServerChannel(context.nextID(), socket, context, socket.getLocalAddress(), config)) {
                assertThrows(net.hasor.neta.channel.SoBindException.class, () -> listener.bind(channel -> {
                }));
                assertNull(readDeclaredField(listener, "credentials", true));
            }
        } finally {
            context.shutdown();
        }
    }

    @Test
    void listenerCloseErasesRetryKeyAndRejectsFurtherUse() throws Exception {
        SoContextService context = WriteRetryTestHelper.createContextService();
        try (DatagramChannel socket = DatagramChannel.open()) {
            socket.bind(new InetSocketAddress("127.0.0.1", 0));
            QuicAsyncServerChannel listener = new QuicAsyncServerChannel(context.nextID(), socket, context, socket.getLocalAddress(), new QuicSoConfig());
            QuicRetryTokens tokens = (QuicRetryTokens) readDeclaredField(listener, "retryTokens", true);
            byte[] key = (byte[]) readDeclaredField(tokens, "key", true);
            assertFalse(Arrays.equals(key, new byte[key.length]));
            byte[] token = tokens.issue(ADDRESS, 1, ORIGINAL, RETRY, CLIENT);
            assertArrayEquals(ORIGINAL, tokens.validate(token, ADDRESS, 1, RETRY, CLIENT).originalCid);
            listener.close();
            assertArrayEquals(new byte[key.length], key, "listener must erase its Retry token key");
            assertThrows(IllegalStateException.class, () -> tokens.issue(ADDRESS, 1, ORIGINAL, RETRY, CLIENT));
            assertThrows(IllegalStateException.class, () -> tokens.validate(token, ADDRESS, 1, RETRY, CLIENT));
        } finally {
            context.shutdown();
        }
    }

    @Test
    @Timeout(10)
    void retryKeyCloseWaitsForInFlightValidation() throws Exception {
        BlockingClock clock = new BlockingClock();
        QuicRetryTokens tokens = new QuicRetryTokens(clock);
        byte[] key = (byte[]) readDeclaredField(tokens, "key", true);
        byte[] token = tokens.issue(ADDRESS, 1, ORIGINAL, RETRY, CLIENT);
        clock.block.set(true);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<QuicRetryTokens.Validation> validating = executor.submit(() -> tokens.validate(token, ADDRESS, 1, RETRY, CLIENT));
            assertTrue(clock.entered.await(3, TimeUnit.SECONDS), "validation did not reach the clock");
            CountDownLatch closing = new CountDownLatch(1);
            Future<?> close = executor.submit(() -> {
                closing.countDown();
                tokens.close();
            });
            assertTrue(closing.await(3, TimeUnit.SECONDS));
            assertThrows(TimeoutException.class, () -> close.get(200, TimeUnit.MILLISECONDS), "close must wait for authentication to finish");
            clock.release.countDown();
            assertArrayEquals(ORIGINAL, validating.get(3, TimeUnit.SECONDS).originalCid);
            close.get(3, TimeUnit.SECONDS);
            assertArrayEquals(new byte[key.length], key);
            assertThrows(IllegalStateException.class, () -> tokens.validate(token, ADDRESS, 1, RETRY, CLIENT));
        } finally {
            clock.release.countDown();
            executor.shutdownNow();
        }
    }

    private static final class BlockingClock implements LongSupplier {
        private final AtomicBoolean  block   = new AtomicBoolean();
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        @Override
        public long getAsLong() {
            if (this.block.get()) {
                this.entered.countDown();
                try {
                    if (!this.release.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("clock was not released");
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
            }
            return 100;
        }
    }
}
