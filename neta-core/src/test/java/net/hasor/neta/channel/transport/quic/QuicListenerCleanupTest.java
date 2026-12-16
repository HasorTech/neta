/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.SoTaskCaptureContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import static org.junit.jupiter.api.Assertions.*;

class QuicListenerCleanupTest {
    @Test
    void listenerKeepsSharedSocketUntilAnInFlightRecoveryWriteFinishes() throws Throwable {
        var context = new SoTaskCaptureContext();
        try (var socket = DatagramChannel.open(); var peer = DatagramChannel.open()) {
            var loopback = new InetSocketAddress("127.0.0.1", 0);
            socket.bind(loopback);
            peer.bind(loopback);
            var config = new QuicSoConfig();
            var listener = new QuicAsyncServerChannel(context.nextID(), socket, context, socket.getLocalAddress(), config);
            var handshake = new QuicAsyncChannelHandshake(false, config, socket, peer.getLocalAddress(), false);
            var connection = new QuicChannelAsync(new QuicInitConfigData(), socket, config, context, ignored -> {
            }, null, handshake);
            new QuicChannel(connection);
            assertTrue(listener.registerHandshake(handshake, new byte[] { 1 }));
            assertTrue(listener.publishConnection(handshake, connection));

            FutureTask<Void> close = new FutureTask<>(() -> {
                listener.close();
                return null;
            });
            // Recovery holds this monitor from its open check through DatagramChannel.send.
            synchronized (connection) {
                assertTrue(connection.isOpen());
                new Thread(close, "quic-listener-close").start();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (listener.hasConnectionRoutes() && System.nanoTime() < deadline) {
                    Thread.sleep(1);
                }
                assertFalse(listener.hasConnectionRoutes());
                assertFalse(listener.isOpen());
                assertFalse(close.isDone());
                assertEquals(1, QuicDatagramWriter.send(socket, ByteBuffer.wrap(new byte[] { 1 }), peer.getLocalAddress(), null));
            }
            close.get(3, TimeUnit.SECONDS);
            assertTrue(connection.isClosed());
            assertFalse(socket.isOpen());
        } finally {
            context.shutdown();
        }
    }

    @Test
    void failedConnectionInitializerDoesNotScheduleCloseForUnpublishedChannel() throws Throwable {
        var context = new SoTaskCaptureContext();
        try (var socket = DatagramChannel.open()) {
            socket.bind(new InetSocketAddress("127.0.0.1", 0));
            var address = (InetSocketAddress) socket.getLocalAddress();
            var config = new QuicSoConfig();
            try (var listener = new QuicAsyncServerChannel(context.nextID(), socket, context, address, config)) {
                var failure = new IllegalStateException("deliberate QUIC initializer failure");
                var listen = new QuicListen(listener.getChannelId(), address, listener, pipeline -> {
                    throw failure;
                }, context, config);
                var handshake = new QuicAsyncChannelHandshake(false, config, socket, address, false);
                var connection = new QuicChannelAsync(new QuicInitConfigData(), socket, config, context, listen.getInitializer(), listen, handshake);

                assertSame(failure, assertThrows(IllegalStateException.class, () -> new QuicChannel(connection)));
                assertNull(connection.applicationChannel());
                connection.close();
                assertTrue(connection.isClosed());
                assertTrue(socket.isOpen(), "the listener still owns its UDP socket");
                assertNull(context.nextSubmission(), "there is no application channel to close");
            }
        } finally {
            context.shutdown();
        }
    }

    @ParameterizedTest
    @CsvSource({ "false,false", "false,true", "true,false", "true,true" })
    void listenerAttemptsEveryOwnerEvenIfCallbacksAndConnectionCloseThrow(boolean expiryFails, boolean handshakeFails) throws Exception {
        var context = new SoTaskCaptureContext();
        DatagramChannel socket = DatagramChannel.open();
        socket.bind(new InetSocketAddress("127.0.0.1", 0));
        QuicSoConfig config = new QuicSoConfig();
        QuicAsyncServerChannel listener = new QuicAsyncServerChannel(context.nextID(), socket, context, socket.getLocalAddress(), config);
        AtomicInteger closed = new AtomicInteger();
        AtomicInteger keysDiscarded = new AtomicInteger();
        try {
            var firstHandshake = new QuicAsyncChannelHandshake(false, config, socket, socket.getLocalAddress(), false);
            var secondHandshake = new QuicAsyncChannelHandshake(false, config, socket, socket.getLocalAddress(), false);
            var first = new ThrowingConnection(socket, context, config, firstHandshake, closed);
            var second = new ThrowingConnection(socket, context, config, secondHandshake, closed);
            assertTrue(listener.registerHandshake(firstHandshake, new byte[] { 1 }));
            assertTrue(listener.publishConnection(firstHandshake, first));
            assertNotNull(first.getCidManager().issueNewConnectionId(), "first owner must have two routes");
            assertTrue(listener.registerHandshake(secondHandshake, new byte[] { 2 }));
            assertTrue(listener.publishConnection(secondHandshake, second));

            var terminal = new QuicAsyncChannelHandshake(false, config, socket, socket.getLocalAddress(), false);
            assertTrue(listener.registerHandshake(terminal, new byte[] { 3 }));
            listener.discardHandshake(terminal, new QuicAsyncChannelHandshake.TerminalRoute(QuicVersion.V1.getVersion(), socket.getLocalAddress(), null, 60_000));
            var expiry = context.nextSubmission();
            assertNotNull(expiry);
            if (expiryFails) {
                expiry.onFinal(ignored -> {
                    throw new AssertionError("expiry listener");
                });
            }
            if (handshakeFails) {
                assertTrue(listener.registerHandshake(new ThrowingHandshake(socket, config, keysDiscarded), new byte[] { 4 }));
            }
            Throwable failure = expiryFails || handshakeFails ? assertThrows(AssertionError.class, listener::close) : assertThrows(IOException.class, listener::close);
            assertEquals(1 + (expiryFails ? 1 : 0) + (handshakeFails ? 1 : 0), failure.getSuppressed().length);
            assertEquals(handshakeFails ? 1 : 0, keysDiscarded.get());
            assertTrue(expiry.isDone());
            assertEquals(2, closed.get(), "all connection owners must be closed");
            assertFalse(listener.hasConnectionRoutes());
            assertFalse(listener.hasHandshakeRoutes());
            assertFalse(listener.hasTerminalRoutes());
            assertFalse(socket.isOpen());
        } finally {
            socket.close();
            context.shutdown();
        }
    }

    private static final class ThrowingHandshake extends QuicAsyncChannelHandshake {
        private final AtomicInteger discarded;

        private ThrowingHandshake(DatagramChannel socket, QuicSoConfig config, AtomicInteger discarded) throws IOException {
            super(false, config, socket, socket.getLocalAddress(), false);
            this.discarded = discarded;
        }

        @Override
        synchronized void stopRecovery() {
            throw new AssertionError("handshake recovery listener");
        }

        @Override
        synchronized void destroyApplicationKeys() {
            this.discarded.incrementAndGet();
        }
    }

    private static final class ThrowingConnection extends QuicChannelAsync {
        private final AtomicInteger closed;

        private ThrowingConnection(DatagramChannel socket, SoContextService context, QuicSoConfig config, QuicAsyncChannelHandshake handshake, AtomicInteger closed) {
            super(new QuicInitConfigData(), socket, config, context, ignored -> {
            }, null, handshake);
            this.closed = closed;
        }

        @Override
        public void close() throws IOException {
            this.closed.incrementAndGet();
            throw new IOException("connection close failure");
        }
    }
}
