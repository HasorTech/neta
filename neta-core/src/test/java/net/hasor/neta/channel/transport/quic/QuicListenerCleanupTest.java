/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.DatagramChannel;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.SoTaskCaptureContext;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import static org.junit.jupiter.api.Assertions.*;

class QuicListenerCleanupTest {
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
