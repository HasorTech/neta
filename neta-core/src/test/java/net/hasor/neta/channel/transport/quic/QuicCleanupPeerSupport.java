/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.channel.NetListen;
import static net.hasor.cobble.reflect.FieldUtils.readDeclaredField;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

public final class QuicCleanupPeerSupport {
    private QuicCleanupPeerSupport() {
    }

    public static void closeWithThrowingWriterListener(QuicChannel channel) throws Exception {
        QuicChannelAsync transport = channel.asyncChannel();
        BasicFuture<Void> first;
        BasicFuture<Void> second;
        var notified = new AtomicBoolean();
        synchronized (transport) {
            first = transport.registerCreditWaiter(100000L);
            second = transport.registerCreditWaiter(100001L);
            for (var waiter : java.util.List.of(first, second)) {
                waiter.onFinal(done -> {
                    if (!notified.getAndSet(true)) {
                        throw new AssertionError("writer listener");
                    }
                });
            }
        }
        transport.close();
        if (!first.isDone() || !second.isDone() || transport.isOpen() || transport.getPendingPingCount() != 0) {
            throw new AssertionError("connection cleanup did not complete after listener failure");
        }
    }

    public static void advanceToLastConnectionId(NetListen listener) {
        ((QuicListen) listener).serverChannel().advanceToLastConnectionId();
    }

    public static void assertNoAdmissionRoutes(NetListen listener) {
        var server = ((QuicListen) listener).serverChannel();
        assertFalse(server.hasHandshakeRoutes(), "unauthenticated Initial retained handshake state");
        assertFalse(server.hasTerminalRoutes(), "unauthenticated Initial retained terminal routes");
    }

    public static boolean hasConnectionRoutes(NetListen listener) {
        return ((QuicListen) listener).serverChannel().hasConnectionRoutes();
    }

    public static Future<?> awaitEstablishedClosingExpiry(QuicChannel channel, NetListen listener) throws InterruptedException {
        var server = ((QuicListen) listener).serverChannel();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        do {
            var expiry = channel.asyncChannel().terminalExpiry();
            if (expiry != null && !expiry.isDone() && server.hasConnectionRoutes()) {
                return expiry;
            }
            Thread.sleep(10);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("established connection did not retain a closing route with a pending expiry");
    }

    static byte[] resetTokenKey(QuicAsyncServerChannel listener) throws IllegalAccessException {
        Object tokens = readDeclaredField(listener, "resetTokens", true);
        return (byte[]) readDeclaredField(tokens, "resetTokenKey", true);
    }

    public static void assertListenerResources(NetListen listener, boolean open) throws IllegalAccessException {
        var server = ((QuicListen) listener).serverChannel();
        assertEquals(open, readDeclaredField(server, "credentials", true) != null, "listener TLS credentials");
        assertEquals(!open, server.resetRoutes().isClosed(), "listener reset index closed");
    }

    public static void onWriterCleanup(QuicChannel channel, Runnable callback) throws Exception {
        QuicChannelAsync transport = channel.asyncChannel();
        transport.registerCreditWaiter(100000L).onFinal(done -> callback.run());
    }
}
