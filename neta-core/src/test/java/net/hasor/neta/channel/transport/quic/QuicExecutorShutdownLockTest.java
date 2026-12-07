/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.nio.channels.DatagramChannel;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.WriteRetryTestHelper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QuicExecutorShutdownLockTest {
    @Test
    @Timeout(15)
    void closingWhileChildAndParentMonitorsAreContendedDoesNotDeadlock() throws Throwable {
        SoContextService context = WriteRetryTestHelper.createContextService();
        CountDownLatch childHeld = new CountDownLatch(1);
        CountDownLatch parentHeld = new CountDownLatch(1);
        CountDownLatch closeReturned = new CountDownLatch(1);
        CountDownLatch competingThreadReturned = new CountDownLatch(1);
        CountDownLatch channelsClosed = new CountDownLatch(2);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (DatagramChannel local = DatagramChannel.open(); DatagramChannel peer = DatagramChannel.open()) {
            local.bind(new InetSocketAddress("127.0.0.1", 0));
            peer.bind(new InetSocketAddress("127.0.0.1", 0));
            QuicSoConfig config = new QuicSoConfig();
            QuicAsyncChannelHandshake handshake = new QuicAsyncChannelHandshake(true, config, local, peer.getLocalAddress(), false);
            handshake.initTlsEngine();
            handshake.initiateClientHandshake(peer.getLocalAddress());
            QuicPacket.ParsedPacket response = new QuicPacket.ParsedPacket();
            response.scid = new byte[8];
            response.payload = new byte[0];
            handshake.processClientInitialResponse(response);
            QuicChannelAsync transport = new QuicChannelAsync(handshake.buildInitConfigData(local.getLocalAddress(), peer.getLocalAddress()), local, config, context, ignored -> {
            }, null, handshake);
            QuicChannel parent = new QuicChannel(transport);
            context.initChannel(parent, true);
            QuicStreamChannel child = transport.newStreamChannel(0).get(3, TimeUnit.SECONDS);
            parent.onClose(ignored -> channelsClosed.countDown());
            child.onClose(ignored -> channelsClosed.countDown());
            context.shutdown();

            Thread closing = new Thread(() -> {
                synchronized (child) {
                    childHeld.countDown();
                    try {
                        if (!parentHeld.await(3, TimeUnit.SECONDS)) {
                            throw new AssertionError("other thread did not lock parent");
                        }
                        transport.close();
                    } catch (Throwable problem) {
                        failure.compareAndSet(null, problem);
                    } finally {
                        closeReturned.countDown();
                    }
                }
            }, "quic-close-child-lock");
            Thread competing = new Thread(() -> {
                try {
                    if (!childHeld.await(3, TimeUnit.SECONDS)) {
                        throw new AssertionError("close thread did not lock child");
                    }
                    synchronized (parent) {
                        parentHeld.countDown();
                        synchronized (child) {
                            // The parent-to-child order is used by application callbacks.
                        }
                    }
                } catch (Throwable problem) {
                    failure.compareAndSet(null, problem);
                } finally {
                    competingThreadReturned.countDown();
                }
            }, "quic-parent-child-lock");
            closing.setDaemon(true);
            competing.setDaemon(true);
            closing.start();
            competing.start();
            assertTrue(closeReturned.await(3, TimeUnit.SECONDS), "transport close blocked while holding the child monitor");
            assertTrue(competingThreadReturned.await(3, TimeUnit.SECONDS), "the parent-to-child lock order did not complete");
            assertNull(failure.get());
            assertTrue(channelsClosed.await(3, TimeUnit.SECONDS), "all channels must still be disposed after executor shutdown");
        } finally {
            context.shutdown();
        }
    }
}
