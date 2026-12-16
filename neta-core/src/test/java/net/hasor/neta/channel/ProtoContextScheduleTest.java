/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.string.StringDuplex;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class ProtoContextScheduleTest {
    @Test
    void workerCanSendWithoutAnotherInboundOrOutboundMessage() throws Exception {
        try (NetManager neta = new NetManager(); ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            var capture = new ProtoContextCapture();
            neta.connectSync(server.getLocalSocketAddress(), capture.wrap(p -> p.addLast("text", new StringDuplex())), TcpProvider.newConfig());
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(3000);
                var threads = new LinkedBlockingQueue<String>();
                ProtoContext context = capture.context();
                var timer = context.schedule(() -> {
                    threads.add(Thread.currentThread().getName());
                    context.sendData("A");
                }, 0, TimeUnit.MILLISECONDS);

                assertEquals('A', peer.getInputStream().read());
                assertTrue(threads.remove().startsWith("Neta-Worker-"));
                assertTrue(timer.isExpired());
                assertFalse(timer.cancel());
            }
        }
    }

    @Test
    void cancelledAndClosedTimersDoNotRun() throws Exception {
        try (NetManager neta = new NetManager()) {
            var capture = new ProtoContextCapture();
            NetChannel channel = neta.connectSync(new VrtSocketAddress(188), capture::capture, VrtSoConfig.asServer());
            var context = capture.context();
            var calls = new AtomicInteger();
            var cancelled = context.schedule(calls::incrementAndGet, 1, TimeUnit.DAYS);
            var pending = context.schedule(calls::incrementAndGet, 1, TimeUnit.DAYS);
            assertTrue(cancelled.cancel());
            channel.close().get(3, TimeUnit.SECONDS);

            assertTrue(pending.isCancelled());
            assertEquals(0, calls.get());
            assertThrows(IllegalStateException.class, () -> context.schedule(calls::incrementAndGet, 0, TimeUnit.MILLISECONDS));
        }
    }

    @Test
    void closingBranchSuppressesExpiredTaskWithoutCancellingSibling() throws Exception {
        try (NetManager neta = new NetManager()) {
            var capture = new ProtoContextCapture();
            NetChannel channel = neta.connectSync(new VrtSocketAddress(189), capture::capture, VrtSoConfig.asServer());
            var child = new ProtoContextService(capture.service(), 8, 8, null, null);
            var sibling = new ProtoContextService(capture.service(), 8, 8, null, null);
            var events = new LinkedBlockingQueue<String>();
            synchronized (channel) {
                // Keep the worker out until the timer has expired and the branch has closed.
                var queued = child.schedule(() -> events.add("closed"), 0, TimeUnit.MILLISECONDS);
                var pending = child.schedule(() -> events.add("pending"), 1, TimeUnit.DAYS);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (!queued.isExpired() && System.nanoTime() < deadline) {
                    Thread.sleep(5);
                }
                assertTrue(queued.isExpired());
                child.getChainRoot().onClose(child);
                assertTrue(pending.isCancelled());
            }
            sibling.schedule(() -> events.add("sibling"), 0, TimeUnit.MILLISECONDS);
            assertEquals("sibling", events.poll(3, TimeUnit.SECONDS));
            assertTrue(events.isEmpty());
        }
    }
}
