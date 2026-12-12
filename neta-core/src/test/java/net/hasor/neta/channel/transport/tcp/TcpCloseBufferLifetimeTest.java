/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.tcp;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Queue;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufProxy;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class TcpCloseBufferLifetimeTest {
    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void inputShutdownPreservesAnAlreadyCompletedRead() throws Exception {
        GatedAllocator allocator = new GatedAllocator();
        CountDownLatch received = new CountDownLatch(1);
        Queue<ByteBuf> delivered = new ConcurrentLinkedQueue<>();

        try (Endpoint endpoint = new Endpoint(allocator); ServerSocket server = server()) {
            TcpChannel channel = endpoint.connect(server);
            channel.subscribe(p -> p.isInbound() && p.isSuccess(), SubscribeMode.SYNC, p -> {
                delivered.add((ByteBuf) p.getData());
                received.countDown();
            });
            try (Socket peer = server.accept()) {
                allocator.armed.set(true);
                peer.getOutputStream().write(7);
                peer.getOutputStream().flush();
                try {
                    assertTrue(allocator.copying.await(3, TimeUnit.SECONDS));
                    assertTrue(delivered.isEmpty(), "the completed native read has not reached its subscriber");
                    Future<?> shutdown = channel.shutdownInput();
                    assertTrue(channel.isShutdownInput());
                    assertFalse(channel.isInputClosed());
                    assertFalse(shutdown.isDone(), "EOF must wait for the completed read callback");
                    assertTrue(delivered.isEmpty());
                    allocator.resume.countDown();
                    assertTrue(received.await(3, TimeUnit.SECONDS));
                    shutdown.get(3, TimeUnit.SECONDS);

                    assertEquals(1, delivered.size());
                    assertEquals(7, delivered.peek().getByte(0));
                    assertEquals(1, delivered.peek().refCnt());
                    channel.sendData(ByteBuf.wrap(new byte[] { 9 })).get(3, TimeUnit.SECONDS);
                    peer.setSoTimeout(3000);

                    assertEquals(9, peer.getInputStream().read(), "output remains usable after input shutdown");
                    assertFalse(channel.isClose());
                } finally {
                    allocator.resume.countDown();
                }
            }
        } finally {
            allocator.resume.countDown();
            for (ByteBuf buffer : delivered)
                buffer.release();
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forcedCloseStopsNativeWritesBeforeProtocolCleanup() throws Exception {
        CountDownLatch copying = new CountDownLatch(1);
        CountDownLatch resumeCopy = new CountDownLatch(1);
        CountDownLatch closing = new CountDownLatch(1);
        CountDownLatch resumeClose = new CountDownLatch(1);
        Queue<Throwable> errors = new ConcurrentLinkedQueue<>();
        ExecutorService threads = Executors.newFixedThreadPool(2);
        ByteBuf source = ByteBuf.wrap(new byte[] { 1, 2, 3, 4 });
        source.retain();
        try (Endpoint endpoint = new Endpoint(null); ServerSocket server = server()) {
            TcpChannel channel = endpoint.connect(server, ctx -> ctx.addLastDecoder("close-gate", new ProtoHandler<ByteBuf, ByteBuf>() {
                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                    return ProtoStatus.Next;
                }

                @Override
                public void onClose(ProtoContext context) {
                    closing.countDown();
                    await(resumeClose);
                }
            }));
            channel.subscribe(p -> !p.isSuccess(), SubscribeMode.SYNC, p -> errors.add(p.getError()));
            try (Socket peer = server.accept()) {
                ByteBuf body = new ByteBufProxy(source) {
                    @Override
                    public int readBuffer(ByteBuffer dst) {
                        copying.countDown();
                        await(resumeCopy);
                        return super.readBuffer(dst);
                    }
                };
                java.util.concurrent.Future<Future<?>> sending = threads.submit(() -> channel.sendData(body));
                java.util.concurrent.Future<?> cleanup = null;

                try {
                    assertTrue(copying.await(3, TimeUnit.SECONDS));
                    cleanup = threads.submit(channel::closeNow);

                    assertTrue(closing.await(3, TimeUnit.SECONDS));
                    assertEquals(2, source.refCnt(), "copy still owns the source");
                    endpoint.allocator.assertRetained(TcpSwapAllocator.SEND_CAPACITY, "copy still owns the swap");
                    assertTrue(channel.isInputClosed(), "read admission must stop before protocol cleanup");
                    assertTrue(channel.isOutputClosed(), "write admission must stop before protocol cleanup");
                    resumeCopy.countDown();
                    Future<?> sent = sending.get(3, TimeUnit.SECONDS);
                    try {
                        sent.get(3, TimeUnit.SECONDS);
                        fail("forced-close send completed successfully");
                    } catch (ExecutionException expected) {
                        assertNotNull(expected.getCause());
                    }
                    endpoint.allocator.awaitReleased(1);

                    assertTrue(errors.isEmpty(), "local close published a late I/O failure: " + errors);
                    assertFalse(cleanup.isDone(), "protocol cleanup is still blocked");
                    assertEquals(1, source.refCnt());
                    peer.setSoTimeout(3000);
                    assertEquals(-1, peer.getInputStream().read());
                } finally {
                    resumeCopy.countDown();
                    resumeClose.countDown();
                    sending.get(3, TimeUnit.SECONDS);
                    if (cleanup != null) {
                        cleanup.get(3, TimeUnit.SECONDS);
                    }
                }
            }
        } finally {
            resumeCopy.countDown();
            resumeClose.countDown();
            threads.shutdownNow();
            assertTrue(threads.awaitTermination(3, TimeUnit.SECONDS));
            if (source.refCnt() > 0) {
                source.release(source.refCnt());
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forcedCloseKeepsSourceAndSwapAliveDuringCopy() throws Exception {
        CountDownLatch copying = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        ExecutorService threads = Executors.newFixedThreadPool(2);
        ByteBuf source = ByteBuf.wrap(new byte[] { 1, 2, 3, 4 });
        source.retain();
        try (Endpoint endpoint = new Endpoint(null); ServerSocket server = server()) {
            TcpChannel channel = endpoint.connect(server);
            try (Socket peer = server.accept()) {
                ByteBuf body = new ByteBufProxy(source) {
                    @Override
                    public int readBuffer(ByteBuffer dst) {
                        copying.countDown();
                        await(resume);
                        return super.readBuffer(dst);
                    }
                };
                java.util.concurrent.Future<Future<?>> started = threads.submit(() -> channel.sendData(body));

                try {
                    assertTrue(copying.await(3, TimeUnit.SECONDS));
                    threads.submit(channel::closeNow).get(3, TimeUnit.SECONDS);
                    assertTrue(channel.isClose());
                    endpoint.allocator.assertRetained(TcpSwapAllocator.SEND_CAPACITY, "closed while copy still uses the swap buffer");
                    assertEquals(2, source.refCnt(), "source freed while copy still uses it");
                    resume.countDown();
                    Future<?> sent = started.get(3, TimeUnit.SECONDS);
                    try {
                        sent.get(3, TimeUnit.SECONDS);
                        fail("forced-close send completed successfully");
                    } catch (ExecutionException expected) {
                        assertNotNull(expected.getCause());
                    }

                    assertTrue(sent.isDone());
                    assertNotNull(sent.getCause());
                    endpoint.allocator.awaitReleased(1);
                    assertEquals(1, source.refCnt());
                    peer.setSoTimeout(3000);
                    assertEquals(-1, peer.getInputStream().read());
                } finally {
                    resume.countDown();
                    started.get(3, TimeUnit.SECONDS);
                }
            }
        } finally {
            resume.countDown();
            threads.shutdownNow();
            assertTrue(threads.awaitTermination(3, TimeUnit.SECONDS));
            if (source.refCnt() > 0) {
                source.release(source.refCnt());
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forcedCloseWaitsForReceiveCopyAndQueuedNativeCompletion() throws Exception {
        GatedAllocator allocator = new GatedAllocator();
        ExecutorService closer = Executors.newSingleThreadExecutor();

        try (Endpoint endpoint = new Endpoint(allocator); ServerSocket server = server()) {
            TcpChannel copyingChannel = endpoint.connect(server);
            try (Socket copyingPeer = server.accept()) {
                TcpChannel pendingChannel = endpoint.connect(server);
                try (Socket pendingPeer = server.accept()) {
                    allocator.armed.set(true);
                    copyingPeer.getOutputStream().write(new byte[] { 5, 6, 7, 8 });
                    try {
                        assertTrue(allocator.copying.await(3, TimeUnit.SECONDS));
                        closer.submit(() -> {
                            copyingChannel.closeNow();
                            pendingChannel.closeNow();
                        }).get(3, TimeUnit.SECONDS);
                        endpoint.allocator.assertRetained(TcpSwapAllocator.RECEIVE_CAPACITY * 2, "active receive and queued native completion still own their buffers");
                        allocator.resume.countDown();
                        endpoint.allocator.awaitReleased(2);
                    } finally {
                        allocator.resume.countDown();
                    }
                }
            }
        } finally {
            allocator.resume.countDown();
            closer.shutdownNow();
            assertTrue(closer.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forcedCloseKeepsPendingNativeWriteAliveUntilItsCallback() throws Exception {
        GatedAllocator allocator = new GatedAllocator();
        ExecutorService closer = Executors.newSingleThreadExecutor();

        try (Endpoint endpoint = new Endpoint(allocator); ServerSocket server = server()) {
            TcpChannel channel = endpoint.connect(server);
            try (Socket peer = server.accept()) {
                Future<?> sent = channel.sendData(ByteBuf.wrap(new byte[65536]));
                try {
                    sent.get(200, TimeUnit.MILLISECONDS);
                    fail("peer must exert write backpressure");
                } catch (TimeoutException expected) {
                    assertFalse(sent.isDone());
                }
                allocator.armed.set(true);
                peer.getOutputStream().write(17);
                try {
                    assertTrue(allocator.copying.await(3, TimeUnit.SECONDS));
                    closer.submit(channel::closeNow).get(3, TimeUnit.SECONDS);
                    endpoint.allocator.assertRetained(TcpSwapAllocator.SEND_CAPACITY, "write completion is queued behind the blocked IO thread");

                    assertTrue(sent.isDone());
                    assertNotNull(sent.getCause());
                    allocator.resume.countDown();
                    endpoint.allocator.awaitReleased(1);
                } finally {
                    allocator.resume.countDown();
                }
            }
        } finally {
            allocator.resume.countDown();
            closer.shutdownNow();
            assertTrue(closer.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS), "copy gate timed out");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static ServerSocket server() throws Exception {
        ServerSocket socket = new ServerSocket();
        socket.setReceiveBufferSize(1024);
        socket.bind(new InetSocketAddress("127.0.0.1", 0));
        socket.setSoTimeout(3000);
        return socket;
    }

    private static final class GatedAllocator extends TcpSwapAllocator {
        final AtomicBoolean  armed   = new AtomicBoolean();
        final CountDownLatch copying = new CountDownLatch(1);
        final CountDownLatch resume  = new CountDownLatch(1);

        @Override
        public ByteBuf buffer(int capacity) {
            if (this.armed.compareAndSet(true, false)) {
                this.copying.countDown();
                await(this.resume);
            }
            return super.buffer(capacity);
        }

    }

    private static final class Endpoint implements AutoCloseable {
        final         Queue<Throwable> failures = new ConcurrentLinkedQueue<>();
        final         NetManager       manager;
        private final TcpSwapAllocator allocator;
        private       int              channels;

        private Endpoint(GatedAllocator allocator) {
            NetConfig config = new NetConfig();
            config.setIoThreads(1);
            config.setTaskThreads(2);
            this.allocator = allocator != null ? allocator : new TcpSwapAllocator();
            config.setBufAllocator(this.allocator);

            config.setThreadFactory((loader, template) -> {
                AtomicInteger sequence = new AtomicInteger();
                return task -> {
                    Thread thread = new Thread(task, String.format(template, sequence.incrementAndGet()));
                    thread.setDaemon(true);
                    thread.setContextClassLoader(loader);
                    thread.setUncaughtExceptionHandler((failedThread, error) -> this.failures.add(error));
                    return thread;
                };
            });

            this.manager = new NetManager(config);
        }

        private TcpChannel connect(ServerSocket server) throws Exception {
            return this.connect(server, ctx -> {
            });
        }

        private TcpChannel connect(ServerSocket server, ProtoInitializer initializer) throws Exception {
            TcpSoConfig config = TcpProvider.newConfig();
            config.setSoWriteTimeoutMs(-1);
            config.setSoSndBuf(1024);
            config.setSwapRcvBuf(TcpSwapAllocator.RECEIVE_CAPACITY);
            config.setSwapSndBuf(TcpSwapAllocator.SEND_CAPACITY);
            TcpChannel channel = (TcpChannel) this.manager.connectAsync(server.getLocalSocketAddress(), initializer, config).get(3, TimeUnit.SECONDS);
            this.allocator.assertAllocated(++this.channels);
            return channel;
        }

        @Override
        public void close() throws Exception {
            this.manager.shutdown();
            assertTrue(this.failures.isEmpty(), "background failures: " + this.failures);
        }
    }
}
