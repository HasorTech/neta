/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.tcp;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Arrays;
import java.util.Queue;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class TcpConnectLifecycleTest {
    @Test
    public void cancelledConnectCallbackDoesNotActivateOrLeakTheChannel() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger activated = new AtomicInteger();

        try (Endpoint endpoint = new Endpoint(); ServerSocket listener = listener()) {
            ((SoContextService) endpoint.manager.getContext()).getIoExecutor().execute(() -> {
                entered.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        endpoint.errors.add(new AssertionError("connect gate not released"));
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                Future<NetChannel> connected = endpoint.connect(listener, ctx -> ctx.addLastDecoder(new ProtoHandler<Object, Object>() {
                    @Override
                    public void onActive(ProtoContext context) {
                        activated.incrementAndGet();
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                        return ProtoStatus.Next;
                    }
                }));
                try (Socket peer = listener.accept()) {
                    assertTrue(connected.cancel());
                    release.countDown();
                    peer.setSoTimeout(3000);

                    assertEquals(-1, peer.getInputStream().read());
                    assertEquals(0, activated.get());
                    assertTrue(connected.isCancelled());
                }
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    public void cancellationClosesSocketBeforeTheConnectCallbackCanRun() throws Exception {
        assertPendingConnectClosed(false);
    }

    @Test
    public void shutdownClosesSocketBeforeTheConnectCallbackCanRun() throws Exception {
        assertPendingConnectClosed(true);
    }

    private static void assertPendingConnectClosed(boolean shutdown) throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger initialized = new AtomicInteger();

        try (Endpoint endpoint = new Endpoint(); ServerSocket listener = listener()) {
            ((SoContextService) endpoint.manager.getContext()).getIoExecutor().execute(() -> {
                entered.countDown();
                try {
                    if (!release.await(10, TimeUnit.SECONDS)) {
                        endpoint.errors.add(new AssertionError("connect callback gate not released"));
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });

            FutureTask<Void> shutdownTask = null;
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));
                Future<NetChannel> connected = endpoint.connect(listener, ctx -> initialized.incrementAndGet());
                try (Socket peer = listener.accept()) {
                    assertFalse(connected.isDone());
                    if (shutdown) {
                        shutdownTask = endpoint.start(() -> {
                            endpoint.manager.shutdown();
                            return null;
                        });
                    } else {
                        assertTrue(connected.cancel());
                    }
                    peer.setSoTimeout(3000);

                    assertEquals(-1, peer.getInputStream().read(), "pending connect must close without running its callback");
                    assertTrue(connected.isDone(), "pending connect future must terminate before callback execution");
                    assertEquals(0, initialized.get());
                    assertEquals(shutdown, connected.getCause() != null);
                    assertEquals(!shutdown, connected.isCancelled());
                }
            } finally {
                release.countDown();
                if (shutdownTask != null) {
                    shutdownTask.get(10, TimeUnit.SECONDS);
                }
            }
        }
    }

    @Test
    public void completedConnectionHasItsBoundLocalAddress() throws Exception {

        try (Endpoint endpoint = new Endpoint(); ServerSocket listener = listener()) {
            Future<NetChannel> connected = endpoint.connect(listener, ctx -> {
            });
            try (Socket peer = listener.accept()) {
                NetChannel channel = connected.get(3, TimeUnit.SECONDS);
                assertEquals(peer.getRemoteSocketAddress(), channel.getLocalAddr());
                channel.closeNow();
            }
        }
    }

    @Test
    public void pendingReadAndEofShutdownHaveNoUncaughtOwnedThreadFailures() throws Exception {
        int iterations = Integer.getInteger("neta.test.shutdownIterations", 64);
        assertTrue(iterations > 0);
        System.out.println("Owned TCP read/EOF shutdown iterations: " + iterations);
        for (int iteration = 0; iteration < iterations; iteration++) {
            try (Endpoint endpoint = new Endpoint(); ServerSocket listener = listener()) {
                Future<NetChannel> connected = endpoint.connect(listener, ctx -> ctx.addLastDecoder(new ProtoHandler<ByteBuf, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                        while (src.hasMore()) {
                            src.takeMessage().release();
                        }
                        return ProtoStatus.Next;
                    }
                }));
                try (Socket peer = listener.accept()) {
                    connected.get(3, TimeUnit.SECONDS);
                    peer.getOutputStream().write(new byte[] { 1, 2, 3, 4 });
                    if ((iteration & 1) == 0) {
                        peer.shutdownOutput();
                    }
                }
            }
        }
    }

    @Test
    public void acceptedInitializationFailureClosesSocketAndBuffers() throws Exception {
        AtomicReference<TcpChannel> channel = new AtomicReference<>();
        CountDownLatch closed = new CountDownLatch(1);

        try (Endpoint endpoint = new Endpoint()) {
            NetListen listener = endpoint.start(() -> endpoint.manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> ctx.addLastDecoder(new ProtoHandler<Object, Object>() {
                @Override
                public void onInit(String name, int bufferSize, ProtoContext context) throws Throwable {
                    channel.set((TcpChannel) context.getChannel());
                    throw new IOException("accepted initialization rejected");
                }

                @Override
                public void onClose(ProtoContext context) {
                    closed.countDown();
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                    return ProtoStatus.Next;
                }
            }), swapConfig())).get(3, TimeUnit.SECONDS);
            try (Socket peer = new Socket("127.0.0.1", listener.getListenPort())) {
                peer.setSoTimeout(3000);
                assertEquals(-1, peer.getInputStream().read());
                assertTrue(closed.await(3, TimeUnit.SECONDS));
                assertNotNull(channel.get());
                channel.get().close().get(3, TimeUnit.SECONDS);

                endpoint.assertReleased(channel.get());
            }
        }
    }

    @Test
    public void interruptedShutdownDrainsAlreadyQueuedNativeCallbacks() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);

        try (Endpoint endpoint = new Endpoint(); ServerSocket listener = listener()) {
            Future<NetChannel> connected = endpoint.connect(listener, ctx -> {
            });
            try (Socket peer = listener.accept()) {
                TcpChannel channel = (TcpChannel) connected.get(3, TimeUnit.SECONDS);
                ThreadPoolExecutor io = (ThreadPoolExecutor) ((SoContextService) endpoint.manager.getContext()).getIoExecutor();
                io.execute(() -> {
                    entered.countDown();
                    boolean interrupted = false;
                    try {
                        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                        while (release.getCount() != 0 && System.nanoTime() - deadline < 0) {
                            try {
                                release.await(25, TimeUnit.MILLISECONDS);
                            } catch (InterruptedException e) {
                                interrupted = true;
                            }
                        }
                        if (release.getCount() != 0) {
                            endpoint.errors.add(new AssertionError("IO gate not released"));
                        }
                    } finally {
                        if (interrupted) {
                            Thread.currentThread().interrupt();
                        }
                    }
                });
                try {
                    assertTrue(entered.await(3, TimeUnit.SECONDS));
                    peer.getOutputStream().write(17);
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                    while (io.getQueue().isEmpty() && System.nanoTime() - deadline < 0) {
                        Thread.sleep(1);
                    }

                    assertFalse(io.getQueue().isEmpty(), "native read callback was not queued");
                    assertTrue(endpoint.start(() -> {
                        Thread.currentThread().interrupt();
                        endpoint.manager.shutdown();
                        return Thread.currentThread().isInterrupted();
                    }).get(3, TimeUnit.SECONDS));
                    release.countDown();

                    assertTrue(io.awaitTermination(3, TimeUnit.SECONDS));
                    endpoint.assertReleased(channel);
                } finally {
                    release.countDown();
                }
            }
        }
    }

    @Test
    public void initializationFailureClosesSocketCallbacksAndSwapBuffers() throws Exception {
        AtomicReference<TcpChannel> channel = new AtomicReference<>();
        AtomicInteger closed = new AtomicInteger();

        try (Endpoint endpoint = new Endpoint(); ServerSocket listener = listener()) {
            Future<NetChannel> connected = endpoint.connect(listener, ctx -> ctx.addLastDecoder(new ProtoHandler<Object, Object>() {
                @Override
                public void onInit(String name, int bufferSize, ProtoContext context) throws Throwable {
                    channel.set((TcpChannel) context.getChannel());
                    throw new IOException("initialization rejected");
                }

                @Override
                public void onClose(ProtoContext context) {
                    closed.incrementAndGet();
                }

                @Override
                public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                    return ProtoStatus.Next;
                }
            }));
            try (Socket peer = listener.accept()) {
                try {
                    connected.get(3, TimeUnit.SECONDS);
                    fail("initialization failure reported as success");
                } catch (ExecutionException expected) {
                    assertEquals("initialization rejected", expected.getCause().getMessage());
                }
                assertTrue(channel.get().isClose());
                channel.get().close().get(3, TimeUnit.SECONDS);

                assertEquals(1, closed.get());
                endpoint.assertReleased(channel.get());
                peer.setSoTimeout(3000);
                assertEquals(-1, peer.getInputStream().read());
            }
        }
    }

    private static TcpSoConfig swapConfig() {
        TcpSoConfig config = TcpProvider.newConfig();
        config.setSwapRcvBuf(TcpSwapAllocator.RECEIVE_CAPACITY);
        config.setSwapSndBuf(TcpSwapAllocator.SEND_CAPACITY);
        return config;
    }

    private static ServerSocket listener() throws IOException {
        ServerSocket listener = new ServerSocket();
        listener.bind(new InetSocketAddress("127.0.0.1", 0));
        listener.setSoTimeout(3000);
        return listener;
    }

    private static final class Endpoint implements AutoCloseable {
        private final NetManager       manager;
        private final TcpSwapAllocator allocator = new TcpSwapAllocator();
        private final Queue<Throwable> errors    = new ConcurrentLinkedQueue<>();
        private final ThreadGroup      threads   = new ThreadGroup("tcp-connect-lifecycle") {
            @Override
            public void uncaughtException(Thread thread, Throwable error) {
                errors.add(new AssertionError(thread.getName(), error));
            }
        };

        private Endpoint() {
            NetConfig config = new NetConfig();
            config.setIoThreads(1);
            config.setTaskThreads(2);
            config.setBufAllocator(this.allocator);
            config.setThreadFactory((loader, template) -> {
                AtomicInteger sequence = new AtomicInteger();
                return task -> {
                    Thread thread = new Thread(threads, task, String.format(template, sequence.incrementAndGet()));
                    thread.setDaemon(true);
                    thread.setContextClassLoader(loader);
                    thread.setUncaughtExceptionHandler((worker, error) -> errors.add(error));
                    return thread;
                };
            });

            this.manager = new NetManager(config);
        }

        private Future<NetChannel> connect(ServerSocket listener, ProtoInitializer initializer) throws Exception {
            // JDK internal pollers inherit this group, unlike the configurable Neta workers.
            return start(() -> manager.connectAsync(listener.getLocalSocketAddress(), initializer, swapConfig())).get(3, TimeUnit.SECONDS);
        }

        private void assertReleased(TcpChannel channel) throws InterruptedException {
            assertTrue(channel.isClose());
            this.allocator.awaitReleased(1);
        }

        private <T> FutureTask<T> start(Callable<T> action) {
            FutureTask<T> task = new FutureTask<>(action);
            Thread thread = new Thread(threads, task, "tcp-connect-driver");
            thread.setDaemon(true);
            thread.start();
            return task;
        }

        @Override
        public void close() throws Exception {
            manager.shutdown();
            Thread[] owned = new Thread[Math.max(16, threads.activeCount() * 2)];
            int count = threads.enumerate(owned);

            for (int i = 0; i < count; i++) {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (owned[i].isAlive() && System.nanoTime() - deadline < 0) {
                    owned[i].join(25);
                }
                assertFalse(owned[i].isAlive(), "owned thread did not stop: " + owned[i].getName() + " " + Arrays.toString(owned[i].getStackTrace()));
            }
            if (!errors.isEmpty()) {
                throw new AssertionError("uncaught owned-thread failure", errors.peek());
            }
        }
    }
}
