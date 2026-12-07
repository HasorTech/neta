/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class NetManagerProviderLifecycleTest {
    @Test
    public void concurrentAliasesCreateOneOwnedChannelGroup() throws Exception {
        Queue<Throwable> failures = new ConcurrentLinkedQueue<>();
        ThreadGroup owned = new ThreadGroup("provider-first-use") {
            @Override
            public void uncaughtException(Thread thread, Throwable error) {
                failures.add(new AssertionError(thread.getName(), error));
            }
        };
        ExecutorService workers = Executors.newFixedThreadPool(4, task -> {
            Thread thread = new Thread(owned, task, "provider-first-use-driver");
            thread.setDaemon(true);
            return thread;
        });
        TestManager manager = new TestManager();
        CountDownLatch ready = new CountDownLatch(4);
        CountDownLatch start = new CountDownLatch(1);

        try {
            List<Future<AsyncChannelProvider>> results = new ArrayList<>();
            for (String alias : new String[] { "TCP", "tcp", "Tcp", "tCP" }) {
                results.add(workers.submit(() -> {
                    ready.countDown();
                    assertTrue(start.await(3, TimeUnit.SECONDS));
                    return manager.lookup(alias);
                }));
            }

            assertTrue(ready.await(3, TimeUnit.SECONDS));

            start.countDown();
            AsyncChannelProvider first = results.get(0).get(3, TimeUnit.SECONDS);
            for (Future<AsyncChannelProvider> result : results) {
                assertSame(first, result.get(3, TimeUnit.SECONDS));
            }

            assertEquals(1, manager.providerCount());
        } finally {
            start.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(3, TimeUnit.SECONDS));

            manager.shutdown();
        }

        Thread[] threads = new Thread[Math.max(16, owned.activeCount() * 2)];
        int count = owned.enumerate(threads);

        for (int i = 0; i < count; i++) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (threads[i].isAlive() && System.nanoTime() - deadline < 0) {
                threads[i].join(25);
            }

            assertFalse(threads[i].isAlive(), "leaked channel-group thread: " + Arrays.toString(threads[i].getStackTrace()));
        }
        if (!failures.isEmpty()) {
            throw new AssertionError("uncaught provider failure", failures.peek());
        }
    }

    @Test
    public void shutdownRejectsPreviouslyUnusedTransportWithoutCreatingAProvider() throws Exception {
        TestManager manager = new TestManager();
        manager.shutdown();
        net.hasor.cobble.concurrent.future.Future<NetChannel> result = manager.connectAsync(new InetSocketAddress("127.0.0.1", 9), ctx -> fail("closed manager initialized a connection"), SoConfig.TCP());
        assertTrue(result.isDone());
        assertTrue(result.getCause() instanceof SoCloseException);

        try {
            manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> { }, SoConfig.TCP());
            fail("closed manager created a listener");
        } catch (SoCloseException expected) {
            assertEquals(0, manager.providerCount());
        }
    }

    private static final class TestManager extends NetManager {
        private AsyncChannelProvider lookup(String protocol) throws IOException {
            return this.findProvider(protocol);
        }

        private int providerCount() {
            return this.providerMap.size();
        }
    }
}
