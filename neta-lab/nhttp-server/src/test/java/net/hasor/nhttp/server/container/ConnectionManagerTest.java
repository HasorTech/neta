/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.container;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetConfig;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class ConnectionManagerTest {
    private static final int              CONTENDERS = 16;
    private              NetManager       network;
    private              ExecutorService  workers;
    private final        List<NetChannel> channels   = new ArrayList<>();

    @BeforeEach
    public void open() throws Exception {
        NetConfig config = new NetConfig();
        config.setIoThreads(2);
        config.setTaskThreads(2);
        this.network = new NetManager(config);
        this.workers = Executors.newFixedThreadPool(CONTENDERS);
        for (int i = 0; i < CONTENDERS; i++) {
            this.channels.add(this.network.connectSync(new VrtSocketAddress(i + 1), init -> {
            }, VrtSoConfig.asServer()));
        }
    }

    @AfterEach
    public void close() throws Exception {
        try {
            if (this.workers != null) {
                this.workers.shutdownNow();
                assertTrue(this.workers.awaitTermination(5, TimeUnit.SECONDS));
            }
        } finally {
            if (this.network != null) {
                this.network.shutdown();
            }
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentRegistrationCannotExceedOneConnection() throws Exception {
        verifyConcurrentAdmission(1);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void concurrentRegistrationCannotExceedSeveralConnections() throws Exception {
        verifyConcurrentAdmission(4);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void unlimitedRegistrationRetainsEveryConnection() throws Exception {
        verifyConcurrentAdmission(0);
    }

    private void verifyConcurrentAdmission(int limit) throws Exception {
        ConnectionManager manager = new ConnectionManager(limit, 0);
        int maximumAdmitted = 0;

        for (int round = 0; round < 64; round++) {
            CyclicBarrier ready = new CyclicBarrier(CONTENDERS);
            List<Future<Boolean>> attempts = new ArrayList<>();

            for (NetChannel channel : this.channels) {
                attempts.add(this.workers.submit(() -> {
                    ready.await(5, TimeUnit.SECONDS);
                    return manager.tryRegister(channel);
                }));
            }

            int admitted = 0;
            for (Future<Boolean> attempt : attempts) {
                if (attempt.get(5, TimeUnit.SECONDS)) {
                    admitted++;
                }
            }
            assertEquals(admitted, manager.getActiveCount());
            maximumAdmitted = Math.max(maximumAdmitted, admitted);

            List<Future<?>> releases = new ArrayList<>();
            for (NetChannel channel : this.channels) {
                releases.add(this.workers.submit(() -> {
                    manager.unregister(channel);
                    manager.unregister(channel);
                }));
            }
            for (Future<?> release : releases)
                release.get(5, TimeUnit.SECONDS);
            assertEquals(0, manager.getActiveCount(), "registered and rejected channels must leave no slot behind");
        }
        assertEquals(limit == 0 ? CONTENDERS : limit, maximumAdmitted, "maximum admitted in 64 concurrent rounds");
    }

    @Test
    public void rejectedConnectionDoesNotOwnOrReleaseAnotherSlot() {
        ConnectionManager manager = new ConnectionManager(1, 0);
        assertTrue(manager.tryRegister(this.channels.get(0)));
        assertFalse(manager.tryRegister(this.channels.get(1)));
        manager.unregister(this.channels.get(1));
        assertEquals(1, manager.getActiveCount());
        manager.unregister(this.channels.get(0));

        assertEquals(0, manager.getActiveCount());
        assertTrue(manager.tryRegister(this.channels.get(1)));
        manager.unregister(this.channels.get(1));
        assertEquals(0, manager.getActiveCount());
    }

    @Test
    public void idleDeadlineUsesElapsedMonotonicTime() throws InterruptedException {
        long beforeRegistration = System.nanoTime();
        ConnectionInfo info = new ConnectionInfo(this.channels.get(0));
        assertIdleBudgetElapsed(info, beforeRegistration);
        assertFalse(info.isIdle(60_000));
    }

    @Test
    public void lastConcurrentCompletionRestartsIdleBudget() throws InterruptedException {
        ConnectionInfo info = new ConnectionInfo(this.channels.get(0));
        info.requestStarted();
        info.requestStarted();
        assertFalse(info.isIdle(0));

        info.requestCompleted();
        assertFalse(info.isIdle(0));

        // Let the first completion's idle budget expire while the second request is active.
        TimeUnit.MILLISECONDS.sleep(100);
        long beforeCompletion = System.nanoTime();
        info.requestCompleted();

        assertTrue(info.isIdle(0));
        assertIdleBudgetElapsed(info, beforeCompletion);
    }

    private static void assertIdleBudgetElapsed(ConnectionInfo info, long beforeActivity) throws InterruptedException {
        while (!info.isIdle(20)) {
            assertTrue(System.nanoTime() - beforeActivity < TimeUnit.SECONDS.toNanos(5), "connection did not become idle");
            TimeUnit.MILLISECONDS.sleep(1);
        }

        assertTrue(System.nanoTime() - beforeActivity >= TimeUnit.MILLISECONDS.toNanos(20), "idle budget expired early");
    }

    @Test
    public void largeIdleBudgetDoesNotOverflowIntoImmediateEviction() {
        ConnectionInfo info = new ConnectionInfo(this.channels.get(0));
        assertFalse(info.isIdle(Long.MAX_VALUE));
        assertFalse(info.isIdle(Long.MAX_VALUE / 1_000_000 + 1));
    }

    @Test
    public void nonPositiveIdleBudgetKeepsEvictionDisabled() {
        for (long timeout : new long[] { 0, -1, Long.MIN_VALUE }) {
            ConnectionManager manager = new ConnectionManager(1, timeout);
            NetChannel channel = this.channels.get(0);
            assertTrue(manager.tryRegister(channel));
            manager.evictIdle();

            assertFalse(channel.isClose());
            assertEquals(1, manager.getActiveCount());
            manager.unregister(channel);
        }
    }
}
