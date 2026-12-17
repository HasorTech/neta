/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class NetChannelWaitReceiveTest {
    private       NetManager   neta;
    private       NetChannel   channel;
    private final List<Waiter> waiters = new ArrayList<>();

    @BeforeEach
    public void open() throws Throwable {
        this.neta = new NetManager();
        this.channel = this.neta.connectSync(new VrtSocketAddress(1), ctx -> ctx.addLastDecoder("consume", new ProtoHandler<Object, Object>() {
            @Override
            public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Object> src, ProtoSndQueue<Object> dst) {
                while (src.hasMore()) {
                    src.takeMessage();
                }
                return ProtoStatus.Next;
            }
        }), VrtSoConfig.asServer());
    }

    @AfterEach
    public void close() throws Throwable {
        try {
            for (Waiter waiter : this.waiters) {
                waiter.thread.interrupt();
            }
            for (Waiter waiter : this.waiters) {
                waiter.thread.join(3000);
                assertFalse(waiter.thread.isAlive(), "waiter did not terminate");
            }
            synchronized (this.channel.readTimeoutSyncObj) {
                assertEquals(0, this.channel.readWaiters);
            }
        } finally {
            this.neta.shutdown();
        }
    }

    @Test
    public void notificationWithoutReceiveDoesNotSucceed() throws Exception {
        Waiter waiter = start(200, TimeUnit.MILLISECONDS);
        awaitWaiting(waiter, 1);
        synchronized (this.channel.readTimeoutSyncObj) {
            this.channel.readTimeoutSyncObj.notifyAll();
        }

        assertInstanceOf(SoReadTimeoutException.class, waiter.result.get(3, TimeUnit.SECONDS));
        assertTrue(waiter.elapsed >= TimeUnit.MILLISECONDS.toNanos(200));
    }

    @Test
    public void subMillisecondDeadlineDoesNotWaitForever() throws Exception {
        Waiter waiter = start(100, TimeUnit.MICROSECONDS);
        assertInstanceOf(SoReadTimeoutException.class, waiter.result.get(3, TimeUnit.SECONDS));
        assertTrue(waiter.elapsed >= TimeUnit.MICROSECONDS.toNanos(100));
    }

    @Test
    public void zeroTimeoutDoesNotWaitForever() throws Exception {
        assertInstanceOf(SoReadTimeoutException.class, start(0, TimeUnit.SECONDS).result.get(3, TimeUnit.SECONDS));
    }

    @Test
    public void negativeTimeoutIsRejectedBeforeConversion() throws Exception {
        assertInstanceOf(IllegalArgumentException.class, start(-1, TimeUnit.NANOSECONDS).result.get(3, TimeUnit.SECONDS));
    }

    @Test
    public void nullUnitIsRejected() throws Exception {
        assertInstanceOf(NullPointerException.class, start(1, null).result.get(3, TimeUnit.SECONDS));
    }

    @Test
    public void oneReceiveWakesEveryRegisteredWaiter() throws Throwable {
        for (int i = 0; i < 8; i++) {
            Waiter waiter = start(3, TimeUnit.SECONDS);
            awaitWaiting(waiter, i + 1);
        }
        this.channel.notifyRcv(new Object[] { "data" });
        for (Waiter waiter : this.waiters) {
            assertNull(waiter.result.get(3, TimeUnit.SECONDS));
        }
    }

    @Test
    public void singleReceiveWakesRegisteredWaiter() throws Throwable {
        Waiter waiter = start(3, TimeUnit.SECONDS);
        awaitWaiting(waiter, 1);
        this.channel.notifyRcvSingle("data");
        assertNull(waiter.result.get(3, TimeUnit.SECONDS));
    }

    @Test
    public void receiveBeforeRegistrationDoesNotSatisfyNextWait() throws Throwable {
        this.channel.notifyRcvSingle("old data");
        Waiter waiter = start(50, TimeUnit.MILLISECONDS);
        assertInstanceOf(SoReadTimeoutException.class, waiter.result.get(3, TimeUnit.SECONDS));
        assertTrue(waiter.elapsed >= TimeUnit.MILLISECONDS.toNanos(50));
    }

    @Test
    public void interruptionUnregistersTheWaiter() throws Exception {
        Waiter waiter = start(3, TimeUnit.SECONDS);
        awaitWaiting(waiter, 1);
        waiter.thread.interrupt();
        assertInstanceOf(InterruptedException.class, waiter.result.get(3, TimeUnit.SECONDS));
    }

    private Waiter start(int timeout, TimeUnit unit) {
        Waiter waiter = new Waiter(timeout, unit);
        this.waiters.add(waiter);
        waiter.thread.start();
        return waiter;
    }

    private void awaitWaiting(Waiter waiter, int count) throws Exception {
        long start = System.nanoTime();
        while (System.nanoTime() - start < TimeUnit.SECONDS.toNanos(3)) {
            synchronized (this.channel.readTimeoutSyncObj) {
                Thread.State state = waiter.thread.getState();
                if (this.channel.readWaiters == count && (state == Thread.State.TIMED_WAITING || state == Thread.State.WAITING)) {
                    return;
                }
            }
            assertFalse(waiter.result.isDone(), "wait ended before receiving data");
            Thread.sleep(1);
        }

        fail("waiter did not register");
    }

    private final class Waiter {
        private final CompletableFuture<Throwable> result = new CompletableFuture<>();
        private final Thread                       thread;
        private       long                         elapsed;

        private Waiter(int timeout, TimeUnit unit) {
            this.thread = new Thread(() -> {
                long start = System.nanoTime();
                Throwable failure = null;

                try {
                    channel.waitReceive(timeout, unit);
                } catch (Throwable e) {
                    failure = e;
                }

                this.elapsed = System.nanoTime() - start;
                this.result.complete(failure);
            }, "receive-wait-test");
        }
    }
}
