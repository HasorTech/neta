/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.concurrent.ThreadUtils;
import net.hasor.cobble.concurrent.future.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class SoTaskExecutorSchedulingTest extends SoTaskExecutorTestSupport {
    @Test
    @Timeout(10)
    void rejectedRetryNotifiesOnWorkerWithoutBlockingOtherDeadlines() throws Exception {
        try (Fixture fixture = new Fixture()) {
            SoIoExecutor io = new SoIoExecutor(1, Thread::new);
            CountDownLatch retry = new CountDownLatch(1), release = new CountDownLatch(1);
            CompletableFuture<Thread> listener = new CompletableFuture<>();
            AtomicInteger attempts = new AtomicInteger();
            try {
                Future<Void> write = fixture.executor.submitSoTask(new DefaultSoTask() {
                    @Override
                    protected void doWork(int count) {
                        attempts.incrementAndGet();
                        await(retry);
                        delayTask(1, TimeUnit.MILLISECONDS);
                    }
                }, null, io);
                write.onFinal(result -> {
                    listener.complete(Thread.currentThread());
                    await(release);
                });
                io.shutdown();
                retry.countDown();
                Thread callback = listener.get(2, TimeUnit.SECONDS);
                assertNotSame(fixture.timerThread.get(), callback);
                assertEquals("shutdown-test-worker", callback.getName());

                // A slow queue purge must not delay a different socket's next write.
                SoIoExecutor other = new SoIoExecutor(1, Thread::new);
                try {
                    assertTrue(fixture.executor.submitSoTask(new DefaultSoTask() {
                        {
                            delayTask(1, TimeUnit.MILLISECONDS);
                        }

                        @Override
                        protected void doWork(int count) {
                            finishTask();
                        }
                    }, true, other).get(1, TimeUnit.SECONDS));
                } finally {
                    other.shutdown();
                }
                assertEquals(1, attempts.get());
                assertInstanceOf(RejectedExecutionException.class, write.getCause());
            } finally {
                retry.countDown();
                release.countDown();
                io.shutdown();
            }
        }
    }

    @Test
    @Timeout(10)
    void cancellationAndCloseSettleRejectedWritesOnceOutsideTimer() throws Exception {
        try (Fixture fixture = new Fixture()) {
            SoIoExecutor io = new SoIoExecutor(1, Thread::new);
            io.shutdown();
            CountDownLatch release = new CountDownLatch(1), entered = new CountDownLatch(1);
            AtomicInteger calls = new AtomicInteger(), callbacks = new AtomicInteger(), onTimer = new AtomicInteger();
            var pending = new ArrayList<Future<Void>>();
            try {
                fixture.executor.tryExecute(() -> {
                    entered.countDown();
                    await(release);
                });
                assertTrue(entered.await(2, TimeUnit.SECONDS));
                for (int i = 0; i < 128; i++) {
                    int delay = i % 4 < 2 ? 1 : 60000;
                    Future<Void> write = fixture.executor.submitSoTask(new DefaultSoTask() {
                        {
                            delayTask(delay, TimeUnit.MILLISECONDS);
                        }

                        @Override
                        protected void doWork(int count) {
                            calls.incrementAndGet();
                            finishTask();
                        }
                    }, null, io);
                    write.onFinal(result -> {
                        if (Thread.currentThread() == fixture.timerThread.get()) {
                            onTimer.incrementAndGet();
                        }
                        callbacks.incrementAndGet();
                    });
                    pending.add(write);
                }
                // Cross the short deadlines while the only worker is still busy.
                fixture.executor.timer.schedule(() -> {
                }, 2, TimeUnit.MILLISECONDS).get(2, TimeUnit.SECONDS);
                for (int i = 0; i < pending.size(); i += 2) {
                    assertTrue(pending.get(i).cancel(false));
                }
            } finally {
                release.countDown();
            }
            fixture.executor.close();
            assertEquals(0, onTimer.get());
            assertEquals(0, calls.get());
            assertEquals(pending.size(), callbacks.get());
            for (int i = 0; i < pending.size(); i++) {
                Future<Void> write = pending.get(i);
                if (i % 2 == 0) {
                    assertTrue(write.isCancelled());
                } else if (i % 4 == 1) {
                    assertInstanceOf(RejectedExecutionException.class, write.getCause());
                } else {
                    assertInstanceOf(IllegalStateException.class, write.getCause());
                }
            }
        }
    }

    @Test
    @Timeout(10)
    void oneSchedulerDispatchesWritesWhileTimeoutCallbackOccupiesWorker() throws Exception {
        NetConfig config = new NetConfig();
        config.setIoThreads(1);
        config.setTaskThreads(1);
        AtomicInteger timers = new AtomicInteger();
        config.setThreadFactory((loader, name) -> {
            var factory = ThreadUtils.threadFactory(loader, name, true);
            return action -> {
                if (name.contains("Timer")) {
                    timers.incrementAndGet();
                }
                return factory.newThread(action);
            };
        });
        SoContextService context = new SoContextService(config, null);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<String> entered = new CompletableFuture<>();
        net.hasor.cobble.concurrent.timer.Timeout pending;
        try {
            pending = context.scheduleTimeout(timeout -> fail("cancelled deadline"), 1, TimeUnit.DAYS);
            var active = context.scheduleTimeout(timeout -> {
                entered.complete(Thread.currentThread().getName());
                release.await(5, TimeUnit.SECONDS);
            }, 1, TimeUnit.MILLISECONDS);
            assertTrue(entered.get(2, TimeUnit.SECONDS).startsWith("Neta-Worker-"));
            assertTrue(active.isExpired());
            assertFalse(active.cancel());
            var write = context.submitWrite(new DefaultSoTask() {
                {
                    delayTask(1, TimeUnit.MILLISECONDS);
                }

                @Override
                protected void doWork(int retry) {
                    assertTrue(NetChannel.isCurrentThreadInIoThread());
                    finishTask();
                }
            }, true);
            assertTrue(write.get(2, TimeUnit.SECONDS));
            assertEquals(1, timers.get());
        } finally {
            release.countDown();
            context.shutdown();
        }
        assertTrue(pending.isCancelled());
        assertThrows(IllegalStateException.class, () -> context.scheduleTimeout(t -> {
        }, 1, TimeUnit.SECONDS));
    }

    @Test
    @Timeout(10)
    public void writeRetriesStayOnIoThreads() throws Exception {
        SoContextService context = WriteRetryTestHelper.createContextService();
        AtomicInteger attempts = new AtomicInteger();
        try {
            Future<Void> sent = context.submitWrite(new DefaultSoTask() {
                @Override
                protected void doWork(int retry) {
                    assertTrue(NetChannel.isCurrentThreadInIoThread());
                    assertEquals(retry, attempts.getAndIncrement());
                    if (retry == 0) {
                        this.continueTask();
                    } else if (retry == 1) {
                        this.delayTask(5, TimeUnit.MILLISECONDS);
                    } else {
                        this.finishTask();
                    }
                }
            }, null);
            sent.get(3, TimeUnit.SECONDS);
            assertEquals(3, attempts.get());
        } finally {
            context.shutdown();
        }
        assertFalse(context.dispatchReceive(() -> fail("receive accepted after shutdown")));
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void earlierDeadlineWakesSchedulerAndDoesNotRunOnTimerThread() throws Exception {
        try (Fixture fixture = new Fixture()) {
            Future<Void> later = fixture.executor.submitSoTask(delayed(new AtomicInteger()), null);
            Thread timerThread = fixture.timerThread.get();
            assertNotNull(timerThread);
            long submitted = System.nanoTime();
            Future<Boolean> sooner = fixture.executor.submitSoTask(new DefaultSoTask() {
                {
                    delayTask(2, TimeUnit.MILLISECONDS);
                }

                @Override
                protected void doWork(int retry) {
                    assertNotSame(timerThread, Thread.currentThread());
                    assertTrue(System.nanoTime() - submitted >= TimeUnit.MILLISECONDS.toNanos(2));
                    finishTask();
                }
            }, true);
            assertTrue(sooner.get(3, TimeUnit.SECONDS));
            assertFalse(later.isDone());
            later.cancel();
            fixture.awaitIdleTimer();
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void timerStartupFailureFailsTheReturnedFuture() throws Exception {
        RejectedExecutionException startupFailure = new RejectedExecutionException("timer thread could not start");
        try (Fixture fixture = new Fixture(startupFailure)) {
            Future<Void> result = fixture.executor.submitSoTask(delayed(new AtomicInteger()), null);
            assertTrue(result.isDone());
            assertSame(startupFailure, result.getCause());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void normalImmediateAndDelayedRetryCompleteOnce() throws Exception {
        try (Fixture fixture = new Fixture()) {
            AtomicInteger ran = new AtomicInteger(), completed = new AtomicInteger();
            Future<String> result = fixture.executor.submitSoTask(new DefaultSoTask() {
                @Override
                protected void doWork(int retry) {
                    assertEquals(retry, ran.getAndIncrement());
                    if (retry == 0) {
                        delayTask(20, TimeUnit.MILLISECONDS);
                    } else {
                        finishTask();
                    }
                }
            }, "done");
            result.onFinal(future -> completed.incrementAndGet());
            assertEquals("done", result.get(3, TimeUnit.SECONDS));

            fixture.executor.close();

            assertEquals(2, ran.get());
            assertEquals(1, completed.get());
        }
    }
}
