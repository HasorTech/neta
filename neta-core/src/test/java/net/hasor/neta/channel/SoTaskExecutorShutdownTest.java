/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.concurrent.future.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class SoTaskExecutorShutdownTest extends SoTaskExecutorTestSupport {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void terminalFuturesDoNotRetainTheirTaskOrExecutor() throws Exception {
        List<Future<Void>> futures = new ArrayList<>();
        List<WeakReference<?>> released = terminalTasks(futures);
        try {
            assertTrue(futures.stream().allMatch(Future::isDone));
            awaitCollection(released);
        } finally {
            Reference.reachabilityFence(futures);
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void immediateAdmissionCrossingCloseCompletesItsFuture() throws Exception {
        verifyAdmissionRace(false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void delayedAdmissionCrossingCloseCompletesItsFuture() throws Exception {
        verifyAdmissionRace(true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closeRejectsOutstandingDelayWithoutWaitingForItsDeadline() throws Exception {
        try (Fixture fixture = new Fixture()) {
            AtomicInteger ran = new AtomicInteger(), completions = new AtomicInteger();
            Future<Void> result = fixture.executor.submitSoTask(delayed(ran), null);
            result.onFinal(future -> completions.incrementAndGet());
            fixture.executor.close();

            assertTrue(result.isDone(), "close left a delayed future pending");
            assertNotNull(result.getCause());
            assertEquals(1, completions.get());
            assertEquals(0, ran.get());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void submissionAfterCloseIsRejected() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.executor.close();
            AtomicInteger ran = new AtomicInteger();
            Future<Void> result = fixture.executor.submitSoTask(new SimpleTask(ran::incrementAndGet), null);
            assertTrue(result.isDone());
            assertNotNull(result.getCause());
            assertEquals(0, ran.get());
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void delayedFailureCallbackCanWaitForAnotherCloser() throws Exception {
        try (Fixture fixture = new Fixture()) {
            Future<Void> result = fixture.executor.submitSoTask(delayed(new AtomicInteger()), null);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            AtomicReference<Thread> closer = new AtomicReference<>();
            result.onFailed(future -> {
                CompletableFuture<Void> closed = new CompletableFuture<>();
                Thread thread = new Thread(() -> {
                    try {
                        fixture.executor.close();
                        closed.complete(null);
                    } catch (Throwable error) {
                        closed.completeExceptionally(error);
                    }
                }, "reentrant-executor-close");
                closer.set(thread);
                thread.start();
                try {
                    closed.get(3, TimeUnit.SECONDS);
                } catch (Throwable error) {
                    failure.set(error);
                }
            });
            fixture.executor.close();
            assertNotNull(closer.get(), "delayed rejection callback did not execute");

            closer.get().join(3000);
            assertNull(failure.get(), "completion callback held the delayed registry lock");
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void workerCanCloseItsExecutorWithoutInterruptingItself() throws Exception {
        try (Fixture fixture = new Fixture()) {
            Future<Boolean> result = fixture.executor.submitSoTask(new SimpleTask(() -> {
                fixture.executor.close();
                assertFalse(Thread.currentThread().isInterrupted(), "executor waited for and interrupted its own closing worker");
            }), true);
            assertTrue(result.get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void throwingDelayedObserversDoNotStopCloseOrStrandWaiters() throws Exception {
        Thread[] threads = new Thread[16];
        List<FutureTask<Throwable>> results = new ArrayList<>();
        AtomicInteger ran = new AtomicInteger(), notified = new AtomicInteger();

        try (Fixture fixture = new Fixture()) {
            try {
                for (int i = 0; i < threads.length; i++) {
                    Future<Void> future = fixture.executor.submitSoTask(delayed(ran), null);
                    future.onFailed(failed -> {
                        notified.incrementAndGet();
                        throw new AssertionError("observer error");
                    });
                    FutureTask<Throwable> result = new FutureTask<>(() -> {
                        try {
                            future.get();
                            return null;
                        } catch (ExecutionException error) {
                            return error.getCause();
                        }
                    });
                    results.add(result);
                    Thread thread = new Thread(result, "task-close-waiter-" + i);
                    threads[i] = thread;
                    thread.setDaemon(true);
                    thread.start();
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                    while (thread.getState() != Thread.State.WAITING && thread.isAlive() && System.nanoTime() < deadline)
                        Thread.sleep(1);

                    assertEquals(Thread.State.WAITING, thread.getState());
                }
                fixture.executor.close();
                assertEquals(threads.length, notified.get());
                for (FutureTask<Throwable> result : results)
                    assertInstanceOf(IllegalStateException.class, result.get(2, TimeUnit.SECONDS));

                assertEquals(0, ran.get());
            } finally {
                for (Thread thread : threads)
                    if (thread != null) {
                        thread.interrupt();
                    }
                for (Thread thread : threads)
                    if (thread != null) {
                        thread.join(2000);
                        assertFalse(thread.isAlive(), "waiter did not stop");
                    }
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void throwingReadyObserversDoNotInterruptTheShutdownDrain() throws Exception {
        verifyReadyObservers(false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void throwingTaskAndObserverDoNotInterruptTheShutdownDrain() throws Exception {
        verifyReadyObservers(true);
    }
}
