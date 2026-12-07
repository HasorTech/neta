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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import static org.junit.jupiter.api.Assertions.*;

abstract class SoTaskExecutorTestSupport {
    List<WeakReference<?>> terminalTasks(List<Future<Void>> futures) throws Exception {
        try (Fixture fixture = new Fixture()) {
            DefaultSoTask completed = new SimpleTask(() -> {
            });
            DefaultSoTask failed = new SimpleTask(() -> {
                throw new IllegalArgumentException();
            });
            DefaultSoTask cancelled = delayed(new AtomicInteger());
            Future<Void> success = fixture.executor.submitSoTask(completed, null);
            Future<Void> failure = fixture.executor.submitSoTask(failed, null);
            Future<Void> pending = fixture.executor.submitSoTask(cancelled, null);
            assertTrue(pending.cancel(false));
            assertNull(success.get(3, TimeUnit.SECONDS));
            assertInstanceOf(IllegalArgumentException.class, assertThrows(ExecutionException.class, () -> failure.get(3, TimeUnit.SECONDS)).getCause());
            futures.addAll(List.of(success, failure, pending));
            return List.of(new WeakReference<>(completed), new WeakReference<>(failed), new WeakReference<>(cancelled), new WeakReference<>(fixture.executor));
        }
    }

    void verifyDelayedCancellation(boolean listenerThrows) throws Exception {
        try (Fixture fixture = new Fixture()) {
            WeakReference<DefaultSoTask> task = cancelDelayedTask(fixture, listenerThrows);
            fixture.awaitIdleTimer();
            awaitCollection(List.of(task));
            Reference.reachabilityFence(fixture.executor);
        }
    }

    WeakReference<DefaultSoTask> cancelDelayedTask(Fixture fixture, boolean listenerThrows) {
        DefaultSoTask task = delayed(new AtomicInteger());
        Future<Void> result = fixture.executor.submitSoTask(task, null);
        if (listenerThrows) {
            result.onCancel(future -> {
                throw new AssertionError("observer error");
            });
            assertEquals("observer error", assertThrows(AssertionError.class, result::cancel).getMessage());
        } else {
            assertTrue(result.cancel(false));
        }
        assertTrue(result.isCancelled());
        return new WeakReference<>(task);
    }

    static void awaitCollection(List<WeakReference<?>> references) throws InterruptedException {
        for (int attempt = 0; attempt < 20 && references.stream().anyMatch(ref -> !ref.refersTo(null)); attempt++) {
            System.gc();
            Thread.sleep(50);
        }
        assertTrue(references.stream().allMatch(ref -> ref.refersTo(null)), "the executor or future still retains a released object");
    }

    void verifyAdmissionRace(boolean delayed) throws Exception {
        Fixture fixture = new Fixture();
        CountDownLatch checked = new CountDownLatch(1), resume = new CountDownLatch(1);
        AtomicInteger ran = new AtomicInteger();
        CompletableFuture<Future<Void>> submitted = new CompletableFuture<>();
        DefaultSoTask task = new DefaultSoTask() {
            @Override
            public int getDelayTime() {
                checked.countDown();
                await(resume);
                return delayed ? 1 : 0;
            }

            @Override
            public TimeUnit getDelayUnit() {
                return TimeUnit.HOURS;
            }

            @Override
            protected void doWork(int retry) {
                ran.incrementAndGet();
                finishTask();
            }
        };
        Thread producer = new Thread(() -> {
            try {
                submitted.complete(fixture.executor.submitSoTask(task, null));
            } catch (Throwable error) {
                submitted.completeExceptionally(error);
            }
        }, "task-admission-producer");

        try {
            producer.start();
            assertTrue(checked.await(3, TimeUnit.SECONDS));

            fixture.executor.close();
            resume.countDown();
            Future<Void> result = submitted.get(3, TimeUnit.SECONDS);
            assertTrue(result.isDone(), "task submitted across close lost its completion");
            assertNotNull(result.getCause());
            assertEquals(0, ran.get());
        } finally {
            resume.countDown();
            producer.join(3000);
            fixture.close();
        }
    }

    void verifyReadyObservers(boolean throwsFromTask) throws Exception {
        CountDownLatch entered = new CountDownLatch(1), resume = new CountDownLatch(1);

        try (Fixture fixture = new Fixture()) {
            Future<Boolean> closing = fixture.executor.submitSoTask(new SimpleTask(() -> {
                entered.countDown();
                await(resume);
                fixture.executor.close();
            }), true);
            try {
                assertTrue(entered.await(3, TimeUnit.SECONDS));

                List<Future<Void>> pending = new ArrayList<>();
                AtomicInteger notified = new AtomicInteger();

                for (int i = 0; i < 16; i++) {
                    DefaultSoTask task = throwsFromTask ? new DefaultSoTask() {
                        @Override
                        protected void doWork(int retry) {
                            throw new IllegalArgumentException("task failure");
                        }
                    } : new SimpleTask(() -> {
                        throw new IllegalArgumentException("task failure");
                    });
                    Future<Void> future = fixture.executor.submitSoTask(task, null);
                    future.onFailed(failed -> {
                        notified.incrementAndGet();
                        throw new AssertionError("observer error");
                    });
                    pending.add(future);
                }
                resume.countDown();

                assertTrue(closing.get(3, TimeUnit.SECONDS));
                assertEquals(pending.size(), notified.get());
                for (Future<Void> future : pending) {
                    assertTrue(future.isDone());
                    assertInstanceOf(IllegalArgumentException.class, future.getCause());
                }
            } finally {
                resume.countDown();
            }
        }
    }

    DefaultSoTask delayed(AtomicInteger ran) {
        return new DefaultSoTask() {
            @Override
            public int getDelayTime() {
                return 1;
            }

            @Override
            public TimeUnit getDelayUnit() {
                return TimeUnit.HOURS;
            }

            @Override
            protected void doWork(int retry) {
                ran.incrementAndGet();
                finishTask();
            }
        };
    }

    static void await(CountDownLatch latch) {
        try {
            if (!latch.await(3, TimeUnit.SECONDS)) {
                throw new AssertionError("task gate expired");
            }
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new AssertionError(error);
        }
    }

    static class Fixture implements AutoCloseable {
        final AtomicReference<Thread> timerThread = new AtomicReference<>();
        final SoTaskExecutor          executor;

        Fixture() {
            this(null);
        }

        Fixture(RuntimeException timerStartupFailure) {
            this.executor = new SoTaskExecutor(new NetConfig(), getClass().getClassLoader(), (loader, name) -> work -> {
                boolean timer = StringUtils.equals("Neta-TaskTimer-%s", name);
                Thread thread;
                if (timer && timerStartupFailure != null) {
                    thread = new Thread(work, "shutdown-test-timer") {
                        @Override
                        public synchronized void start() {
                            throw timerStartupFailure;
                        }
                    };
                } else {
                    thread = new Thread(work, timer ? "shutdown-test-timer" : "shutdown-test-worker");
                }
                thread.setDaemon(true);
                if (timer) {
                    this.timerThread.set(thread);
                }
                return thread;
            }, 1);
        }

        void awaitIdleTimer() throws Exception {
            // A short deadline wakes the timer even if it is parked for the cancelled long deadline.
            this.executor.submitSoTask(new DefaultSoTask() {
                {
                    delayTask(1, TimeUnit.MILLISECONDS);
                }

                @Override
                protected void doWork(int retry) {
                    finishTask();
                }
            }, null).get(3, TimeUnit.SECONDS);
            Thread thread = this.timerThread.get();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
            while (thread.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertEquals(Thread.State.WAITING, thread.getState(), "the timer still has a long deadline");
        }

        @Override
        public void close() {
            this.executor.close();
        }
    }
}
