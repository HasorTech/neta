/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class SoTaskExecutorWakeupTest {
    @Test
    @Timeout(10)
    void preferredIdleWorkerRunsSendAndBusyWorkerDoesNotHoldItUp() throws Exception {
        List<Thread> workers = new ArrayList<>();
        SoThreadFactory factory = (loader, template) -> task -> {
            Thread worker = new Thread(task);
            workers.add(worker);
            return worker;
        };
        try (SoTaskExecutor pool = new SoTaskExecutor(new NetConfig(), getClass().getClassLoader(), factory, 2)) {
            // 两个工作线程都已停泊，依次指定不同的首选线程，排除启动顺序的影响。
            for (int preferred = 0; preferred < 2; preferred++) {
                for (Thread worker : workers) {
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                    while (worker.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
                        Thread.yield();
                    }
                    assertEquals(Thread.State.WAITING, worker.getState());
                }

                CompletableFuture<Thread> started = new CompletableFuture<>();
                CompletableFuture<Thread> fallback = new CompletableFuture<>();
                CompletableFuture<Void> release = new CompletableFuture<>();
                CompletableFuture<Void> returned = new CompletableFuture<>();
                try {
                    assertTrue(pool.tryExecute(() -> {
                        started.complete(Thread.currentThread());
                        release.join();
                        returned.complete(null);
                    }, preferred));
                    assertSame(workers.get(preferred), started.get(2, TimeUnit.SECONDS));

                    // 同一首选线程正在执行任务，后续任务由另一个空闲线程接手。
                    assertTrue(pool.tryExecute(() -> fallback.complete(Thread.currentThread()), preferred));
                    assertSame(workers.get(1 - preferred), fallback.get(2, TimeUnit.SECONDS));
                } finally {
                    release.complete(null);
                }
                // release.join() also reports WAITING. Leave it before checking for idle workers.
                returned.get(2, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    @Timeout(15)
    void repeatedTaskCanWakeBothWorkersAfterAnotherTask() throws Exception {
        NetConfig config = new NetConfig();
        try (SoTaskExecutor pool = new SoTaskExecutor(config, getClass().getClassLoader(), (loader, name) -> Thread::new, 2)) {
            for (int i = 0; i < 256; i++) {
                CountDownLatch dispatched = new CountDownLatch(1);
                CountDownLatch started = new CountDownLatch(2);
                CountDownLatch release = new CountDownLatch(1);
                Runnable task = () -> {
                    started.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                };
                try {
                    assertTrue(pool.tryExecute(dispatched::countDown));
                    assertTrue(dispatched.await(3, TimeUnit.SECONDS));
                    assertTrue(pool.tryExecute(task));
                    assertTrue(pool.tryExecute(task));
                    assertTrue(started.await(3, TimeUnit.SECONDS));
                } finally {
                    release.countDown();
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 64, 65, 130 })
    @Timeout(20)
    public void lastIdleWorkerCanBeWokenInLargePools(int workerCount) throws Exception {
        // 仅最后一个 worker 进入任务循环，其余线程保持在启动屏障上。
        CountDownLatch entered = new CountDownLatch(workerCount - 1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger sequence = new AtomicInteger();
        List<Thread> workers = new ArrayList<>();
        SoThreadFactory factory = (loader, template) -> action -> {
            int index = sequence.getAndIncrement();
            Thread worker = new Thread(() -> {
                if (index < workerCount - 1) {
                    entered.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                action.run();
            }, "large-pool-worker-" + index);
            worker.setDaemon(true);
            workers.add(worker);
            return worker;
        };
        SoTaskExecutor executor = new SoTaskExecutor(new NetConfig(), getClass().getClassLoader(), factory, workerCount);

        try {
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            Thread available = workers.get(workerCount - 1);

            // 反复确认最后一个 worker 已停泊，再验证唤醒不遗漏高位线程编号。
            for (int iteration = 0; iteration < 10; iteration++) {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (available.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }

                assertEquals(Thread.State.WAITING, available.getState());

                var completed = executor.submitSoTask(new SimpleTask(() -> {
                    assertSame(available, Thread.currentThread());
                }), true);
                assertTrue(completed.get(1, TimeUnit.SECONDS));
            }
        } finally {
            release.countDown();
            executor.close();
        }

        // 所有线程都由本场景创建并回收。
        for (Thread worker : workers) {
            assertFalse(worker.isAlive());
        }
    }

    @Test
    @Timeout(15)
    public void idleWorkerRunsQueuedTasksWhileAnotherWorkerIsBlocked() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        SoThreadFactory factory = (loader, template) -> action -> {
            Thread worker = new Thread(action, "wakeup-test-worker");
            worker.setDaemon(true);
            return worker;
        };
        SoTaskExecutor executor = new SoTaskExecutor(new NetConfig(), getClass().getClassLoader(), factory, 2);

        try {
            // 一个 worker 保持执行状态，模拟阻塞的 UDP selector 回调。
            executor.submitSoTask(new SimpleTask(() -> {
                entered.countDown();
                try {
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(failure);
                }
            }), null);
            assertTrue(entered.await(3, TimeUnit.SECONDS));

            // 剩余 worker 每次重新停泊后，任务仍须在不释放阻塞 worker 的情况下完成。
            for (int iteration = 0; iteration < 20; iteration++) {
                AtomicReference<Thread> available = new AtomicReference<>();
                SimpleTask captureWorker = new SimpleTask(() -> available.set(Thread.currentThread()));
                executor.submitSoTask(captureWorker, null).get(1, TimeUnit.SECONDS);
                Thread idle = available.get();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);

                while (idle.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }

                assertEquals(Thread.State.WAITING, idle.getState());

                var current = executor.submitSoTask(new SimpleTask(() -> {
                    assertSame(idle, Thread.currentThread());
                }), true);
                assertTrue(current.get(1, TimeUnit.SECONDS));
            }
        } finally {
            release.countDown();
            executor.close();
        }
    }
}
