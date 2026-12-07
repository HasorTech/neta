/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.ArrayList;
import java.util.List;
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
