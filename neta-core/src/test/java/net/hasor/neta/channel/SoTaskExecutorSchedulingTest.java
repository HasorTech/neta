/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.concurrent.future.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.*;

public class SoTaskExecutorSchedulingTest extends SoTaskExecutorTestSupport {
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
