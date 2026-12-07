/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.concurrent.future.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SoTaskExecutorCancellationTest extends SoTaskExecutorTestSupport {
    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellationRemovesDelayedRegistration() throws Exception {
        verifyDelayedCancellation(false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void throwingCancellationListenerStillRemovesDelay() throws Exception {
        verifyDelayedCancellation(true);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellationDuringRetryAdmissionCannotRegisterAnotherDelay() throws Exception {
        CountDownLatch checked = new CountDownLatch(1), resume = new CountDownLatch(1);
        AtomicInteger reads = new AtomicInteger(), durations = new AtomicInteger();

        try (Fixture fixture = new Fixture()) {
            try {
                Future<Void> result = fixture.executor.submitSoTask(new DefaultSoTask() {
                    @Override
                    public int getDelayTime() {
                        if (reads.incrementAndGet() > 1) {
                            checked.countDown();
                            await(resume);
                        }
                        return super.getDelayTime();
                    }

                    @Override
                    public TimeUnit getDelayUnit() {
                        durations.incrementAndGet();
                        return super.getDelayUnit();
                    }

                    @Override
                    protected void doWork(int retry) {
                        delayTask(1, TimeUnit.HOURS);
                    }
                }, null);
                assertTrue(checked.await(3, TimeUnit.SECONDS));
                result.cancel(false);
                resume.countDown();
                fixture.executor.submitSoTask(new SimpleTask(() -> {
                }), null).get(3, TimeUnit.SECONDS);

                assertEquals(0, durations.get(), "a canceled retry reached the timer");
            } finally {
                resume.countDown();
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancellationSkipsReadyTaskAndStopsRunningRetry() throws Exception {
        CountDownLatch entered = new CountDownLatch(1), resume = new CountDownLatch(1);
        AtomicInteger runningCalls = new AtomicInteger(), queuedCalls = new AtomicInteger(), durations = new AtomicInteger();

        try (Fixture fixture = new Fixture()) {
            try {
                Future<Void> running = fixture.executor.submitSoTask(new DefaultSoTask() {
                    @Override
                    public TimeUnit getDelayUnit() {
                        durations.incrementAndGet();
                        return super.getDelayUnit();
                    }

                    @Override
                    protected void doWork(int retry) {
                        runningCalls.incrementAndGet();
                        entered.countDown();
                        await(resume);
                        delayTask(1, TimeUnit.HOURS);
                    }
                }, null);
                assertTrue(entered.await(3, TimeUnit.SECONDS));

                Future<Void> queued = fixture.executor.submitSoTask(new SimpleTask(queuedCalls::incrementAndGet), null);
                queued.cancel(false);
                running.cancel(false);
                resume.countDown();
                fixture.executor.submitSoTask(new SimpleTask(() -> {
                }), null).get(3, TimeUnit.SECONDS);

                assertEquals(1, runningCalls.get());
                assertEquals(0, queuedCalls.get());
                assertEquals(0, durations.get(), "a canceled retry reached the timer");
            } finally {
                resume.countDown();
            }
        }
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void cancelledDeadlineCanBeReplacedByEarlierTask() throws Exception {
        try (Fixture fixture = new Fixture()) {
            AtomicInteger oldCalls = new AtomicInteger();
            Future<Void> old = fixture.executor.submitSoTask(delayed(oldCalls), null);
            old.cancel();
            Future<Boolean> replacement = fixture.executor.submitSoTask(new DefaultSoTask() {
                {
                    delayTask(1, TimeUnit.MILLISECONDS);
                }

                @Override
                protected void doWork(int retry) {
                    finishTask();
                }
            }, true);
            assertTrue(replacement.get(3, TimeUnit.SECONDS));
            assertEquals(0, oldCalls.get());
            fixture.awaitIdleTimer();
        }
    }
}
