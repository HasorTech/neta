/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.support;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.codec.http.AbstractHttpTest;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpTestWaitTest extends AbstractHttpTest {
    @Test
    public void alreadyCompleteIsCheckedOnce() throws Exception {
        AtomicInteger checks = new AtomicInteger();
        assertTrue(waitUntil(() -> checks.incrementAndGet() == 1, 1000));
        assertEquals(1, checks.get());
    }

    @Test
    public void conditionIsRecheckedAfterWaiting() throws Exception {
        AtomicInteger checks = new AtomicInteger();
        assertTrue(waitUntil(() -> checks.incrementAndGet() >= 3, 1000));
        assertEquals(3, checks.get());
    }

    @Test
    public void unsuccessfulWaitKeepsTheFullDeadline() throws Exception {
        long start = System.nanoTime();
        assertFalse(waitUntil(() -> false, 20));
        assertTrue(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(20));
    }

    @Test
    public void supplierFailureIsNotSwallowed() {
        IllegalStateException failure = new IllegalStateException("condition failed");
        assertSame(failure, assertThrows(IllegalStateException.class, () -> waitUntil(() -> {
            throw failure;
        }, 1000)));
    }

    @Test
    public void interruptedWaitDoesNotBecomeATimeout() {
        Thread.currentThread().interrupt();
        try {
            assertThrows(InterruptedException.class, () -> waitUntil(() -> false, 1000));
        } finally {
            Thread.interrupted();
        }
    }
}
