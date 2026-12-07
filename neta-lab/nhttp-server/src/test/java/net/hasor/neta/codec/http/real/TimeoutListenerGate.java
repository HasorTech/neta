/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.nhttp.server.AsyncContext;
import net.hasor.nhttp.server.AsyncListener;
import static org.junit.jupiter.api.Assertions.*;

final class TimeoutListenerGate implements AsyncListener, AutoCloseable {
    private final CountDownLatch             entered  = new CountDownLatch(1);
    private final CountDownLatch             release  = new CountDownLatch(1);
    private final CountDownLatch             returned = new CountDownLatch(1);
    private final AtomicInteger              calls    = new AtomicInteger();
    private final AtomicReference<Throwable> failure  = new AtomicReference<>();

    @Override
    public void onTimeout(AsyncContext context) {
        this.calls.incrementAndGet();
        this.entered.countDown();

        try {
            assertTrue(this.release.await(15, TimeUnit.SECONDS), "timeout callback gate expired");
        } catch (Throwable failure) {
            this.failure.set(failure);
        } finally {
            try {
                context.complete();
            } catch (Throwable failure) {
                this.failure.compareAndSet(null, failure);
            } finally {
                this.returned.countDown();
            }
        }
    }

    void awaitEntered() throws Exception {
        assertTrue(this.entered.await(4, TimeUnit.SECONDS), "application timeout callback did not start");
    }

    void assertHeld() {
        assertEquals(1, this.returned.getCount(), "application callback must still own its request");
        assertEquals(1, this.calls.get());
    }

    @Override
    public void close() throws Exception {
        this.release.countDown();
        if (this.entered.getCount() == 0) {
            assertTrue(this.returned.await(3, TimeUnit.SECONDS), "timeout callback did not return");
            assertNull(this.failure.get(), "timeout callback failed");
            assertEquals(1, this.calls.get());
        }
    }
}
