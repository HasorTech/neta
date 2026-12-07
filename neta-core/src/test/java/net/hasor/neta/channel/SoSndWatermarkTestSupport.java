/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.lang.ref.WeakReference;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import static org.junit.jupiter.api.Assertions.*;

abstract class SoSndWatermarkTestSupport {
    static SoSndData offer(SoSndContext queue, int size) {
        SoSndData data = new SoSndData(size, new Object[] { ByteBuf.wrap(new byte[size]) }, new BasicFuture<>(), null);
        queue.offer(data);
        return data;
    }

    void verifyCancellation(boolean throwsError) throws Exception {
        SoSndContext queue = new SoSndContext();
        queue.setWatermarks(0, 1);
        try {
            offer(queue, 1);
            Future<?> survivor = queue.whenWritable();
            WeakReference<Future<?>> cancelled = cancelWaiter(queue, throwsError);
            for (int attempt = 0; attempt < 20 && !cancelled.refersTo(null); attempt++) {
                System.gc();
                if (!cancelled.refersTo(null)) {
                    Thread.sleep(100);
                }
            }

            assertTrue(cancelled.refersTo(null), "the blocked queue still retains its cancelled waiter");
            assertFalse(survivor.isDone());
            queue.purge(null);

            assertTrue(survivor.isDone());
            assertNull(survivor.getCause());
        } finally {
            queue.purge(null);
        }
    }

    static WeakReference<Future<?>> cancelWaiter(SoSndContext queue, boolean throwsError) {
        Future<?> cancelled = queue.whenWritable();
        if (throwsError) {
            cancelled.onCancel(done -> {
                throw new AssertionError("listener failed");
            });
            assertThrows(AssertionError.class, cancelled::cancel);
        } else {
            assertTrue(cancelled.cancel());
        }

        assertTrue(cancelled.isCancelled());
        return new WeakReference<>(cancelled);
    }
}
