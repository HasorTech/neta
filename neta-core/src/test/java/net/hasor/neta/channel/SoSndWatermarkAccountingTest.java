/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.nio.ByteBuffer;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class SoSndWatermarkAccountingTest extends SoSndWatermarkTestSupport {
    @Test
    public void highAndLowWatermarksHaveHysteresis() {
        SoSndContext queue = new SoSndContext();
        queue.setWatermarks(2, 8);
        try {
            assertTrue(queue.isWritable());
            assertTrue(queue.whenWritable().isDone());
            SoSndData first = offer(queue, 4);
            SoSndData second = offer(queue, 4);
            assertEquals(8, queue.pendingBytes());
            assertFalse(queue.isWritable());
            Future<?> waiting = queue.whenWritable();
            assertFalse(waiting.isDone());
            assertSame(first, queue.popData());
            assertEquals(8, queue.pendingBytes());
            assertEquals(2, first.transferTo(ByteBuffer.allocate(2)));
            assertEquals(8, queue.pendingBytes());
            first.completed();

            assertEquals(4, queue.pendingBytes());
            assertFalse(waiting.isDone());
            assertFalse(queue.isWritable());
            assertSame(second, queue.popData());
            second.completed();

            assertTrue(waiting.isDone());
            assertNull(waiting.getCause());
            assertTrue(queue.isWritable());
            assertEquals(0, queue.pendingBytes());
            second.completed();
            second.failed(new RuntimeException("late"));
            assertEquals(0, queue.pendingBytes());
        } finally {
            queue.purge(null);
        }
    }

    @Test
    public void purgeKeepsDequeuedOwnershipCharged() {
        SoSndContext queue = new SoSndContext();
        queue.setWatermarks(0, 2);
        SoSndData active = offer(queue, 2);
        offer(queue, 3);
        assertSame(active, queue.popData());
        Future<?> ready = queue.whenWritable();
        queue.purge(null);

        assertEquals(2, queue.pendingBytes());
        assertFalse(ready.isDone());

        active.failed(new SoCloseException("active cancelled"));

        assertEquals(0, queue.pendingBytes());
        assertTrue(ready.isDone());
    }

    @Test
    public void closedWaitersFailWithoutReturningInFlightCapacity() {
        SoSndContext queue = new SoSndContext();
        queue.setWatermarks(0, 1);
        SoSndData active = offer(queue, 3);
        assertSame(active, queue.popData());
        Future<?> ready = queue.whenWritable();
        queue.closeWritableWaiters();

        assertInstanceOf(SoCloseException.class, ready.getCause());
        assertFalse(queue.isWritable());
        assertEquals(3, queue.pendingBytes());
        assertInstanceOf(SoCloseException.class, queue.whenWritable().getCause());
        active.completed();

        assertEquals(0, queue.pendingBytes());
        assertFalse(queue.isWritable());
        assertInstanceOf(SoCloseException.class, queue.whenWritable().getCause());
    }

    @Test
    public void configurationIsValidatedAndCanWakeWaiters() {
        SoSndContext queue = new SoSndContext();
        for (long[] marks : new long[][] { { -1, 1 }, { 0, 0 }, { 2, 1 }, { Long.MAX_VALUE, Long.MAX_VALUE } }) {
            assertThrows(IllegalArgumentException.class, () -> queue.setWatermarks(marks[0], marks[1]));
        }
        try {
            offer(queue, 4);
            assertTrue(queue.isWritable());

            queue.setWatermarks(0, 4);
            Future<?> ready = queue.whenWritable();
            assertFalse(ready.isDone());

            queue.setWatermarks(4, 8);

            assertTrue(ready.isDone());
            assertTrue(queue.isWritable());
        } finally {
            queue.purge(null);
        }
    }

    @Test
    public void zeroByteMarkersDoNotPrematurelyWakeWaiters() {
        SoSndContext queue = new SoSndContext();
        queue.setWatermarks(0, 1);
        SoSndData marker = offer(queue, 0);
        offer(queue, 1);
        Future<?> ready = queue.whenWritable();
        assertSame(marker, queue.popData());
        marker.completed();

        assertFalse(ready.isDone());
        assertEquals(1, queue.pendingBytes());
        queue.purge(null);
        assertTrue(ready.isDone());
    }

    @Test
    public void pendingByteTotalsAreLong() {
        SoSndContext queue = new SoSndContext();
        queue.setWatermarks(0, 1L << 32);
        try {
            queue.offer(new SoSndData(Integer.MAX_VALUE, new Object[0], new BasicFuture<>(), null));
            queue.offer(new SoSndData(Integer.MAX_VALUE, new Object[0], new BasicFuture<>(), null));

            assertEquals(4294967294L, queue.pendingBytes());
            assertTrue(queue.isWritable());

            queue.offer(new SoSndData(3, new Object[0], new BasicFuture<>(), null));

            assertFalse(queue.isWritable());
            assertEquals(4294967297L, queue.pendingBytes());
        } finally {
            queue.purge(null);
        }

        assertEquals(0, queue.pendingBytes());
    }
}
