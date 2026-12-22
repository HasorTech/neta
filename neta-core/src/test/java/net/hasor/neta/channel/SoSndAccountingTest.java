/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel;
import java.nio.ByteBuffer;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.neta.bytebuf.ByteBuf;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

public class SoSndAccountingTest {
    static SoSndData offer(SoSndContext queue, int size) {
        SoSndData data = new SoSndData(size, new Object[] { ByteBuf.wrap(new byte[size]) }, new BasicFuture<>(), null);
        queue.offer(data);
        return data;
    }

    @Test
    public void partialTransfersKeepTheBatchChargedUntilCompletion() {
        SoSndContext queue = new SoSndContext();
        try {
            SoSndData first = offer(queue, 4);
            SoSndData second = offer(queue, 4);
            assertEquals(8, queue.pendingBytes());
            assertSame(first, queue.popData());
            assertEquals(8, queue.pendingBytes());
            assertEquals(2, first.transferTo(ByteBuffer.allocate(2)));
            assertEquals(8, queue.pendingBytes());
            first.completed();

            assertEquals(4, queue.pendingBytes());
            assertSame(second, queue.popData());
            second.completed();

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
        SoSndData active = offer(queue, 2);
        offer(queue, 3);
        assertSame(active, queue.popData());
        queue.purge(null);

        assertEquals(2, queue.pendingBytes());

        active.failed(new SoCloseException("active cancelled"));

        assertEquals(0, queue.pendingBytes());
    }

    @Test
    public void zeroByteMarkersPreserveByteAccounting() {
        SoSndContext queue = new SoSndContext();
        SoSndData marker = offer(queue, 0);
        offer(queue, 1);
        assertSame(marker, queue.popData());
        marker.completed();

        assertEquals(1, queue.pendingBytes());
        queue.purge(null);
    }

    @Test
    public void pendingByteTotalsAreLong() {
        SoSndContext queue = new SoSndContext();
        try {
            queue.offer(new SoSndData(Integer.MAX_VALUE, new Object[0], new BasicFuture<>(), null));
            queue.offer(new SoSndData(Integer.MAX_VALUE, new Object[0], new BasicFuture<>(), null));

            assertEquals(4294967294L, queue.pendingBytes());

            queue.offer(new SoSndData(3, new Object[0], new BasicFuture<>(), null));

            assertEquals(4294967297L, queue.pendingBytes());
        } finally {
            queue.purge(null);
        }

        assertEquals(0, queue.pendingBytes());
    }
}
