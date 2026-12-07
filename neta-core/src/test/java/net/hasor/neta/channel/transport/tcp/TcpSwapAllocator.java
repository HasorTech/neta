/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.tcp;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.lang.ref.Reference;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.BasicByteBufAllocator;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TcpSwapAllocator extends BasicByteBufAllocator {
    static final         int              RECEIVE_CAPACITY    = 1024 * 1024;
    static final         int              SEND_CAPACITY       = 2 * RECEIVE_CAPACITY;
    private static final int              INCIDENTAL_CAPACITY = 64 * 1024;
    private final        List<ByteBuffer> swaps               = new CopyOnWriteArrayList<>();
    private final        BufferPoolMXBean direct              = ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class).stream().filter(pool -> StringUtils.equals("direct", pool.getName())).findFirst().orElseThrow();
    private final        long             baseline            = this.direct.getTotalCapacity();

    TcpSwapAllocator() {
        super(false, 4096, 4096);
    }

    @Override
    public ByteBuffer jvmBuffer(int capacity) {
        ByteBuffer buffer = ByteBuffer.allocateDirect(capacity);
        this.swaps.add(buffer);
        return buffer;
    }

    @Override
    public boolean isDirect() {
        return true;
    }

    void assertAllocated(int channels) {
        assertEquals(channels * 2, this.swaps.size());
        assertRetained(channels * (RECEIVE_CAPACITY + SEND_CAPACITY), "configured TCP buffers were not allocated");
    }

    void assertRetained(int expected, String message) {
        long capacity = this.direct.getTotalCapacity() - this.baseline;
        assertTrue(capacity >= expected - INCIDENTAL_CAPACITY, message + ": " + capacity);
        Reference.reachabilityFence(this.swaps);
    }

    void awaitReleased(int channels) throws InterruptedException {
        assertEquals(channels * 2, this.swaps.size());
        long ceiling = this.baseline + INCIDENTAL_CAPACITY;
        for (int i = 0; i < 200 && this.direct.getTotalCapacity() > ceiling; i++) {
            Thread.sleep(10);
        }
        // Keep the wrappers alive so a drop in capacity requires explicit transport cleanup.
        assertTrue(this.direct.getTotalCapacity() <= ceiling, "closed TCP channel retains direct swap storage: " + (this.direct.getTotalCapacity() - this.baseline));
        Reference.reachabilityFence(this.swaps);
    }
}
