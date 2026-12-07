/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.bytebuf;
import net.hasor.cobble.StringUtils;
import com.sun.management.HotSpotDiagnosticMXBean;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class BufferPoolRetentionTest {
    private static final long CHUNK_BYTES = 16L * 1024 * 1024;

    @Test
    public void stripeCountFollowsHeapAndDirectBudgets() throws Exception {
        long directLimit = Long.parseLong(ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class)
                .getVMOption("MaxDirectMemorySize").getValue());
        if (directLimit == 0) {
            directLimit = Runtime.getRuntime().maxMemory();
        }

        assertBudget(ByteBufUtils.POOLED_HEAP_ALLOCATOR, Runtime.getRuntime().maxMemory());
        assertBudget(ByteBufUtils.POOLED_DIRECT_ALLOCATOR, directLimit);
    }

    @Test
    public void shortLivedThreadsDoNotAccumulateUnreachableDirectPages() throws Exception {
        assertReleasedAcrossThreads(ByteBufUtils.POOLED_DIRECT_ALLOCATOR);
    }

    @Test
    public void shortLivedThreadsDoNotAccumulateUnreachableHeapPages() throws Exception {
        assertReleasedAcrossThreads(ByteBufUtils.POOLED_HEAP_ALLOCATOR);
    }

    private static void assertBudget(ByteBufAllocator allocator, long limit) throws Exception {
        Set<BufferPool> pools = new HashSet<>();
        for (int i = 0; i < threadCount(); i++) {
            runWorker(() -> {
                BufferPool pool = BufferPoolUtils.getPool(allocator);
                if (pool != null) {
                    pools.add(pool);
                }
            });
        }

        long allowance = Math.min(Runtime.getRuntime().availableProcessors(), limit / CHUNK_BYTES / 6);
        assertTrue(pools.size() <= allowance, "too many " + (allocator.isDirect() ? "direct" : "heap") + " stripes: " + pools.size());
        assertEquals(allowance == 0, pools.isEmpty(), "zero budget must use the unpooled fallback");
    }

    private static void assertReleasedAcrossThreads(ByteBufAllocator allocator) throws Exception {
        long active = allocator.metric().totalActiveAllocations();
        long activeBytes = allocator.metric().totalActiveBytes();
        Set<BufferPool> pools = new HashSet<>();

        for (int i = 0; i < threadCount(); i++) {
            runWorker(() -> {
                BufferPool pool = BufferPoolUtils.getPool(allocator);
                if (pool != null) {
                    pools.add(pool);
                }
                ByteBuf buffer = allocator.pooledBuffer(4096);
                try {
                    assertEquals(allocator.isDirect(), buffer.isDirect());
                    buffer.writeByte((byte) 73);
                    buffer.markWriter();
                    assertEquals(73, buffer.getByte(0));
                } finally {
                    buffer.release();
                }
            });
        }

        assertEquals(active, allocator.metric().totalActiveAllocations());
        assertEquals(activeBytes, allocator.metric().totalActiveBytes());
        long retained = pools.stream().mapToLong(BufferPool::getMemCapacity).sum();
        long direct = ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class).stream()
                .filter(bean -> StringUtils.equals(bean.getName(), "direct")).mapToLong(BufferPoolMXBean::getMemoryUsed).sum();
        System.out.println((allocator.isDirect() ? "direct" : "heap") + ": stripes=" + pools.size()
                + ", retained=" + retained + ", JVM direct bytes=" + direct + ", active allocation delta=0");
    }

    private static int threadCount() {
        return Math.max(64, Runtime.getRuntime().availableProcessors() * 2);
    }

    private static void runWorker(Runnable action) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread worker = new Thread(() -> {
            try {
                action.run();
            } catch (Throwable e) {
                failure.set(e);
            }
        }, "short-lived-pool-user");
        worker.start();
        worker.join(5000);

        assertFalse(worker.isAlive(), "pool worker did not terminate");
        assertNull(failure.get(), String.valueOf(failure.get()));
    }
}
