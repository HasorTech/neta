/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.bytebuf;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collection;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

@ParameterizedClass(name = "direct={0}, maxChunks={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class BufferPoolCacheAdmissionTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { false, 1 }, { true, 1 }, { false, -1 }, { true, -1 } });
    }

    private final boolean         direct;
    private final BufferAllocator allocator;
    private final int             maxChunks;

    public BufferPoolCacheAdmissionTest(boolean direct, int maxChunks) {
        this.direct = direct;
        this.allocator = direct ? ByteBuffer::allocateDirect : ByteBuffer::allocate;
        this.maxChunks = maxChunks;
    }

    @Test
    public void cachedPageYieldsToWholeChunkAllocation() {
        BufferPool pool = new BufferPool(256, this.maxChunks, 4);
        pool.recycleBuffer(pool.requestBuffer(256, this.allocator));
        Buffer whole = null;
        try {
            whole = pool.requestBuffer(4096, this.allocator);
            assertEquals(this.direct, whole.isDirect());
            whole.put(4095, (byte) 91);

            assertEquals(91, whole.get(4095));
            assertEquals(4096, pool.getMemCapacity(), "an idle cached page forced redundant growth");
        } finally {
            if (whole != null) {
                whole.free();
            }
            drainCache(pool);
        }
    }

    @Test
    public void cachedPageCoalescesWithoutInvalidatingLivePages() {
        BufferPool pool = new BufferPool(256, this.maxChunks, 4);
        Buffer small = pool.requestBuffer(256, this.allocator);
        Buffer live = pool.requestBuffer(2048, this.allocator);
        Buffer otherHalf = null;
        pool.recycleBuffer(small);
        try {
            for (int i = 0; i < live.capacity(); i++)
                live.put(i, (byte) 73);
            otherHalf = pool.requestBuffer(2048, this.allocator);
            assertEquals(this.direct, otherHalf.isDirect());
            for (int i = 0; i < otherHalf.capacity(); i++)
                otherHalf.put(i, (byte) 37);
            for (int i = 0; i < live.capacity(); i++)
                assertEquals(73, live.get(i), "live page overwritten");
            assertEquals(4096, pool.getMemCapacity(), "free neighboring pages were not reused");
        } finally {
            if (otherHalf != null) {
                otherHalf.free();
            }
            live.free();
            drainCache(pool);
        }
    }

    @Test
    public void availablePagesPreserveTheHotCache() {
        BufferPool pool = new BufferPool(256, this.maxChunks, 4);
        Buffer cached = pool.requestBuffer(256, this.allocator);
        pool.recycleBuffer(cached);
        Buffer larger = pool.requestBuffer(512, this.allocator);
        Buffer reused = null;

        try {
            reused = pool.requestBuffer(256, this.allocator);
            assertSame(cached, reused);
            assertEquals(4096, pool.getMemCapacity());
        } finally {
            if (reused != null) {
                reused.free();
            }
            larger.free();
            drainCache(pool);
        }
    }

    @Test
    public void compatibleCachedCapacityStillUsesTheFastPath() {
        BufferPool pool = new BufferPool(256, this.maxChunks, 4);
        Buffer cached = pool.requestBuffer(512, this.allocator);
        pool.recycleBuffer(cached);
        Buffer reused = pool.requestBuffer(256, this.allocator);
        try {
            assertSame(cached, reused);
            assertEquals(512, reused.capacity());
            assertEquals(this.direct, reused.isDirect());
        } finally {
            reused.free();
        }
    }

    private void drainCache(BufferPool pool) {
        // Also clean up the pre-fix failure path, where the pool still owns its cached page.
        pool.requestBuffer(256, this.allocator).free();
    }
}
