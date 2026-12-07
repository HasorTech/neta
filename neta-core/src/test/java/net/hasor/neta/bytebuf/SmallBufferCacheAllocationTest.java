/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;

public class SmallBufferCacheAllocationTest {
    @Test
    public void allocHeap_exactSizeClass_returnsCorrectSize() {
        byte[] buf4 = SmallBufferCache.allocHeap(4);
        assert buf4.length == 4;

        byte[] buf64 = SmallBufferCache.allocHeap(64);
        assert buf64.length == 64;

        byte[] buf512 = SmallBufferCache.allocHeap(512);
        assert buf512.length == 512;
    }

    @Test
    public void allocHeap_nonSizeClass_returnsExactSize() {
        byte[] buf7 = SmallBufferCache.allocHeap(7);
        assert buf7.length == 7;

        byte[] buf100 = SmallBufferCache.allocHeap(100);
        assert buf100.length == 100;

        byte[] buf1000 = SmallBufferCache.allocHeap(1000);
        assert buf1000.length == 1000;
    }

    @Test
    public void allocHeap_afterFree_reusesBuffer() {
        byte[] original = SmallBufferCache.allocHeap(64);
        original[0] = 42;
        SmallBufferCache.freeHeap(original);

        byte[] reused = SmallBufferCache.allocHeap(64);
        // Should be the same instance (reused from cache)
        assert reused == original : "Expected cached buffer to be reused";
        assert reused[0] == 42 : "Reused buffer should retain old data";
    }

    @Test
    public void freeHeap_nonSizeClass_notCached() {
        byte[] buf = new byte[100]; // not a power of 2
        SmallBufferCache.freeHeap(buf);

        byte[] next = SmallBufferCache.allocHeap(100);
        assert next != buf : "Non-size-class buffer should not be cached";
    }

    @Test
    public void freeHeap_oversized_notCached() {
        byte[] buf = new byte[1024]; // > MAX_SMALL_SIZE
        SmallBufferCache.freeHeap(buf);

        byte[] next = SmallBufferCache.allocHeap(1024);
        assert next != buf : "Oversized buffer should not be cached";
    }

    @Test
    public void freeHeap_null_noError() {
        SmallBufferCache.freeHeap(null); // should not throw
    }

    @Test
    public void allocHeap_multipleFreesAndAllocs_FIFO() {
        byte[] buf1 = new byte[32];
        buf1[0] = 1;
        byte[] buf2 = new byte[32];
        buf2[0] = 2;

        SmallBufferCache.freeHeap(buf1);
        SmallBufferCache.freeHeap(buf2);

        // LIFO order (offerFirst/pollFirst)
        byte[] out1 = SmallBufferCache.allocHeap(32);
        byte[] out2 = SmallBufferCache.allocHeap(32);

        assert out1 == buf2 : "Should return most recently freed first (LIFO)";
        assert out2 == buf1;
    }

    @Test
    public void allocDirect_exactSizeClass_returnsDirect() {
        ByteBuffer buf = SmallBufferCache.allocDirect(64);
        assert buf.isDirect();
        assert buf.capacity() == 64;
    }

    @Test
    public void allocDirect_nonSizeClass_returnsExactSize() {
        ByteBuffer buf = SmallBufferCache.allocDirect(100);
        assert buf.isDirect();
        assert buf.capacity() == 100;
    }

    @Test
    public void allocDirect_afterFree_reusesBuffer() {
        ByteBuffer original = SmallBufferCache.allocDirect(128);
        original.put((byte) 99);
        assert SmallBufferCache.freeDirect(original);

        ByteBuffer reused = SmallBufferCache.allocDirect(128);
        assert reused == original : "Expected cached direct buffer to be reused";
        assert reused.position() == 0 : "Reused buffer should be cleared";
        assert reused.limit() == 128 : "Reused buffer should have full limit";
    }

    @Test
    public void freeDirect_nonDirect_notCached() {
        ByteBuffer heapBuf = ByteBuffer.allocate(64);
        assert !SmallBufferCache.freeDirect(heapBuf) : "Heap ByteBuffer should not be cached as direct";
    }

    @Test
    public void freeDirect_null_returnsFalse() {
        assert !SmallBufferCache.freeDirect(null);
    }

    @Test
    public void freeDirect_oversized_notCached() {
        ByteBuffer buf = ByteBuffer.allocateDirect(1024);
        assert !SmallBufferCache.freeDirect(buf);
    }

    @Test
    public void allocHeap_zeroCapacity() {
        byte[] buf = SmallBufferCache.allocHeap(0);
        assert buf.length == 0;
    }

    @Test
    public void allocHeap_singleByte() {
        byte[] buf = SmallBufferCache.allocHeap(1);
        assert buf.length == 1;
        buf[0] = 42;
        // size 1 is not a size class (< 4), so not cached
        SmallBufferCache.freeHeap(buf);
        byte[] next = SmallBufferCache.allocHeap(1);
        assert next != buf : "Size 1 is not a size class, should not be cached";
    }

    @Test
    public void allocHeap_twoBytes() {
        byte[] buf = SmallBufferCache.allocHeap(2);
        assert buf.length == 2;
        // size 2 is not a size class (< 4), so not cached
        SmallBufferCache.freeHeap(buf);
        byte[] next = SmallBufferCache.allocHeap(2);
        assert next != buf : "Size 2 is not a size class, should not be cached";
    }

    @Test
    public void allocHeap_fourBytes_cached() {
        byte[] buf = SmallBufferCache.allocHeap(4);
        assert buf.length == 4;
        SmallBufferCache.freeHeap(buf);
        byte[] next = SmallBufferCache.allocHeap(4);
        assert next == buf : "Size 4 is a size class, should be cached";
    }

    @Test
    public void allocDirect_fourBytes_cached() {
        ByteBuffer buf = SmallBufferCache.allocDirect(4);
        assert buf.capacity() == 4;
        assert buf.isDirect();
        assert SmallBufferCache.freeDirect(buf);
        ByteBuffer next = SmallBufferCache.allocDirect(4);
        assert next == buf : "Size 4 direct should be cached";
    }
}
