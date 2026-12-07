/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import org.junit.jupiter.api.Test;

public class SmallBufferCacheSizeClassTest {
    @Test
    public void isSmallSize_zeroAndNegative_returnsFalse() {
        assert !SmallBufferCache.isSmallSize(0);
        assert !SmallBufferCache.isSmallSize(-1);
        assert !SmallBufferCache.isSmallSize(Integer.MIN_VALUE);
    }

    @Test
    public void isSmallSize_withinRange_returnsTrue() {
        assert SmallBufferCache.isSmallSize(1);
        assert SmallBufferCache.isSmallSize(4);
        assert SmallBufferCache.isSmallSize(16);
        assert SmallBufferCache.isSmallSize(64);
        assert SmallBufferCache.isSmallSize(128);
        assert SmallBufferCache.isSmallSize(256);
        assert SmallBufferCache.isSmallSize(512);
    }

    @Test
    public void isSmallSize_overMaximum_returnsFalse() {
        assert !SmallBufferCache.isSmallSize(513);
        assert !SmallBufferCache.isSmallSize(1024);
        assert !SmallBufferCache.isSmallSize(4096);
        assert !SmallBufferCache.isSmallSize(Integer.MAX_VALUE);
    }

    @Test
    public void normalizeCapacity_zeroAndNegative_returnsZero() {
        assert SmallBufferCache.normalizeCapacity(0) == 0;
        assert SmallBufferCache.normalizeCapacity(-1) == 0;
    }

    @Test
    public void normalizeCapacity_overMax_returnsMinusOne() {
        assert SmallBufferCache.normalizeCapacity(513) == -1;
        assert SmallBufferCache.normalizeCapacity(1024) == -1;
    }

    @Test
    public void normalizeCapacity_powersOfTwo_unchanged() {
        assert SmallBufferCache.normalizeCapacity(4) == 4;
        assert SmallBufferCache.normalizeCapacity(8) == 8;
        assert SmallBufferCache.normalizeCapacity(16) == 16;
        assert SmallBufferCache.normalizeCapacity(32) == 32;
        assert SmallBufferCache.normalizeCapacity(64) == 64;
        assert SmallBufferCache.normalizeCapacity(128) == 128;
        assert SmallBufferCache.normalizeCapacity(256) == 256;
        assert SmallBufferCache.normalizeCapacity(512) == 512;
    }

    @Test
    public void normalizeCapacity_roundsUp() {
        assert SmallBufferCache.normalizeCapacity(1) == 4;
        assert SmallBufferCache.normalizeCapacity(3) == 4;
        assert SmallBufferCache.normalizeCapacity(5) == 8;
        assert SmallBufferCache.normalizeCapacity(7) == 8;
        assert SmallBufferCache.normalizeCapacity(9) == 16;
        assert SmallBufferCache.normalizeCapacity(17) == 32;
        assert SmallBufferCache.normalizeCapacity(33) == 64;
        assert SmallBufferCache.normalizeCapacity(65) == 128;
        assert SmallBufferCache.normalizeCapacity(200) == 256;
        assert SmallBufferCache.normalizeCapacity(500) == 512;
    }

    @Test
    public void sizeClasses_areIsolated() {
        byte[] buf16 = new byte[16];
        byte[] buf32 = new byte[32];

        SmallBufferCache.freeHeap(buf16);
        SmallBufferCache.freeHeap(buf32);

        // Allocate 32 should get buf32, not buf16
        byte[] out32 = SmallBufferCache.allocHeap(32);
        assert out32 == buf32 : "Size class 32 should be isolated from 16";
        assert out32.length == 32;

        // Allocate 16 should get buf16
        byte[] out16 = SmallBufferCache.allocHeap(16);
        assert out16 == buf16 : "Size class 16 should be isolated from 32";
        assert out16.length == 16;
    }

    @Test
    public void allSizeClasses_work() {
        int[] sizes = { 4, 8, 16, 32, 64, 128, 256, 512 };

        for (int size : sizes) {
            byte[] buf = SmallBufferCache.allocHeap(size);
            assert buf.length == size : "Expected " + size + " but got " + buf.length;
            SmallBufferCache.freeHeap(buf);

            byte[] reused = SmallBufferCache.allocHeap(size);
            assert reused == buf : "Size class " + size + " cache failed";
        }
    }
}
