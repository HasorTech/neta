/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
/*
 * Verification tests for 3 performance optimizations:
 *   1. Ring Buffer: % modulo → & bitwise AND (power-of-2 capacity)
 *   2. BufferRing: custom spinlock → StampedLock
 *   3. SmallBufferCache: L1 trim support
 */
package net.hasor.neta.bytebuf;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

public class BufferRingConcurrencyTest {
    @Test
    public void test_bufferRing_concurrentReadWrite() throws Exception {
        BufferRing<String> ring = new BufferRing<>();
        ring.add("A");
        ring.add("B");
        ring.add("C");

        int threadCount = 8;
        int opsPerThread = 1000;
        CountDownLatch latch = new CountDownLatch(threadCount);
        AtomicInteger errors = new AtomicInteger(0);

        for (int t = 0; t < threadCount; t++) {
            final int tid = t;
            new Thread(() -> {
                try {
                    for (int i = 0; i < opsPerThread; i++) {
                        if (tid % 2 == 0) {
                            // Reader thread
                            String result = ring.next();
                            if (result == null) {
                                errors.incrementAndGet();
                            }
                        } else {
                            // Writer thread: add then remove
                            String val = "T" + tid + "_" + i;
                            ring.add(val);
                            ring.remove(val);
                        }
                    }
                } catch (Exception e) {
                    errors.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            }).start();
        }

        latch.await();
        assert errors.get() == 0 : "concurrent errors: " + errors.get();
        assert ring.size() == 3 : "expected size 3, got " + ring.size();
    }

    @Test
    public void test_bufferRing_findAfterStampedLock() {
        BufferRing<Integer> ring = new BufferRing<>();
        ring.add(10);
        ring.add(20);
        ring.add(30);

        assert ring.size() == 3;
        Integer found = ring.find(0);
        assert found != null : "find(0) should not be null";
        found = ring.find(1);
        assert found != null : "find(1) should not be null";
    }
}
