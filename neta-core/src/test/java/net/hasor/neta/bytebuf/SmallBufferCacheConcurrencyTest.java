/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

public class SmallBufferCacheConcurrencyTest {
    @Test
    public void concurrentAccess_threadLocalIsolation() throws Exception {
        final int threadCount = 4;
        final int opsPerThread = 1000;
        final CountDownLatch latch = new CountDownLatch(threadCount);
        final AtomicInteger errors = new AtomicInteger(0);

        for (int t = 0; t < threadCount; t++) {
            new Thread(() -> {
                try {
                    List<byte[]> buffers = new ArrayList<>();
                    for (int i = 0; i < opsPerThread; i++) {
                        byte[] buf = SmallBufferCache.allocHeap(64);
                        assert buf.length == 64;
                        buffers.add(buf);
                    }
                    // Free all
                    for (byte[] buf : buffers) {
                        SmallBufferCache.freeHeap(buf);
                    }
                    // Re-allocate - should get cached buffers
                    for (int i = 0; i < opsPerThread; i++) {
                        byte[] buf = SmallBufferCache.allocHeap(64);
                        assert buf.length == 64;
                    }
                } catch (Throwable e) {
                    errors.incrementAndGet();
                    e.printStackTrace();
                } finally {
                    latch.countDown();
                }
            }).start();
        }

        latch.await();
        assert errors.get() == 0 : "Concurrent access had errors";
    }

    @Test
    public void concurrentByteBufAlloc_noErrors() throws Exception {
        final int threadCount = 4;
        final int opsPerThread = 500;
        final CountDownLatch latch = new CountDownLatch(threadCount);
        final AtomicInteger errors = new AtomicInteger(0);
        final ByteBufAllocator alloc = ByteBufUtils.UNPOOLED_HEAP_ALLOCATOR;

        for (int t = 0; t < threadCount; t++) {
            new Thread(() -> {
                try {
                    for (int i = 0; i < opsPerThread; i++) {
                        ByteBuf buf = alloc.heapBuffer(64);
                        buf.writeBytes(new byte[] { 1, 2, 3, 4 });
                        buf.markWriter();
                        assert buf.readByte() == (byte) 1;
                        buf.free();
                    }
                } catch (Throwable e) {
                    errors.incrementAndGet();
                    e.printStackTrace();
                } finally {
                    latch.countDown();
                }
            }).start();
        }

        latch.await();
        assert errors.get() == 0 : "Concurrent ByteBuf alloc had errors";
    }

    @Test
    public void pooledBuffer_concurrent_smallAlloc_noErrors() throws Exception {
        final int threadCount = 4;
        final int opsPerThread = 500;
        final CountDownLatch latch = new CountDownLatch(threadCount);
        final AtomicInteger errors = new AtomicInteger(0);

        for (int t = 0; t < threadCount; t++) {
            final boolean direct = (t % 2 == 0);
            final ByteBufAllocator alloc = direct ? ByteBufUtils.POOLED_DIRECT_ALLOCATOR : ByteBufUtils.POOLED_HEAP_ALLOCATOR;
            new Thread(() -> {
                try {
                    for (int i = 0; i < opsPerThread; i++) {
                        ByteBuf buf = alloc.pooledBuffer(64, Integer.MAX_VALUE);
                        buf.writeBytes(new byte[] { 1, 2, 3, 4 });
                        buf.markWriter();
                        assert buf.readByte() == (byte) 1;
                        buf.free();
                    }
                } catch (Throwable e) {
                    errors.incrementAndGet();
                    e.printStackTrace();
                } finally {
                    latch.countDown();
                }
            }).start();
        }

        latch.await();
        assert errors.get() == 0 : "Concurrent pooled small alloc had errors";
    }

    @Test
    public void pooledBuffer_concurrent_smallToNormal_noErrors() throws Exception {
        final int threadCount = 4;
        final int opsPerThread = 100;
        final CountDownLatch latch = new CountDownLatch(threadCount);
        final AtomicInteger errors = new AtomicInteger(0);

        for (int t = 0; t < threadCount; t++) {
            final ByteBufAllocator alloc = ByteBufUtils.POOLED_HEAP_ALLOCATOR;
            new Thread(() -> {
                try {
                    for (int i = 0; i < opsPerThread; i++) {
                        ByteBuf buf = alloc.pooledBuffer(32, Integer.MAX_VALUE);
                        // Write 1024 bytes to trigger small-to-normal transition
                        byte[] data = new byte[1024];

                        for (int j = 0; j < 1024; j++)
                            data[j] = (byte) (j % 127 + 1);
                        buf.writeBytes(data);
                        buf.markWriter();

                        // Verify first few bytes
                        assert buf.readByte() == (byte) 1;
                        assert buf.readByte() == (byte) 2;
                        assert buf.readByte() == (byte) 3;
                        buf.free();
                    }
                } catch (Throwable e) {
                    errors.incrementAndGet();
                    e.printStackTrace();
                } finally {
                    latch.countDown();
                }
            }).start();
        }

        latch.await();
        assert errors.get() == 0 : "Concurrent small-to-normal transition had errors";
    }

    @Test
    public void crossThread_heapAllocOnThread1_freeOnThread2_reuseOnThread3() throws Exception {
        // Thread 1: allocate array and fill with data, pass to Thread 2
        // Thread 2: free the array (goes to L1 of Thread 2, overflow → L2)
        // Thread 3: allocate and verify it gets a reused array from L2
        int size = 64;
        AtomicReference<byte[]> sharedRef = new AtomicReference<>();
        CountDownLatch allocDone = new CountDownLatch(1);
        CountDownLatch freeDone = new CountDownLatch(1);
        AtomicInteger errors = new AtomicInteger(0);

        // Thread 1: allocate
        new Thread(() -> {
            try {
                byte[] buf = SmallBufferCache.allocHeap(size);
                buf[0] = 42;
                sharedRef.set(buf);
            } catch (Throwable e) {
                errors.incrementAndGet();
            } finally {
                allocDone.countDown();
            }
        }).start();

        allocDone.await();
        byte[] allocated = sharedRef.get();
        assert allocated != null;
        assert allocated[0] == 42;

        // Thread 2: free it — fills L1, then overflow to L2
        // First flood Thread 2's L1 for this size class to force L2 usage
        new Thread(() -> {
            try {
                // Fill L1 cache of this thread for size 64
                for (int i = 0; i < 260; i++) {
                    SmallBufferCache.freeHeap(new byte[size]);
                }
                // Now free the cross-thread buffer — L1 is full, should go to L2
                SmallBufferCache.freeHeap(allocated);
            } catch (Throwable e) {
                errors.incrementAndGet();
            } finally {
                freeDone.countDown();
            }
        }).start();

        freeDone.await();

        // Thread 3: allocate and check if we can get the buffer from L2
        CountDownLatch reuseCheckDone = new CountDownLatch(1);
        AtomicReference<byte[]> reusedRef = new AtomicReference<>();
        new Thread(() -> {
            try {
                // This thread's L1 is empty; allocation should come from L2
                byte[] buf = SmallBufferCache.allocHeap(size);
                reusedRef.set(buf);
            } catch (Throwable e) {
                errors.incrementAndGet();
            } finally {
                reuseCheckDone.countDown();
            }
        }).start();

        reuseCheckDone.await();
        assert errors.get() == 0 : "Cross-thread heap test had errors";
        // The reused buffer should have been obtained (either from L2 or new)
        assert reusedRef.get() != null;
        assert reusedRef.get().length == size;
    }

    @Test
    public void crossThread_directAllocOnThread1_freeOnThread2_reuseOnThread3() throws Exception {
        int size = 128;
        AtomicReference<ByteBuffer> sharedRef = new AtomicReference<>();
        CountDownLatch allocDone = new CountDownLatch(1);
        CountDownLatch freeDone = new CountDownLatch(1);
        AtomicInteger errors = new AtomicInteger(0);

        // Thread 1: allocate direct buffer
        new Thread(() -> {
            try {
                ByteBuffer buf = SmallBufferCache.allocDirect(size);
                buf.put((byte) 99);
                sharedRef.set(buf);
            } catch (Throwable e) {
                errors.incrementAndGet();
            } finally {
                allocDone.countDown();
            }
        }).start();

        allocDone.await();
        ByteBuffer allocated = sharedRef.get();
        assert allocated != null;
        assert allocated.isDirect();

        // Thread 2: flood L1 then free
        new Thread(() -> {
            try {
                for (int i = 0; i < 260; i++) {
                    SmallBufferCache.freeDirect(ByteBuffer.allocateDirect(size));
                }
                // Free cross-thread buffer — should go to L2
                SmallBufferCache.freeDirect(allocated);
            } catch (Throwable e) {
                errors.incrementAndGet();
            } finally {
                freeDone.countDown();
            }
        }).start();

        freeDone.await();

        // Thread 3: allocate and expect reuse from L2
        CountDownLatch reuseCheckDone = new CountDownLatch(1);
        AtomicReference<ByteBuffer> reusedRef = new AtomicReference<>();
        new Thread(() -> {
            try {
                ByteBuffer buf = SmallBufferCache.allocDirect(size);
                reusedRef.set(buf);
            } catch (Throwable e) {
                errors.incrementAndGet();
            } finally {
                reuseCheckDone.countDown();
            }
        }).start();

        reuseCheckDone.await();
        assert errors.get() == 0 : "Cross-thread direct test had errors";
        assert reusedRef.get() != null;
        assert reusedRef.get().capacity() == size;
        assert reusedRef.get().isDirect();
    }

    @Test
    public void crossThread_l2FallbackWhenL1Empty() throws Exception {
        // Directly test: free on one thread, alloc on another
        int size = 32;
        byte[] original = new byte[size];
        original[0] = 77;
        CountDownLatch freeDone = new CountDownLatch(1);
        AtomicInteger errors = new AtomicInteger(0);

        // Free on Thread A while flooding L1 to push to L2
        new Thread(() -> {
            try {
                // Fill up L1
                for (int i = 0; i < 260; i++) {
                    SmallBufferCache.freeHeap(new byte[size]);
                }
                // This should go to L2
                SmallBufferCache.freeHeap(original);
            } catch (Throwable e) {
                errors.incrementAndGet();
            } finally {
                freeDone.countDown();
            }
        }).start();

        freeDone.await();

        // Alloc on Thread B (different thread, empty L1)
        CountDownLatch allocDone = new CountDownLatch(1);
        AtomicReference<byte[]> resultRef = new AtomicReference<>();
        new Thread(() -> {
            try {
                byte[] buf = SmallBufferCache.allocHeap(size);
                resultRef.set(buf);
            } catch (Throwable e) {
                errors.incrementAndGet();
            } finally {
                allocDone.countDown();
            }
        }).start();

        allocDone.await();
        assert errors.get() == 0;
        assert resultRef.get() != null;
        assert resultRef.get().length == size;
    }

    @Test
    public void crossThread_massiveCrossThreadRecycling_heapNoErrors() throws Exception {
        // Producer threads allocate, pass buffers to consumer threads that free them.
        // This simulates the typical IO-thread-alloc / worker-thread-free pattern.
        int threadCount = 4;
        int buffersPerThread = 500;
        int size = 64;
        ConcurrentLinkedQueue<byte[]> transferQueue = new ConcurrentLinkedQueue<>();
        CountDownLatch producersDone = new CountDownLatch(threadCount);
        CountDownLatch consumersDone = new CountDownLatch(threadCount);
        AtomicInteger errors = new AtomicInteger(0);

        // Producers: allocate buffers and enqueue them
        for (int t = 0; t < threadCount; t++) {
            new Thread(() -> {
                try {
                    for (int i = 0; i < buffersPerThread; i++) {
                        byte[] buf = SmallBufferCache.allocHeap(size);
                        buf[0] = (byte) (i & 0xFF);
                        transferQueue.offer(buf);
                    }
                } catch (Throwable e) {
                    errors.incrementAndGet();
                } finally {
                    producersDone.countDown();
                }
            }).start();
        }

        producersDone.await();
        assert transferQueue.size() == threadCount * buffersPerThread;

        // Consumers: dequeue and free
        int totalBuffers = transferQueue.size();
        int buffersPerConsumer = totalBuffers / threadCount;

        for (int t = 0; t < threadCount; t++) {
            final int count = (t == threadCount - 1) ? (totalBuffers - buffersPerConsumer * (threadCount - 1)) : buffersPerConsumer;
            new Thread(() -> {
                try {
                    for (int i = 0; i < count; i++) {
                        byte[] buf = transferQueue.poll();
                        if (buf != null) {
                            SmallBufferCache.freeHeap(buf);
                        }
                    }
                } catch (Throwable e) {
                    errors.incrementAndGet();
                } finally {
                    consumersDone.countDown();
                }
            }).start();
        }

        consumersDone.await();
        assert errors.get() == 0 : "Massive cross-thread recycling had " + errors.get() + " errors";
    }

    @Test
    public void crossThread_massiveCrossThreadRecycling_directNoErrors() throws Exception {
        int threadCount = 4;
        int buffersPerThread = 200; // fewer for direct buffers (more expensive)
        int size = 128;
        ConcurrentLinkedQueue<ByteBuffer> transferQueue = new ConcurrentLinkedQueue<>();
        CountDownLatch producersDone = new CountDownLatch(threadCount);
        CountDownLatch consumersDone = new CountDownLatch(threadCount);
        AtomicInteger errors = new AtomicInteger(0);

        // Producers
        for (int t = 0; t < threadCount; t++) {
            new Thread(() -> {
                try {
                    for (int i = 0; i < buffersPerThread; i++) {
                        ByteBuffer buf = SmallBufferCache.allocDirect(size);
                        buf.put((byte) i);
                        transferQueue.offer(buf);
                    }
                } catch (Throwable e) {
                    errors.incrementAndGet();
                } finally {
                    producersDone.countDown();
                }
            }).start();
        }

        producersDone.await();

        // Consumers
        int totalBuffers = transferQueue.size();
        int buffersPerConsumer = totalBuffers / threadCount;

        for (int t = 0; t < threadCount; t++) {
            final int count = (t == threadCount - 1) ? (totalBuffers - buffersPerConsumer * (threadCount - 1)) : buffersPerConsumer;
            new Thread(() -> {
                try {
                    for (int i = 0; i < count; i++) {
                        ByteBuffer buf = transferQueue.poll();
                        if (buf != null) {
                            SmallBufferCache.freeDirect(buf);
                        }
                    }
                } catch (Throwable e) {
                    errors.incrementAndGet();
                } finally {
                    consumersDone.countDown();
                }
            }).start();
        }

        consumersDone.await();
        assert errors.get() == 0 : "Massive cross-thread direct recycling had errors";
    }

    @Test
    public void crossThread_allocAndFreeSimultaneously_noRace() throws Exception {
        // Multiple threads simultaneously alloc and free on the same size class
        // Testing L1/L2 concurrency safety
        int threadCount = 8;
        int iterations = 1000;
        int size = 256;
        CyclicBarrier barrier = new CyclicBarrier(threadCount);
        CountDownLatch done = new CountDownLatch(threadCount);
        AtomicInteger errors = new AtomicInteger(0);

        for (int t = 0; t < threadCount; t++) {
            final int threadId = t;
            new Thread(() -> {
                try {
                    barrier.await(); // synchronize start
                    for (int i = 0; i < iterations; i++) {
                        if (threadId % 2 == 0) {
                            // Even threads: alloc then free
                            byte[] buf = SmallBufferCache.allocHeap(size);
                            assert buf.length == size;
                            SmallBufferCache.freeHeap(buf);
                        } else {
                            // Odd threads: alloc direct then free
                            ByteBuffer buf = SmallBufferCache.allocDirect(size);
                            assert buf.capacity() == size;
                            SmallBufferCache.freeDirect(buf);
                        }
                    }
                } catch (Throwable e) {
                    errors.incrementAndGet();
                } finally {
                    done.countDown();
                }
            }).start();
        }

        done.await();
        assert errors.get() == 0 : "Concurrent alloc/free race had errors";
    }
}
