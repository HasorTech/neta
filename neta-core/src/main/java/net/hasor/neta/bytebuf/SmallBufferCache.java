/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.nio.Buffer;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Two-level cache for small buffer allocations, similar to Netty's PoolThreadCache.
 * <p>
 * Provides fast allocation and deallocation for small buffers organized
 * by power-of-2 size classes: 4, 8, 16, 32, 64, 128, 256, 512 bytes.
 * <p>
 * Strategy (2-Level Cache):
 * <ul>
 *   <li><b>L1 (ThreadLocal)</b>: Fast, lock-free, per-thread cache — primary choice for same-thread alloc/free</li>
 *   <li><b>L2 (Global Shared)</b>: Concurrent queues allow any thread to reuse buffers
 *       that overflowed L1 or were moved out of L1 by a trim.</li>
 *   <li>Allocations &le; {@link #MAX_SMALL_SIZE} first try L1, then L2, then allocate new</li>
 *   <li>Freed buffers first try L1, then L2. Buffers that cannot be cached are discarded.</li>
 * </ul>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2024-02-16
 */
final class SmallBufferCache {
    /** Maximum buffer size eligible for small buffer caching. */
    static final         int                                   MAX_SMALL_SIZE       = 512;
    /** Minimum size class. */
    private static final int                                   MIN_SIZE_CLASS       = 4;
    /** Number of size classes: 4, 8, 16, 32, 64, 128, 256, 512 */
    private static final int                                   NUM_SIZE_CLASSES     = 8;
    /** Maximum number of cached buffers per size class per thread (L1). */
    private static final int                                   L1_CAPACITY          = 256;
    /** Maximum number of cached buffers per size class in global shared cache (L2). */
    private static final int                                   L2_CAPACITY          = 64;
    // L1: Thread-local caches for heap byte arrays
    private static final ThreadLocal<ArrayDeque<byte[]>[]>     HEAP_CACHES          = ThreadLocal.withInitial(SmallBufferCache::createHeapCaches);
    // L1: Thread-local caches for direct ByteBuffer
    private static final ThreadLocal<ArrayDeque<ByteBuffer>[]> BUFFER_DIRECT_CACHES = ThreadLocal.withInitial(SmallBufferCache::createBufferCaches);
    // L2: Global shared caches for heap byte arrays (cross-thread recycling)
    private static final SharedBufferCache<byte[]>[]           GLOBAL_HEAP_CACHES   = createGlobalCaches();
    // L2: Global shared caches for direct ByteBuffer (cross-thread recycling)
    private static final SharedBufferCache<ByteBuffer>[]       GLOBAL_DIRECT_CACHES = createGlobalCaches();

    /**
     * Check if a capacity qualifies as a small allocation.
     * @param capacity the requested capacity
     * @return true if the capacity is eligible for small buffer caching
     */
    static boolean isSmallSize(int capacity) {
        return capacity > 0 && capacity <= MAX_SMALL_SIZE;
    }

    /**
     * Normalize capacity to the next power-of-2 size class (minimum {@link #MIN_SIZE_CLASS}).
     * @param capacity the requested capacity
     * @return normalized size class, or -1 if capacity exceeds {@link #MAX_SMALL_SIZE}, or 0 if capacity &le; 0
     */
    static int normalizeCapacity(int capacity) {
        if (capacity <= 0) {
            return 0;
        }
        if (capacity > MAX_SMALL_SIZE) {
            return -1;
        }
        if (capacity <= MIN_SIZE_CLASS) {
            return MIN_SIZE_CLASS;
        }

        // Round up to the next power of 2
        int n = capacity - 1;
        n |= n >>> 1;
        n |= n >>> 2;
        n |= n >>> 4;
        n |= n >>> 8;
        n |= n >>> 16;
        return n + 1;
    }

    /**
     * Compute the cache index for a normalized (power-of-2) size.
     * 4 → 0, 8 → 1, 16 → 2, 32 → 3, 64 → 4, 128 → 5, 256 → 6, 512 → 7
     */
    private static int index(int normalizedSize) {
        return Integer.numberOfTrailingZeros(normalizedSize) - 2;
    }

    /**
     * Check if a capacity is a valid cacheable size class.
     * Must be a power-of-2, between {@link #MIN_SIZE_CLASS} and {@link #MAX_SMALL_SIZE}.
     */
    private static boolean isSizeClass(int capacity) {
        return capacity >= MIN_SIZE_CLASS && capacity <= MAX_SMALL_SIZE && (capacity & (capacity - 1)) == 0;
    }

    // ==================== Heap byte[] ====================

    /**
     * Allocate a heap byte array. If the capacity matches a size class,
     * attempts to return a cached array from L1 (thread-local) then L2 (global shared);
     * otherwise allocates a new one.
     * <p>The returned array length is always exactly equal to the requested capacity.
     * @param capacity the required capacity
     * @return a byte array with length == capacity
     */
    static byte[] allocHeap(int capacity) {
        if (!isSizeClass(capacity)) {
            return new byte[capacity];
        }

        int idx = index(capacity);
        // L1: try thread-local cache first (fast path)
        ArrayDeque<byte[]> l1 = HEAP_CACHES.get()[idx];
        byte[] buf = l1.pollFirst();
        if (buf != null) {
            return buf;
        }

        // L2: try global shared cache (cross-thread reuse)
        buf = GLOBAL_HEAP_CACHES[idx].poll();
        if (buf != null) {
            return buf;
        }

        return new byte[capacity];
    }

    /**
     * Return a heap byte array to cache for reuse.
     * First tries L1 (thread-local), overflow goes to L2 (global shared).
     * The array is only cached if its length matches a valid size class.
     * @param buf the byte array to return (may be null, silently ignored)
     */
    static void freeHeap(byte[] buf) {
        if (buf == null) {
            return;
        }

        int len = buf.length;
        if (!isSizeClass(len)) {
            return;
        }

        int idx = index(len);
        // L1: try thread-local cache first (fast path)
        ArrayDeque<byte[]> l1 = HEAP_CACHES.get()[idx];
        if (l1.size() < L1_CAPACITY) {
            l1.offerFirst(buf);
            return;
        }

        // L2: overflow to global shared cache (enables cross-thread reuse)
        GLOBAL_HEAP_CACHES[idx].offer(buf);
    }

    // ==================== Direct ByteBuffer ====================

    /**
     * Allocate a direct ByteBuffer. If the capacity matches a size class,
     * attempts to return a cached buffer from L1 (thread-local) then L2 (global shared);
     * otherwise allocates a new one.
     * <p>The returned buffer's capacity is always exactly equal to the requested capacity.
     * The buffer is returned in a cleared state (position=0, limit=capacity).
     * @param capacity the required capacity
     * @return a direct ByteBuffer with capacity == requested
     */
    static ByteBuffer allocDirect(int capacity) {
        if (!isSizeClass(capacity)) {
            return ByteBuffer.allocateDirect(capacity);
        }

        int idx = index(capacity);
        // L1: try thread-local cache first (fast path)
        ArrayDeque<ByteBuffer> l1 = BUFFER_DIRECT_CACHES.get()[idx];
        ByteBuffer buf = l1.pollFirst();
        if (buf != null) {
            ((Buffer) buf).clear();
            return buf;
        }

        // L2: try global shared cache (cross-thread reuse)
        buf = GLOBAL_DIRECT_CACHES[idx].poll();
        if (buf != null) {
            ((Buffer) buf).clear();
            return buf;
        }

        return ByteBuffer.allocateDirect(capacity);
    }

    /**
     * Return a direct ByteBuffer to cache for reuse.
     * First tries L1 (thread-local), overflow goes to L2 (global shared).
     * The buffer is only cached if its capacity matches a valid size class and is writable and direct.
     * @param buf the ByteBuffer to return (may be null, silently ignored)
     * @return true if the buffer was cached, false otherwise (caller should clean up if needed)
     */
    static boolean freeDirect(ByteBuffer buf) {
        if (buf == null || !buf.isDirect() || buf.isReadOnly()) {
            return false;
        }

        int len = buf.capacity();
        if (!isSizeClass(len)) {
            return false;
        }

        int idx = index(len);
        // L1: try thread-local cache first (fast path)
        ArrayDeque<ByteBuffer> l1 = BUFFER_DIRECT_CACHES.get()[idx];
        if (l1.size() < L1_CAPACITY) {
            l1.offerFirst(buf);
            return true;
        }

        // L2: overflow to global shared cache (enables cross-thread reuse)
        return GLOBAL_DIRECT_CACHES[idx].offer(buf);
    }

    // ==================== Pooled small buffer factory ====================

    /**
     * Allocate a small {@link Buffer} wrapped in {@link BufferWrap}, for use with {@link PooledByteBuf}.
     * The buffer is backed by the thread-local SmallBufferCache and will be returned to cache on free.
     * @param isDirect whether to allocate a direct or heap buffer
     * @param capacity the required capacity
     * @return a Buffer backed by a small cached buffer
     */
    static net.hasor.neta.bytebuf.Buffer allocSmallBuffer(boolean isDirect, int capacity) {
        int normalizedCapacity = normalizeCapacity(capacity);
        int allocationSize = normalizedCapacity > 0 ? normalizedCapacity : capacity;
        if (isDirect) {
            return BufferWrap.wrap(allocDirect(allocationSize), true);
        }

        return BufferWrap.wrapSmallHeap(allocHeap(allocationSize));
    }

    // ==================== L1 Cache Trimming ====================

    /**
     * Clear all L1 (thread-local) caches for the calling thread.
     * Cached buffers are moved to L2 (global shared) if there is room; otherwise discarded for GC.
     * <p>Call this when a thread is about to be retired, or periodically
     * to keep per-thread memory usage bounded.
     */
    static void trimCurrentThread() {
        ArrayDeque<byte[]>[] heapCaches = HEAP_CACHES.get();
        for (int i = 0; i < NUM_SIZE_CLASSES; i++) {
            drainToGlobal(heapCaches[i], GLOBAL_HEAP_CACHES[i]);
        }
        ArrayDeque<ByteBuffer>[] directCaches = BUFFER_DIRECT_CACHES.get();
        for (int i = 0; i < NUM_SIZE_CLASSES; i++) {
            drainToGlobal(directCaches[i], GLOBAL_DIRECT_CACHES[i]);
        }
    }

    private static <T> void drainToGlobal(ArrayDeque<T> l1, SharedBufferCache<T> l2) {
        T item;
        while ((item = l1.pollFirst()) != null) {
            l2.offer(item);
        }
    }

    // ==================== Factory methods ====================

    @SuppressWarnings("unchecked")
    private static ArrayDeque<byte[]>[] createHeapCaches() {
        ArrayDeque<byte[]>[] caches = new ArrayDeque[NUM_SIZE_CLASSES];
        for (int i = 0; i < NUM_SIZE_CLASSES; i++) {
            caches[i] = new ArrayDeque<>();
        }

        return caches;
    }

    @SuppressWarnings("unchecked")
    private static ArrayDeque<ByteBuffer>[] createBufferCaches() {
        ArrayDeque<ByteBuffer>[] caches = new ArrayDeque[NUM_SIZE_CLASSES];
        for (int i = 0; i < NUM_SIZE_CLASSES; i++) {
            caches[i] = new ArrayDeque<>();
        }

        return caches;
    }

    @SuppressWarnings("unchecked")
    private static <T> SharedBufferCache<T>[] createGlobalCaches() {
        SharedBufferCache<T>[] caches = new SharedBufferCache[NUM_SIZE_CLASSES];
        for (int i = 0; i < NUM_SIZE_CLASSES; i++) {
            caches[i] = new SharedBufferCache<>();
        }

        return caches;
    }

    private static final class SharedBufferCache<T> {
        private final ConcurrentLinkedQueue<T> queue = new ConcurrentLinkedQueue<>();
        private final AtomicInteger            size  = new AtomicInteger();

        private T poll() {
            T item = this.queue.poll();
            if (item != null) {
                this.size.decrementAndGet();
            }
            return item;
        }

        private boolean offer(T item) {
            // Reserve a slot before publishing so concurrent returners cannot oversubscribe it.
            int observed;
            do {
                observed = this.size.get();
                if (observed >= L2_CAPACITY) {
                    return false;
                }
            } while (!this.size.compareAndSet(observed, observed + 1));

            boolean accepted = false;
            try {
                accepted = this.queue.offer(item);
                return accepted;
            } finally {
                if (!accepted) {
                    this.size.decrementAndGet();
                }
            }
        }
    }
}
