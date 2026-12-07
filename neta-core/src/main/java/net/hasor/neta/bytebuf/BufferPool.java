/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import net.hasor.cobble.ObjectUtils;

/**
 * Pooled memory manager based on the buddy-allocation algorithm.
 * <p>A {@code BufferPool} partitions memory into fixed-size pages and organises
 * them into a chain of six utilisation arenas, modelled after Netty's
 * {@code PooledByteBufAllocator}:
 * <pre>
 *  Arena chain (utilisation thresholds):
 *  qInit(0-25%) → q000(1-50%) → q025(25-75%) → q050(50-100%) → q075(75-100%) → q100(100%+)
 *  Allocation: start search at q000 → q025 → q050 → q075 → q100
 *              fall back to qInit when all others are full.
 *  Deallocation: chunk’s utilisation is re-evaluated and the chunk migrates
 *                to the arena matching its new utilisation level.
 * </pre>
 * <p>Each arena holds a {@link BufferArena} (a ring of {@link PageChunkPool}s).
 * Each {@code PageChunkPool} implements a buddy-tree allocator over a contiguous
 * array of pages (default tree height = 12, so 4096 pages per chunk).
 * <p>{@link BufferPoolUtils} stripes allocation across memory-budgeted,
 * storage-type-specific pools. Each pool can cache one small allocation,
 * avoiding both thread-exit leaks and retention of many otherwise empty chunks.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 * @see BufferArena
 * @see PageChunkPool
 * @see BufferPoolUtils
 */
class BufferPool {
    private static final int                  MAX_CACHED_CAPACITY = 32 * 1024;
    protected final      BufferArena          qInit;// 000%~025%
    protected final      BufferArena          q000; // 001%~050%
    protected final      BufferArena          q025; // 025%~075%
    protected final      BufferArena          q050; // 050%~100%
    protected final      BufferArena          q075; // 075%~100%
    protected final      BufferArena          q100; // 100%~MAX
    protected final      BufferArena[]        arenaList;
    private final        int                  pageSize;
    private final        int                  buddyTreeHeight;
    private final        int                  maximumChunkCount;
    private final        int                  memoryChunkSize;
    private final        Map<Integer, Buffer> bufferPool;
    private final        AtomicInteger        memAddressSeq;
    private final        Lock                 allocationLock      = new ReentrantLock();
    private volatile     long                 memoryCapacity;
    private              Buffer               cachedBuffer;

    public BufferPool(int pageSize) {
        this(pageSize, -1, 12);
    }

    public BufferPool(int pageSize, int maximumChunkCount) {
        this(pageSize, maximumChunkCount, 12);
    }

    public BufferPool(int pageSize, int maximumChunkCount, int buddyTreeHeight) {
        if (maximumChunkCount != -1) {
            ObjectUtils.assertTrue(maximumChunkCount > 0, "if config maximumChunkCount, greater than 0.");
        }

        this.pageSize = pageSize;
        this.buddyTreeHeight = buddyTreeHeight;
        this.maximumChunkCount = maximumChunkCount;
        this.memoryChunkSize = (int) Math.pow(2, buddyTreeHeight);
        this.bufferPool = new ConcurrentHashMap<>();
        this.memAddressSeq = new AtomicInteger(1);
        Lock shareLock = new ReentrantLock(false);

        // init Arena
        this.qInit = new BufferArena(this, shareLock);
        this.q000 = new BufferArena(this, shareLock);
        this.q025 = new BufferArena(this, shareLock);
        this.q050 = new BufferArena(this, shareLock);
        this.q075 = new BufferArena(this, shareLock);
        this.q100 = new BufferArena(this, shareLock);

        // qInit <---> q000 <---> q025 <---> q050 <---> q075 <---> q100
        this.qInit.configMove(0, null, 25.0, this.q000);
        this.q000.configMove(1.0, this.qInit, 50.0, this.q025);
        this.q025.configMove(25.0, this.q000, 75.0, this.q050);
        this.q050.configMove(50.0, this.q025, 100.0, this.q075);
        this.q075.configMove(75.0, this.q050, 100.0, this.q100);
        this.q100.configMove(100.0, this.q075, 100.0, null);

        this.arenaList = new BufferArena[] { this.q050, this.q025, this.q000, this.qInit, this.q075 };
    }

    public int getMemPageSize() {
        return pageSize;
    }

    public long getMemChunkSize() {
        return (long) this.pageSize * (long) this.memoryChunkSize;
    }

    public long getMemCapacity() {
        return this.memoryCapacity;
    }

    public long getMemMaxCapacity() {
        if (this.maximumChunkCount == -1) {
            return -1;
        } else {
            return (long) this.maximumChunkCount * this.getMemChunkSize();
        }
    }

    public Buffer getMemory(int memAddress) {
        Buffer buffer = this.bufferPool.get(memAddress);
        if (buffer != null) {
            return buffer;
        }

        throw new IllegalStateException("Invalid memory block. The memory block may have been freed.");
    }

    BufferTarget requestBuffer(PageChunkSplit pages) {
        Buffer memory = this.getMemory(pages.getMemAddress());
        return BufferTarget.forPages(pages, memory);
    }

    public Buffer requestBuffer(int capacity, BufferAllocator alloc) {
        ObjectUtils.checkPositive(capacity, "capacity");
        if (capacity > this.getMemChunkSize()) {
            return BufferWrap.wrap(alloc.jvmBuffer(capacity), false);
        }

        Buffer cached = this.takeCachedBuffer(capacity);
        if (cached != null) {
            return cached;
        }

        // A contended page scan must not be mistaken for an exhausted pool.
        this.allocationLock.lock();
        try {
            Buffer buffer = this.requestFromArenas(capacity);
            if (buffer != null) {
                return buffer;
            }

            // Reclaim idle cached pages before growing or enforcing the chunk limit.
            cached = this.takeCachedBuffer(0);
            if (cached != null) {
                if (cached.capacity() >= capacity) {
                    return cached;
                }

                cached.free();
                buffer = this.requestFromArenas(capacity);
                if (buffer != null) {
                    return buffer;
                }
            }

            return this.qInit.allocateNewChunk(capacity, alloc);
        } finally {
            this.allocationLock.unlock();
        }
    }

    private Buffer requestFromArenas(int capacity) {
        for (BufferArena arena : this.arenaList) {
            BufferTarget buffer = arena.requestBuffer(capacity);
            if (buffer != null) {
                return buffer;
            }
        }
        return null;
    }

    private synchronized Buffer takeCachedBuffer(int capacity) {
        if (this.cachedBuffer != null && this.cachedBuffer.capacity() >= capacity) {
            Buffer buffer = this.cachedBuffer;
            this.cachedBuffer = null;
            return buffer;
        }
        return null;
    }

    void recycleBuffer(Buffer buffer) {
        if (buffer instanceof BufferTarget && buffer.capacity() > 0 && buffer.capacity() <= MAX_CACHED_CAPACITY) {
            synchronized (this) {
                if (this.cachedBuffer == null) {
                    this.cachedBuffer = buffer;
                    return;
                }
            }
        }

        // Returning pages can acquire the arena lock; never do that while holding this monitor.
        buffer.free();
    }

    synchronized PageChunkPool newAllocator(BufferAllocator alloc) {
        if (this.maximumChunkCount > 0 && this.bufferPool.size() >= this.maximumChunkCount) {
            throw new OutOfMemoryPoolException("OutOfMemory the BufferPool maximum chunks " + this.maximumChunkCount + ", current is " + this.bufferPool.size());
        }

        int memAddress = this.memAddressSeq.getAndIncrement();
        PageChunkPool pool = new PageChunkPool(memAddress, this.pageSize, this.buddyTreeHeight);
        BufferWrap buffer = BufferWrap.wrap(alloc.jvmBuffer(pool.getCapacity()), false);

        this.bufferPool.put(memAddress, buffer);
        this.memoryCapacity = this.memoryCapacity + buffer.capacity();
        return pool;
    }

    public synchronized boolean freeAllocator(PageChunkPool allocator) {
        int memAddress = allocator.getMemAddress();
        if (!this.bufferPool.containsKey(memAddress) || !allocator.tryRetire()) {
            return false;
        }

        Buffer buffer = this.bufferPool.get(memAddress);
        this.bufferPool.remove(memAddress);
        this.memoryCapacity = this.memoryCapacity - buffer.capacity();
        buffer.free();
        return true;
    }

    @Override
    public String toString() {
        String NEWLINE = ByteBufUtils.NEWLINE;
        return "Chunk(s) at 0~25%:" + NEWLINE      //
                + "\t" + this.qInit + NEWLINE      //
                + "Chunk(s) at 0~50%:" + NEWLINE   //
                + "\t" + this.q000 + NEWLINE       //
                + "Chunk(s) at 25~75%:" + NEWLINE  //
                + "\t" + this.q025 + NEWLINE       //
                + "Chunk(s) at 50~100%:" + NEWLINE //
                + "\t" + this.q050 + NEWLINE       //
                + "Chunk(s) at 75~100%:" + NEWLINE //
                + "\t" + this.q075 + NEWLINE       //
                + "Chunk(s) at 100%:" + NEWLINE    //
                + "\t" + this.q100 + NEWLINE       //
                + "small subpages:" + NEWLINE;
    }
}
