/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.util.concurrent.locks.Lock;

/**
 * Logical allocation bucket inside a {@link BufferPool}.
 * <p>Each arena holds a group of {@link PageChunkPool}s whose usage ratio falls
 * into a similar range. Allocation scans the arena's internal ring structure so
 * requests are spread across chunks instead of concentrating on a single pool.
 * <p>When a chunk becomes too full or too empty, it is migrated to a neighbour
 * arena according to the configured thresholds. This keeps hot chunks densely
 * packed while allowing nearly empty chunks in the initial arena to be released
 * back to the allocator when appropriate.
 * <p>The arena itself serialises chunk migration with a shared lock; the actual
 * page allocation inside each {@link PageChunkPool} remains the responsibility
 * of the chunk pool implementation.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 * @see BufferPool
 * @see PageChunkPool
 */
class BufferArena {
    private final BufferPool                bufferPool;
    private final BufferRing<PageChunkPool> bufferRing;
    private final Lock                      shareLock;
    private       double                    prevValve;
    private       BufferArena               prev;
    private       double                    nextValve;
    private       BufferArena               next;

    BufferArena(BufferPool bufferPool, Lock shareLock) {
        this.bufferPool = bufferPool;
        this.bufferRing = new BufferRing<>();
        this.shareLock = shareLock;
    }

    private static int checkUsage(PageChunkPool pool) {
        double usage = pool.getUsage();
        BufferArena arena = (BufferArena) pool.getOwner();

        if (usage < arena.prevValve && arena.prev != null) {
            return -1;  // move to prev
        } else if (usage >= arena.nextValve) {
            return 1;   // move to next
        } else {
            return 0;
        }
    }

    public int getChunkCount() {
        return this.bufferRing.size();
    }

    public void configMove(double prevValve, BufferArena prev, double nextValve, BufferArena next) {
        this.prevValve = prevValve;
        this.prev = prev;
        this.nextValve = nextValve;
        this.next = next;
    }

    public BufferTarget requestBuffer(int capacity) {
        int cnt = this.bufferRing.size();
        if (cnt == 0) {
            return null;
        }

        // Allocation can move a chunk between arenas, so release the ring lock before requesting pages.
        for (int i = 0; i < cnt; i++) {
            PageChunkPool chunkPool = this.bufferRing.next();
            if (chunkPool == null) {
                continue;
            }

            PageChunkSplit pages = chunkPool.requestPages(capacity);
            if (pages == null) {
                continue;
            }

            try {
                return this.bufferPool.requestBuffer(pages);
            } catch (Exception e) {
                // A failed view still owns the reserved page range.
                pages.free();
            }
        }

        return null;
    }

    BufferTarget allocateNewChunk(int capacity, BufferAllocator alloc) {
        PageChunkPool pool = this.bufferPool.newAllocator(alloc);
        // Reserve the first allocation before the arena can observe and retire an empty chunk.
        PageChunkSplit pages = pool.requestPages(capacity);
        this.lockOffer(pool);
        return this.bufferPool.requestBuffer(pages);
    }

    public void lockOffer(PageChunkPool pool) {
        try {
            this.shareLock.lock();
            this.normalOffer(pool);
        } finally {
            this.shareLock.unlock();
        }
    }

    private void normalOffer(PageChunkPool pool) {
        pool.setOwner(this);
        pool.setNotify(cbPool -> {
            // The initial arena also retires idle chunks whose usage did not cross a threshold.
            if (checkUsage(cbPool) == 0 && (this.prev != null || cbPool.getUsage() > 0.000001d)) {
                return;
            }

            try {
                this.shareLock.lock();
                this.triggerUsage(cbPool);
            } finally {
                this.shareLock.unlock();
            }
        });
        this.bufferRing.add(pool);

        if (checkUsage(pool) != 0) {
            this.triggerUsage(pool);
        }
    }

    private void triggerUsage(PageChunkPool pool) {
        int mov = checkUsage(pool);
        if (mov == 0) {
            if (this.prev == null && pool.getUsage() <= 0.000001d) {
                // Keep at least one chunk in qInit as warm cache to avoid
                // costly re-allocation on rapid alloc+free cycles.
                if (this.bufferRing.size() > 1 && this.bufferPool.freeAllocator(pool)) {
                    this.bufferRing.remove(pool);
                }
            }
            return;
        }

        BufferArena arena = (BufferArena) pool.getOwner();
        if (mov < 0) {
            if (arena.prev != null) {
                arena.bufferRing.remove(pool);
                arena.prev.normalOffer(pool);
            }
        } else {
            if (arena.next != null) {
                arena.bufferRing.remove(pool);
                arena.next.normalOffer(pool);
            }
        }
    }

    @Override
    public String toString() {
        StringBuilder buf = new StringBuilder();
        if (this.bufferRing.size() == 0) {
            return "none";
        }

        for (int i = 0; i < this.bufferRing.size(); i++) {
            if (i > 0) {
                buf.append(ByteBufUtils.NEWLINE);
            }
            PageChunkPool chunkPool = this.bufferRing.find(i);
            buf.append(chunkPool);
        }

        return buf.toString();
    }
}
