/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import net.hasor.cobble.ObjectUtils;

/**
 * Buddy-tree allocator for one contiguous chunk of pages.
 * <p>A {@code PageChunkPool} owns {@code 2^treeHeight} pages and keeps two
 * complementary structures in sync:
 * <pre>
 *  1. chunksMap
 *     Bitmap of page usage. A set bit means the page is currently allocated.
 *     The bitmap is split into byte-sized regions guarded by individual locks.
 *  2. chunksHeads[level]
 *     Lists of aligned candidate ranges for each allocation size.
 *     level 0           = one range covering the whole chunk
 *     level treeHeight  = single-page ranges
 * </pre>
 * <p>Allocation chooses the smallest free range that can satisfy the request,
 * then marks the covered pages in the bitmap. Releasing adjacent ranges clears
 * their bits, allowing a larger aligned range to be claimed on the next search.
 * <p>The {@code memAddress} stored by this class is a logical memory-block ID
 * used to find the actual {@link Buffer} in the owning {@link BufferPool}; it
 * is not a raw native pointer.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2024-02-15
 * @see PageChunk
 * @see PageChunkSplit
 * @see BufferArena
 */
class PageChunkPool {
    protected final  byte[]                  chunksMap;
    private final    int                     memAddress;
    private final    int                     pageSize;
    private final    int                     pageCount;
    private final    int                     capacity;
    private final    int                     height;
    private final    PageChunk[]             chunksHeads;
    private final    ReentrantLock[]         chunksLock;
    private final    AtomicInteger           used; // -1 permanently retires an empty chunk
    private volatile Object                  owner;
    private volatile Consumer<PageChunkPool> notify;

    public PageChunkPool(int memAddress, int pageSize, int treeHeight) {
        this.memAddress = memAddress;
        this.pageSize = pageSize;
        this.pageCount = (int) Math.pow(2, treeHeight);
        this.height = ObjectUtils.checkPositive(treeHeight, "tree Height");

        this.chunksHeads = initPageChunks();
        this.capacity = pageSize * this.pageCount;
        this.chunksMap = new byte[Math.max(1, this.pageCount / 8)];
        this.chunksLock = new ReentrantLock[this.chunksMap.length];
        for (int i = 0; i < this.chunksLock.length; i++) {
            this.chunksLock[i] = new ReentrantLock(false);
        }
        this.used = new AtomicInteger(0);
    }

    /** Returns a power of two size for the given target capacity. */
    static int tableSizeFor(int cap, int maximumSize) {
        int n = cap - 1;
        n |= n >>> 1;
        n |= n >>> 2;
        n |= n >>> 4;
        n |= n >>> 8;
        n |= n >>> 16;
        return (n < 0) ? 1 : (n >= maximumSize) ? maximumSize : n + 1;
    }

    private static int log2(int value) {
        return 31 - Integer.numberOfLeadingZeros(value);
    }

    private static byte checkMask(int form, int to) {
        byte m1 = (byte) (0b11111111 >>> to + 1);
        if (form > 0) {
            byte m2 = (byte) ((byte) 0b10000000 >>> (form - 1));
            return (byte) (m1 | m2);
        } else {
            return m1;
        }
    }

    private static byte useMask(int form, int to) {
        byte m1 = (byte) ((byte) 0b10000000 >> to);
        if (form > 0) {
            byte m2 = (byte) (0b11111111 >>> form);
            return (byte) (m1 & m2);
        } else {
            return m1;
        }
    }

    public Object getOwner() {
        return this.owner;
    }

    public void setOwner(Object owner) {
        this.owner = owner;
    }

    public void setNotify(Consumer<PageChunkPool> notify) {
        this.notify = notify;
    }

    private void updateUsage(int addon) {
        this.used.addAndGet(addon);
        this.notifyUsage();
    }

    private void notifyUsage() {
        if (this.notify != null) {
            this.notify.accept(this);
        }
    }

    public double getUsage() {
        return ((double) Math.max(0, this.used.get()) / (double) this.pageCount) * 100;
    }

    boolean tryRetire() {
        return this.used.compareAndSet(0, -1);
    }

    private boolean reservePages(int count) {
        for (; ; ) {
            int current = this.used.get();
            if (current < 0) {
                return false;
            }
            if (this.used.compareAndSet(current, current + count)) {
                return true;
            }
        }
    }

    /** The memory address used to mark memory blocks */
    public int getMemAddress() {
        return this.memAddress;
    }

    /** The capacity of this buffer, that is, the maximum number of bytes it can contain. */
    public int getCapacity() {
        return this.capacity;
    }

    /** Allocator page size */
    public int getPageSize() {
        return this.pageSize;
    }

    /** The total number of allocator pages */
    public int getPageCount() {
        return this.pageCount;
    }

    private PageChunk[] initPageChunks() {
        PageChunk[] heads = new PageChunk[this.height + 1];

        // Each level has its own list of equally sized, aligned candidate ranges.
        for (int level = 0; level <= this.height; level++) {
            int pages = this.pageCount / (int) Math.pow(2, level);
            PageChunk chunk = new PageChunk(this, 0, pages - 1);
            heads[level] = chunk;
            for (int index = 1; index < this.pageCount / pages; index++) {
                int from = chunk.getToPage() + 1;
                chunk.next = new PageChunk(this, from, from + pages - 1);
                chunk = chunk.next;
            }
        }

        return heads;
    }

    /** Requests memory allocation and returns null if allocation fails. */
    public PageChunkSplit requestPages(int capacity) {
        if (capacity > this.capacity) {
            throw new OutOfMemoryPoolException("OutOfMemoryPool " + capacity + " (expected: 0-" + this.capacity + ")");
        }

        if (this.used.get() < 0) {
            return null;
        }

        // Pick the level whose page range fits the requested power-of-two allocation.
        int fmtSize = tableSizeFor(capacity, this.capacity) / pageSize;
        int usingHeight = this.height - (fmtSize == 0 ? 0 : log2(fmtSize));

        return this.allocFree(this.chunksHeads[usingHeight]);
    }

    private PageChunkSplit allocFree(PageChunk head) {
        PageChunk look = head;
        while (look != null) {
            if (isFree(look)) {
                if (tryLock(look, true)) {
                    try {
                        // Re-check after lock acquisition to prevent TOCTOU race condition.
                        if (isFree(look)) {
                            if (!this.used(look)) {
                                return null;
                            }
                            return PageChunkSplit.newAllocation(this, look.getFromPage(), look.getToPage());
                        }
                    } finally {
                        this.unLock(look);
                    }
                }
            }
            look = look.next;
        }

        return null;
    }

    private boolean isFree(PageRange look) {
        int formByte = look.getFromPage() / 8;
        int formMask = look.getFromPage() % 8;
        int toByte = look.getToPage() / 8;
        int toMask = look.getToPage() % 8;

        if (formByte == toByte) {
            byte data = this.chunksMap[toByte];
            byte mask = checkMask(formMask, toMask);
            return data == (data & mask);
        } else {
            // reuse same mask formulas as used()/free() and check for zero
            byte mask1 = (byte) (0b11111111 >>> formMask);
            byte mask2 = useMask(0, toMask);

            for (int i = (formByte + 1); i < toByte; i++) {
                if (this.chunksMap[i] != 0) {
                    return false;
                }
            }

            return (this.chunksMap[formByte] & mask1) == 0 && (this.chunksMap[toByte] & mask2) == 0;
        }
    }

    private boolean used(PageRange look) {
        int formByte = look.getFromPage() / 8;
        int formMask = look.getFromPage() % 8;
        int toByte = look.getToPage() / 8;
        int toMask = look.getToPage() % 8;
        int pageCnt = look.getToPage() - look.getFromPage() + 1;
        if (!this.reservePages(pageCnt)) {
            return false;
        }

        if (formByte == toByte) {
            byte mask = useMask(formMask, toMask);
            this.chunksMap[toByte] = (byte) (this.chunksMap[toByte] | mask);
        } else {
            byte mask1 = (byte) (0b11111111 >>> formMask);
            byte mask2 = useMask(0, toMask);

            for (int i = (formByte + 1); i < toByte; i++) {
                this.chunksMap[i] = -1;
            }
            this.chunksMap[formByte] = (byte) (this.chunksMap[formByte] | mask1);
            this.chunksMap[toByte] = (byte) (this.chunksMap[toByte] | mask2);
        }

        this.notifyUsage();
        return true;
    }

    void free(PageRange chunk) {
        int formByte = chunk.getFromPage() / 8;
        int formMask = chunk.getFromPage() % 8;
        int toByte = chunk.getToPage() / 8;
        int toMask = chunk.getToPage() % 8;
        int pageCnt = chunk.getToPage() - chunk.getFromPage() + 1;

        try {
            tryLock(chunk, false);

            if (formByte == toByte) {
                byte mask = useMask(formMask, toMask);
                this.chunksMap[toByte] = (byte) (this.chunksMap[toByte] & ~mask);
            } else {
                byte mask1 = (byte) (0b11111111 >>> formMask);
                byte mask2 = useMask(0, toMask);

                for (int i = (formByte + 1); i < toByte; i++) {
                    this.chunksMap[i] = 0;
                }
                this.chunksMap[formByte] = (byte) (this.chunksMap[formByte] & ~mask1);
                this.chunksMap[toByte] = (byte) (this.chunksMap[toByte] & ~mask2);
            }

            this.updateUsage(-pageCnt);
        } finally {
            unLock(chunk);
        }
    }

    private boolean tryLock(PageRange look, boolean tryLock) {
        int formByte = look.getFromPage() / 8;
        int toByte = look.getToPage() / 8;

        boolean isFailed = false;
        int getLock = -1;

        for (int i = formByte; i <= toByte; i++) {
            boolean locked;
            if (tryLock) {
                locked = this.chunksLock[i].tryLock();
            } else {
                this.chunksLock[i].lock();
                locked = true;
            }

            if (locked) {
                getLock = i;
            } else {
                isFailed = true;
                break;
            }
        }

        if (isFailed) {
            for (int i = formByte; i <= getLock; i++) {
                this.chunksLock[i].unlock();
            }
            return false;
        } else {
            return true;
        }
    }

    private void unLock(PageRange look) {
        int formByte = look.getFromPage() / 8;
        int toByte = look.getToPage() / 8;

        for (int i = formByte; i <= toByte; i++) {
            this.chunksLock[i].unlock();
        }
    }

    @Override
    public String toString() {
        return "Chunks(" + Integer.toHexString(System.identityHashCode(this)) +//
                ", usage: " + this.getUsage() + "%" +//
                ", free:" + (this.pageCount - this.used.get()) +         //
                ", used:" + this.used.get() + "/" + this.pageCount + //
                ", pageSize:" + this.pageSize + ")";
    }
}
