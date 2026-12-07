/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.bytebuf;
import java.nio.ByteBuffer;
import java.nio.ReadOnlyBufferException;
import net.hasor.cobble.ref.RecycleObjectPool;

/**
 * {@link Buffer} implementation backed by a {@link PageChunkSplit} allocated
 * from a {@link PageChunkPool}.
 * <p>A {@code BufferTarget} represents a window over pooled memory whose byte
 * range is determined by the split's page range and the allocator page size.
 * It is the primary storage object used by {@link PooledByteBuf}.
 * <p>Calling {@link #free()} releases this view. Once the underlying
 * {@link PageChunkSplit} reference count reaches zero, the pages become
 * available for reuse and the split descriptor itself can be recycled.
 * <p>The same storage can be exposed through shared views such as a read-only
 * variant or the head fragment returned by {@link #split(int)}.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2022-11-01
 * @see BufferWrap
 * @see PageChunkSplit
 * @see PooledByteBuf
 */
class BufferTarget implements Buffer {
    private static final RecycleObjectPool<BufferTarget> RECYCLER = new RecycleObjectPool<>(//
            BufferTarget::new, BufferTarget::resetState, BufferTarget::onRecycle);
    private              Buffer                          memory;
    private              PageChunkSplit                  pages;

    private boolean readOnly;
    private int     offset;
    private int     capacity;

    private BufferTarget() {
    }

    private void resetState() {
        this.memory = null;
        this.pages = null;
        this.readOnly = false;
        this.offset = 0;
        this.capacity = 0;
    }

    private void onRecycle() {
        if (this.pages != null) {
            this.pages.free();
        }
        this.resetState();
    }

    static BufferTarget forPages(PageChunkSplit pages, Buffer memory) {
        return newView(pages, memory, pages.getPageSize() * pages.getFromPage(), pages.capacity());
    }

    private static BufferTarget newView(PageChunkSplit pages, Buffer memory, int offset, int capacity) {
        BufferTarget view = RECYCLER.get();
        view.memory = memory;
        view.pages = pages;
        view.readOnly = false;
        view.offset = offset;
        view.capacity = capacity;
        return view;
    }

    @Override
    public int capacity() {
        return this.capacity;
    }

    @Override
    public ByteBuffer getTarget() {
        if (!this.pages.isAvailable()) {
            throw new IllegalStateException("buffer is not Available.");
        }
        return this.memory.getTarget();
    }

    @Override
    public int getOffset() {
        return this.offset;
    }

    @Override
    public void free() {
        RECYCLER.recycle(this);
    }

    @Override
    public boolean isDirect() {
        return this.memory.isDirect();
    }

    @Override
    public boolean isAvailable() {
        return this.pages.isAvailable();
    }

    /** The pageSize of this buffer. */
    public int getPageSize() {
        return this.pages.getPageSize();
    }

    /** Queries if this buffer is read-only or not. */
    public boolean readOnly() {
        return this.readOnly;
    }

    /** Makes this buffer read-only. */
    public BufferTarget makeReadOnly() {
        if (!this.pages.isAvailable()) {
            throw new IllegalStateException("buffer is not Available.");
        }

        this.readOnly = true;
        return this;
    }

    /**
     * Splits the buffer into two, at the given splitOffset.
     * <pre>
     * Effectively, the following transformation takes place:
     *          This buffer:
     *           +--------------------------------+
     *          0|               |splitOffset     |cap
     *           +---------------+----------------+
     *          /               / \               \
     *         /               /   \               \
     *        /               /     \               \
     *       /               /       \               \
     *      /               /         \               \
     *     +---------------+           +---------------+
     *     |               |cap        |               |cap
     *     +---------------+           +---------------+
     *     Returned buffer.            This buffer.
     * </pre>
     */
    public BufferTarget split(int splitOffset) {
        if (this.capacity <= 1) {
            throw new IllegalStateException("Buffer only 1 byte and cannot be split.");
        }
        if (splitOffset >= this.capacity) {
            throw new IndexOutOfBoundsException("splitOffset out of range.");
        }

        checkOffset(splitOffset, 1, true);

        int newOffset = this.offset + splitOffset;
        int newCapacity = splitOffset + 1;

        // Page-aligned heads can return their pages independently of the tail.
        PageChunkSplit headPages = null;
        int absoluteSplitEnd = newOffset + 1;
        int pageSize = this.pages.getPageSize();
        if (absoluteSplitEnd % pageSize == 0) {
            int pagesForHead = (absoluteSplitEnd / pageSize) - this.pages.getFromPage();
            headPages = this.pages.split(pagesForHead);
        }

        if (headPages == null) {
            // A split within a page keeps a shared claim on the original page range.
            headPages = this.pages.duplicate();
        }

        BufferTarget splitBuffer = newView(headPages, this.memory, this.offset, newCapacity);
        this.offset = newOffset + 1;
        this.capacity = this.capacity - newCapacity;

        return splitBuffer;
    }

    private void checkOffset(int index, int len, boolean isWrite) {
        if (!this.pages.isAvailable()) {
            throw new IllegalStateException("buffer is not Available.");
        }
        if (isWrite && this.readOnly()) {
            throw new ReadOnlyBufferException();
        }
        if (index >= this.capacity) {
            throw new IndexOutOfBoundsException("Buffer index out of range, expect 0 ~ " + (this.capacity - 1) + ", encounter " + index);
        }
        if ((index + len) > this.capacity) {
            int allowLen = this.capacity - index;
            throw new IndexOutOfBoundsException("Buffer length out of range, expect 0 ~ " + allowLen + ", encounter " + len);
        }
    }

    @Override
    public byte get(int index) {
        checkOffset(index, 1, false);
        return this.memory.get(this.offset + index);
    }

    @Override
    public void put(int index, byte b) {
        checkOffset(index, 1, true);
        this.memory.put(this.offset + index, b);
    }

    @Override
    public void get(int index, byte[] dst, int dstOffset, int dstLen) {
        checkOffset(index, dstLen, false);
        this.memory.get(this.offset + index, dst, dstOffset, dstLen);
    }

    @Override
    public void put(int index, byte[] src, int dstOffset, int srcLen) {
        checkOffset(index, srcLen, true);
        this.memory.put(this.offset + index, src, dstOffset, srcLen);
    }

    @Override
    public void get(int index, ByteBuffer dst, int dstLen) {
        checkOffset(index, dstLen, false);
        this.memory.get(this.offset + index, dst, dstLen);
    }

    @Override
    public void get(int index, ByteBuffer dst, int dstOffset, int dstLen) {
        checkOffset(index, dstLen, false);
        this.memory.get(this.offset + index, dst, dstOffset, dstLen);
    }

    @Override
    public void put(int index, ByteBuffer src, int srcLen) {
        checkOffset(index, srcLen, true);
        this.memory.put(this.offset + index, src, srcLen);
    }

    @Override
    public void put(int index, ByteBuffer src, int srcOffset, int srcLen) {
        checkOffset(index, srcLen, true);
        this.memory.put(this.offset + index, src, srcOffset, srcLen);
    }
}
