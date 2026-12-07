/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;

/** Sparse receive pages for a STREAM. Each offset consumes credit and storage only once. */
final class QuicStreamReassembler {
    static final         int             PRIVATE_BUFFER_LIMIT  = 4 * 1024 * 1024;
    static final         int             CONNECTION_PAGE_LIMIT = 4096;
    private static final int             PAGE_SIZE             = 4096;
    private static final int             DELIVERY_SIZE         = 64 * 1024;
    private static final long            MAX_OFFSET            = (1L << 62) - 1;
    private final        Map<Long, Page> pages                 = new HashMap<>();
    private final        PageBudget      pageBudget;
    private              long            nextOffset;
    private              long            finalOffset           = -1;
    private              long            buffered;
    private              boolean         earlyFin;
    private              boolean         payloadDiscarded;
    private              boolean         closed;

    QuicStreamReassembler() {
        this(new PageBudget(CONNECTION_PAGE_LIMIT));
    }

    QuicStreamReassembler(PageBudget pageBudget) {
        this.pageBudget = pageBudget;
    }

    static final class PageBudget {
        private final int limit;
        private       int used;

        PageBudget(int limit) {
            this.limit = limit;
        }

        synchronized boolean reserve(int count) {
            if (count > this.limit - this.used) {
                return false;
            }
            this.used += count;
            return true;
        }

        synchronized void release(int count) {
            this.used -= count;
        }

        synchronized int used() {
            return this.used;
        }
    }

    private static final class Page {
        byte[] data;
        BitSet early;
        final BitSet present = new BitSet(PAGE_SIZE);

        Page(boolean retainPayload) {
            this.data = retainPayload ? new byte[PAGE_SIZE] : null;
        }
    }

    boolean addFragment(long offset, byte[] data, boolean fin) {
        return addFragment(offset, data, 0, data.length, fin, PRIVATE_BUFFER_LIMIT);
    }

    synchronized boolean addFragment(long offset, byte[] data, int start, int length, boolean fin, long budget) {
        return addFragment(offset, data, start, length, fin, budget, false);
    }

    synchronized boolean addFragment(long offset, byte[] data, int start, int length, boolean fin, long budget, boolean early) {
        if (this.closed) {
            return false;
        }

        if (offset < 0 || length < 0 || offset > MAX_OFFSET - length || start < 0 || start > data.length - length) {
            return false;
        }

        long end = offset + length;
        long begin = Math.max(offset, this.nextOffset);
        // Check exact overlap before changing any page when the whole fragment might not fit.
        if (end - begin > budget - this.buffered) {
            long available = budget - this.buffered;
            for (long pos = begin; pos < end; ) {
                int index = (int) (pos % PAGE_SIZE);
                int count = (int) Math.min(end - pos, PAGE_SIZE - index);
                Page page = this.pages.get(pos / PAGE_SIZE);
                available -= count;
                if (page != null) {
                    for (int bit = page.present.nextSetBit(index); bit >= 0 && bit < index + count; bit = page.present.nextSetBit(bit + 1)) {
                        available++;
                    }
                }

                if (available < 0) {
                    return false;
                }
                pos += count;
            }
        }

        int newPages = 0;
        for (long pos = begin; pos < end; ) {
            long pageNumber = pos / PAGE_SIZE;
            if (!this.pages.containsKey(pageNumber)) {
                newPages++;
            }
            pos = Math.min(end, (pageNumber + 1) * PAGE_SIZE);
        }

        if (!this.pageBudget.reserve(newPages)) {
            return false;
        }

        for (long pos = begin; pos < end; ) {
            int index = (int) (pos % PAGE_SIZE);
            int count = (int) Math.min(end - pos, PAGE_SIZE - index);
            Page page = this.pages.computeIfAbsent(pos / PAGE_SIZE, ignored -> new Page(!this.payloadDiscarded));
            int stop = index + count;
            for (int bit = page.present.nextClearBit(index); bit < stop; bit = page.present.nextClearBit(bit)) {
                int next = page.present.nextSetBit(bit);
                int until = next < 0 ? stop : Math.min(next, stop);
                if (!this.payloadDiscarded) {
                    System.arraycopy(data, start + (int) (pos - offset) + (bit - index), page.data, bit, until - bit);
                }

                if (early && !this.payloadDiscarded) {
                    if (page.early == null) {
                        page.early = new BitSet(PAGE_SIZE);
                    }
                    page.early.set(bit, until);
                }

                page.present.set(bit, until);
                this.buffered += until - bit;
                bit = until;
            }
            pos += count;
        }

        if (fin && this.finalOffset < 0) {
            this.earlyFin = early;
            this.finalOffset = end;
        }

        if (this.payloadDiscarded) {
            consumeDiscardedPrefix();
        }
        return true;
    }

    synchronized void discardPayload() {
        if (this.payloadDiscarded) {
            return;
        }

        this.payloadDiscarded = true;
        for (Page page : this.pages.values()) {
            page.data = null;
        }
        consumeDiscardedPrefix();
    }

    private void consumeDiscardedPrefix() {
        while (true) {
            long key = this.nextOffset / PAGE_SIZE;
            Page page = this.pages.get(key);
            int start = (int) (this.nextOffset % PAGE_SIZE);
            if (page == null || !page.present.get(start)) {
                return;
            }

            int end = Math.min(page.present.nextClearBit(start), PAGE_SIZE);
            consumePage(key, page, start, end - start);
        }
    }

    synchronized boolean nextIsEarly() {
        Page page = this.pages.get(this.nextOffset / PAGE_SIZE);
        return page != null && page.early != null && page.early.get((int) (this.nextOffset % PAGE_SIZE));
    }

    synchronized boolean finIsEarly() {
        return this.earlyFin;
    }

    synchronized byte[] readContiguous() {
        if (this.payloadDiscarded) {
            return null;
        }

        boolean early = nextIsEarly();
        int length = 0;
        while (length < DELIVERY_SIZE) {
            long pos = this.nextOffset + length;
            Page page = this.pages.get(pos / PAGE_SIZE);
            if (page == null) {
                break;
            }

            int index = (int) (pos % PAGE_SIZE);
            int end = Math.min(page.present.nextClearBit(index), PAGE_SIZE);
            if (page.early != null) {
                int change = early ? page.early.nextClearBit(index) : page.early.nextSetBit(index);
                if (change >= 0) {
                    end = Math.min(end, change);
                }
            } else if (early) {
                break;
            }

            length += Math.min(end - index, DELIVERY_SIZE - length);
            if (end < PAGE_SIZE) {
                break;
            }
        }

        if (length == 0) {
            return null;
        }

        byte[] result = new byte[length];
        int copied = 0;
        while (copied < length) {
            long key = this.nextOffset / PAGE_SIZE;
            int index = (int) (this.nextOffset % PAGE_SIZE);
            int count = Math.min(length - copied, PAGE_SIZE - index);
            Page page = this.pages.get(key);
            System.arraycopy(page.data, index, result, copied, count);
            consumePage(key, page, index, count);
            copied += count;
        }
        return result;
    }

    private void consumePage(long key, Page page, int start, int count) {
        page.present.clear(start, start + count);
        if (page.present.isEmpty()) {
            this.pages.remove(key);
            this.pageBudget.release(1);
        }

        this.nextOffset += count;
        this.buffered -= count;
    }

    synchronized boolean hasContiguous() {
        Page page = this.pages.get(this.nextOffset / PAGE_SIZE);
        return page != null && page.present.get((int) (this.nextOffset % PAGE_SIZE));
    }

    synchronized boolean hasAllBytes() {
        return this.finalOffset >= 0 && this.finalOffset - this.nextOffset == this.buffered;
    }

    synchronized boolean isComplete() {
        return this.nextOffset == this.finalOffset && this.buffered == 0;
    }

    synchronized void close() {
        this.closed = true;
        this.pageBudget.release(this.pages.size());
        this.pages.clear();
        this.buffered = 0;
    }
}
