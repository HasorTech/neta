/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3;

/**
 * 用于 HTTP/3 字段压缩的 QPACK 动态表，定义见 RFC 9204 第 3.2 节。
 * <p>
 * 与 HPACK 不同，QPACK 动态表使用绝对索引，并支持跨 stream 的乱序交付。
 * 编码端和解码端各自维护该表的一份副本：编码端通过 encoder stream 上的指令插入条目，解码端按相同顺序执行。
 * <p>
 * 条目按插入顺序排列，最新条目的绝对索引为 {@code insertCount() - 1}。
 * 最旧的条目先被驱逐，被驱逐条目的绝对索引小于 {@code droppedCount()}。
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 * @see QpackEncoder
 * @see QpackDecoder
 */
public final class QpackDynamicTable {
    /** RFC 9204 第 3.2.1 节规定的每个条目的固定大小开销。 */
    public static final int ENTRY_OVERHEAD = 32;

    private       QpackHeaderField[] entries = new QpackHeaderField[16];
    private       int                head;      // entries 中最旧条目的下标
    private       int                count;
    private       int                size;      // 当前所有条目的大小之和
    private       int                capacity;  // 当前容量
    private final int                maxCapacity;
    private       long               insertCount;
    private       long               droppedCount;

    /**
     * 创建一个新的 QPACK 动态表。
     * @param maxCapacity 允许的最大容量，也就是对端通过 SETTINGS_QPACK_MAX_TABLE_CAPACITY 通告的上限
     */
    public QpackDynamicTable(int maxCapacity) {
        if (maxCapacity < 0) {
            throw new IllegalArgumentException("QPACK max table capacity must be non-negative: " + maxCapacity);
        }
        this.maxCapacity = maxCapacity;
    }

    /**
     * 返回动态表中的条目数量。
     */
    public int length() {
        return this.count;
    }

    /**
     * 返回当前所有条目占总大小。
     */
    public int currentSize() {
        return this.size;
    }

    /**
     * 返回当前容量。
     */
    public int maxSize() {
        return this.capacity;
    }

    /**
     * 返回对端允许的最大容量。
     */
    public int maxCapacity() {
        return this.maxCapacity;
    }

    /**
     * 返回历史累计插入条目数，也就是下一个插入条目的绝对索引。
     */
    public long insertCount() {
        return this.insertCount;
    }

    /**
     * 返回历史累计驱逐条目数，绝对索引小于该值的条目已不可用。
     */
    public long droppedCount() {
        return this.droppedCount;
    }

    /**
     * 返回表在最大容量下可容纳的最多条目数，RFC 9204 第 4.5.1.1 节用它编码 Required Insert Count。
     * 最小的条目只有 32 字节的固定开销。
     */
    public long maxEntries() {
        return (long) this.maxCapacity / ENTRY_OVERHEAD;
    }

    /**
     * 计算一个字段行插入表后占用的大小。
     * @param name 字段名称
     * @param value 字段值
     * @return 条目大小
     */
    public static int entrySize(String name, String value) {
        return QpackHeaderField.octetLength(name) + QpackHeaderField.octetLength(value) + ENTRY_OVERHEAD;
    }

    /**
     * 按绝对索引获取条目。
     * @param absoluteIndex 绝对索引，第一个插入的条目为 0
     * @return 字段行；条目尚未插入或已被驱逐时返回 {@code null}
     */
    public QpackHeaderField get(long absoluteIndex) {
        long relative = absoluteIndex - this.droppedCount;
        if (relative < 0 || relative >= this.count) {
            return null;
        }
        return this.entries[(this.head + (int) relative) % this.entries.length];
    }

    /**
     * 按相对索引获取条目，相对索引用于 encoder stream 上的指令：0 表示最新插入的条目。
     * @param relativeIndex 相对索引
     * @return 字段行；索引超出表范围时返回 {@code null}
     */
    public QpackHeaderField getRelative(long relativeIndex) {
        return relativeIndex < 0 ? null : this.get(this.insertCount - relativeIndex - 1);
    }

    /**
     * 在表尾插入一个新条目，必要时驱逐最旧的条目。
     * <p>解码端执行插入指令时直接调用本方法。编码端只能驱逐 {@code evict()} 允许驱逐的条目，
     * 因此必须先自行驱逐，再调用本方法。
     * @param field 要插入的字段行
     * @return 新条目的绝对索引
     * @throws IllegalArgumentException 条目大于当前容量
     */
    public long add(QpackHeaderField field) {
        if (field.size() > this.capacity) {
            throw new IllegalArgumentException("QPACK entry is larger than the dynamic table capacity: " + field.size() + " > " + this.capacity);
        }
        while (this.count > 0 && this.size + field.size() > this.capacity) {
            this.evict();
        }
        if (this.count == this.entries.length) {
            this.grow();
        }
        this.entries[(this.head + this.count) % this.entries.length] = field;
        this.count++;
        this.size += field.size();
        return this.insertCount++;
    }

    /**
     * 在表尾插入一个新条目，等价于 {@code add(new QpackHeaderField(name, value))}。
     * @param name 字段名称
     * @param value 字段值
     * @return 新条目的绝对索引
     */
    public long insert(String name, String value) {
        return this.add(new QpackHeaderField(name, value));
    }

    /**
     * 设置表容量并按需驱逐最旧的条目，见 RFC 9204 第 3.2.2 节。
     * @param capacity 新容量，不能超过最大容量
     */
    public void setCapacity(int capacity) {
        if (capacity < 0 || capacity > this.maxCapacity) {
            throw new IllegalArgumentException("QPACK table capacity is outside 0.." + this.maxCapacity + ": " + capacity);
        }
        this.capacity = capacity;
        while (this.count > 0 && this.size > this.capacity) {
            this.evict();
        }
    }

    /**
     * 驱逐最旧的条目。
     * @return 被驱逐的条目；表为空时返回 {@code null}
     */
    public QpackHeaderField evict() {
        if (this.count == 0) {
            return null;
        }
        QpackHeaderField evicted = this.entries[this.head];
        this.entries[this.head] = null;
        this.head = (this.head + 1) % this.entries.length;
        this.count--;
        this.size -= evicted.size();
        this.droppedCount++;
        return evicted;
    }

    /** 清空表中的所有条目，插入计数归零。 */
    public void clear() {
        this.entries = new QpackHeaderField[16];
        this.head = 0;
        this.count = 0;
        this.size = 0;
        this.insertCount = 0;
        this.droppedCount = 0;
    }

    private void grow() {
        QpackHeaderField[] grown = new QpackHeaderField[this.entries.length * 2];
        for (int i = 0; i < this.count; i++) {
            grown[i] = this.entries[(this.head + i) % this.entries.length];
        }
        this.entries = grown;
        this.head = 0;
    }

    @Override
    public String toString() {
        return "QpackDynamicTable{entries=" + this.count + ", size=" + this.size + ", capacity=" + this.capacity + ", inserts=" + this.insertCount + '}';
    }
}
