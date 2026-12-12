/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3;
import java.util.*;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpHeaders;

/**
 * HTTP/3 字段压缩所使用的 QPACK 编码器，定义见 RFC 9204。
 * <p>
 * QPACK 专门适配 HTTP/3 在 QUIC 之上的乱序交付模型。与 HPACK 不同，QPACK 通过独立的 encoder stream
 * 和 decoder stream 同步动态表，字段区段本身不修改动态表，因此不会引起队头阻塞。
 * <p>
 * 编码器维护一份与对端解码器保持一致的动态表，并遵守 RFC 9204 对编码端的三条约束：
 * <ul>
 * <li>表容量不超过对端通告的 SETTINGS_QPACK_MAX_TABLE_CAPACITY，首次使用前先发送
 *     Set Dynamic Table Capacity。对端容量为零时不发送任何 encoder stream 指令。</li>
 * <li>一个条目只有在它的插入已被对端确认、并且没有被未确认的字段区段引用时才可以被驱逐。</li>
 * <li>可能让对端阻塞的 stream 数量不超过对端通告的 SETTINGS_QPACK_BLOCKED_STREAMS。
 *     引用对端尚未确认的条目有阻塞风险，额度用尽时只引用已确认的条目，否则退回字面量。</li>
 * </ul>
 * <p>
 * 编码器产生的 encoder stream 指令通过 {@link #takeInstructions} 取出；
 * 对端 decoder stream 上的 Section Acknowledgment、Stream Cancellation 和 Insert Count Increment
 * 通过 {@link #receiveDecoderStream} 交给编码器。
 * <p>
 * 同一连接的各个 stream 由不同线程驱动，因此所有方法都是同步的。
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 * @see QpackDecoder
 * @see QpackDynamicTable
 * @see QpackStaticTable
 */
public final class QpackEncoder {
    /** 一个已经发出、尚未被对端确认的字段区段。 */
    private record PendingSection(long requiredInsertCount, long[] references) {
    }

    /** decoder stream 上一条指令最长不超过一个 62 位前缀整数。 */
    private static final int MAX_DECODER_BUFFER   = 16;
    /** 未确认字段区段数量的上限，超过之后不再引用动态表，防止不发送确认的对端耗尽内存。 */
    private static final int MAX_PENDING_SECTIONS = 4096;

    private       QpackDynamicTable table;
    private final boolean           useHuffman;
    private final QpackWriter       instructions = new QpackWriter();
    private final QpackWriter       lines        = new QpackWriter();
    private final QpackWriter       head         = new QpackWriter();
    private final QpackReader       reader       = new QpackReader();

    private int  maxCapacity;            // 对端通告的 SETTINGS_QPACK_MAX_TABLE_CAPACITY
    private int  blockedStreamsLimit;    // 对端通告的 SETTINGS_QPACK_BLOCKED_STREAMS
    private int  announcedCapacity        = -1; // 最近一次 Set Dynamic Table Capacity 的值，-1 表示尚未发送
    private int  pendingCapacityReduction = -1;
    private long knownReceivedCount;     // RFC 9204 Section 2.1.4
    private int  blockingCount;          // Required Insert Count 超过 Known Received Count 的未确认字段区段数
    private int  pendingCount;

    /** 按 stream 排列的未确认字段区段，Section Acknowledgment 依次确认最早的一个。 */
    private final Map<Long, ArrayDeque<PendingSection>> pending          = new HashMap<>();
    private final TreeMap<Long, Integer>                blockingSections = new TreeMap<>();
    /** 动态表条目的绝对索引到引用它的未确认字段区段数。 */
    private final Map<Long, Integer>                    references       = new HashMap<>();
    private final Map<QpackHeaderField, Long>           newestField      = new HashMap<>();
    private final Map<String, Long>                     newestName       = new HashMap<>();

    // decoder stream 没有帧边界，一条指令可能分多次到达，这里保留尚未完整的尾部。
    private byte[] decoderBuffer = new byte[64];
    private int    decoderLength;

    // 每次编码复用的计划数组。
    private String[]  planNames;
    private String[]  planValues;
    private boolean[] planSensitive;
    private long[]    planMatched;
    private long[]    planInserted;
    private long[]    planReferences;
    private int       planSize;

    /**
     * 创建一个新的 QPACK 编码器。
     * @param maxTableSize 对端允许的动态表最大容量，连接模式下以 {@link #configure} 收到的 SETTINGS 为准
     * @param useHuffman 是否对字符串字面量使用 Huffman 编码
     */
    public QpackEncoder(int maxTableSize, boolean useHuffman) {
        if (maxTableSize < 0) {
            throw new IllegalArgumentException("QPACK table capacity must be non-negative: " + maxTableSize);
        }
        this.maxCapacity = maxTableSize;
        this.table = new QpackDynamicTable(maxTableSize);
        this.useHuffman = useHuffman;
    }

    /**
     * 使用默认参数创建一个新的 QPACK 编码器。
     */
    public QpackEncoder() {
        this((int) Http3Settings.DEFAULT_LOCAL_QPACK_MAX_TABLE_CAPACITY, false);
    }

    /**
     * 返回当前编码器使用的动态表。
     */
    public QpackDynamicTable dynamicTable() {
        return this.table;
    }

    /**
     * 返回是否对字符串字面量使用 Huffman 编码。
     */
    public boolean useHuffman() {
        return this.useHuffman;
    }

    /**
     * 设置对端通过 SETTINGS 通告的动态表上限和允许的阻塞 stream 数量。
     * <p>
     * HTTP/3 的 SETTINGS 在连接建立后只到达一次，在此之前对端的容量按默认值 0 处理。
     * @param maxTableCapacity 对端的 SETTINGS_QPACK_MAX_TABLE_CAPACITY
     * @param blockedStreams 对端的 SETTINGS_QPACK_BLOCKED_STREAMS
     */
    public synchronized void configure(int maxTableCapacity, int blockedStreams) {
        this.blockedStreamsLimit = Math.max(0, blockedStreams);
        int capacity = Math.max(0, maxTableCapacity);
        if (capacity > this.table.maxCapacity()) {
            this.replaceTable(capacity);
        }
        this.maxCapacity = capacity;
        if (this.announcedCapacity >= 0 && capacity < this.announcedCapacity) {
            // A reduced capacity must not evict entries that a field section still references.
            this.reduceCapacity(capacity);
        }
    }

    private void replaceTable(int maxCapacity) {
        QpackDynamicTable old = this.table;
        QpackDynamicTable grown = new QpackDynamicTable(maxCapacity);
        grown.setCapacity(old.maxSize());
        for (long absolute = old.droppedCount(); absolute < old.insertCount(); absolute++) {
            grown.add(old.get(absolute));
        }
        this.table = grown;
    }

    /**
     * 使用静态表和字面量编码一组 HTTP 字段，不使用动态表。
     * <p>
     * 该方法不产生 encoder stream 指令，适合脱离连接单独使用编码器。
     * @param headers 待编码的 HTTP 字段，字段名称会被转换为小写
     * @return QPACK 编码后的字段区段
     */
    public synchronized byte[] encode(HttpHeaders headers) {
        this.collect(headers, true);
        QpackWriter lines = this.lines;
        lines.reset();
        for (int i = 0; i < this.planSize; i++) {
            this.writeFieldLine(lines, i, 0, 0);
        }
        // Required Insert Count = 0, Delta Base = 0.
        return this.assemble(0, 0);
    }

    /**
     * 为一个 stream 编码字段区段，按对端的 SETTINGS 使用动态表和 Huffman 编码。
     * <p>
     * 字段区段引用的动态表条目会记入该 stream 的待确认列表，直到对端发送
     * Section Acknowledgment 或 Stream Cancellation。
     * @param streamId 携带该字段区段的 QUIC stream ID
     * @param headers 待编码的 HTTP 字段，字段名称必须已经转换为小写
     * @return QPACK 编码后的字段区段
     */
    public synchronized byte[] encodeSection(long streamId, HttpHeaders headers) {
        this.collect(headers, false);

        // A fresh entry can never have been acknowledged by the peer, so inserting is only worthwhile
        // when this field section is allowed to risk blocking the peer.
        boolean riskBlocking = this.maxCapacity > 0 && this.blockingCount < this.blockedStreamsLimit//
                && this.pendingCapacityReduction < 0 && this.pendingCount < MAX_PENDING_SECTIONS;
        if (riskBlocking) {
            this.announceCapacity();
            for (int i = 0; i < this.planSize; i++) {
                this.planInserted[i] = this.planSensitive[i] ? -1 : this.planInsertion(i);
            }
        }

        // Entries the peer has not acknowledged are only referenced when blocking it is acceptable.
        long base = this.table.insertCount();
        long referenceLimit = riskBlocking ? base : Math.min(base, this.knownReceivedCount);
        long[] references = this.planReferences;
        int referenceCount = 0;
        QpackWriter lines = this.lines;
        lines.reset();
        for (int i = 0; i < this.planSize; i++) {
            long referenced = this.writeFieldLine(lines, i, base, referenceLimit);
            if (referenced >= 0) {
                references[referenceCount++] = referenced;
            }
        }

        long requiredInsertCount = 0;
        if (referenceCount > 0) {
            long[] sent = Arrays.copyOf(references, referenceCount);
            for (long reference : sent) {
                this.references.merge(reference, 1, Integer::sum);
                requiredInsertCount = Math.max(requiredInsertCount, reference + 1);
            }
            this.pending.computeIfAbsent(streamId, ignored -> new ArrayDeque<>()).add(new PendingSection(requiredInsertCount, sent));
            this.pendingCount++;
            if (requiredInsertCount > this.knownReceivedCount) {
                this.blockingCount++;
                this.blockingSections.merge(requiredInsertCount, 1, Integer::sum);
            }
        }
        return this.assemble(this.encodeRequiredInsertCount(requiredInsertCount), requiredInsertCount == 0 ? 0 : base - requiredInsertCount);
    }

    private void collect(HttpHeaders headers, boolean lowerCase) {
        int count = headers.headerSize();
        if (this.planNames == null || this.planNames.length < count) {
            int capacity = Math.max(16, count);
            this.planNames = new String[capacity];
            this.planValues = new String[capacity];
            this.planSensitive = new boolean[capacity];
            this.planMatched = new long[capacity];
            this.planInserted = new long[capacity];
            this.planReferences = new long[capacity];
        }
        this.planSize = 0;
        headers.forEachHeader((name, value, sensitive) -> {
            int index = this.planSize++;
            this.planNames[index] = lowerCase ? StringUtils.lowerCase(name, Locale.ROOT) : name;
            this.planValues[index] = value;
            this.planSensitive[index] = sensitive;
            this.planMatched[index] = -1;
            this.planInserted[index] = -1;
        });
    }

    /**
     * 为一个字段寻找可以复用的动态表条目，没有时在容量允许的范围内插入一个新条目。
     * @return 复用的条目或新插入条目的绝对索引；只能使用字面量时返回 -1
     */
    private long planInsertion(int index) {
        String name = this.planNames[index];
        String value = this.planValues[index];
        long matched = this.lookupField(name, value, this.table.insertCount());
        if (matched >= 0 || QpackStaticTable.findIndex(name, value) >= 0) {
            this.planMatched[index] = matched;
            return -1;
        }
        int size = QpackDynamicTable.entrySize(name, value);
        return size <= this.table.maxSize() && this.makeRoom(size) ? this.insert(name, value, size) : -1;
    }

    /**
     * 写入一个字段行。
     * @param base 字段区段的 Base
     * @param referenceLimit 可以引用的动态表条目的绝对索引上限
     * @return 引用的动态表条目的绝对索引；没有引用动态表时返回 -1
     */
    private long writeFieldLine(QpackWriter out, int index, long base, long referenceLimit) {
        String name = this.planNames[index];
        String value = this.planValues[index];
        boolean neverIndex = this.planSensitive[index];
        if (!neverIndex) {
            int staticIndex = QpackStaticTable.findIndex(name, value);
            if (staticIndex >= 0) {
                // 1 1 index(6+): Indexed Field Line, static table.
                out.writePrefixed(6, staticIndex, 0xC0);
                return -1;
            }
            long indexed = this.planInserted[index] >= 0 ? this.planInserted[index] : this.planMatched[index];
            // A match planned before the insertions may have been evicted by one of them.
            if (indexed < 0 || indexed < this.table.droppedCount()) {
                indexed = this.lookupField(name, value, referenceLimit);
            }
            if (indexed >= 0 && indexed < referenceLimit) {
                // 1 0 index(6+): Indexed Field Line, dynamic table.
                out.writePrefixed(6, base - indexed - 1, 0x80);
                return indexed;
            }
        }

        long nameReference = neverIndex ? -1 : this.lookupName(name);
        if (nameReference >= 0 && nameReference < this.table.droppedCount()) {
            nameReference = -1;
        }
        if (nameReference >= 0 && nameReference < referenceLimit) {
            // 01 N 0 name_index(4+): Literal Field Line with Name Reference, dynamic table.
            out.writePrefixed(4, base - nameReference - 1, neverIndex ? 0x60 : 0x40);
        } else {
            nameReference = -1;
            int staticName = QpackStaticTable.findNameIndex(name);
            if (staticName >= 0) {
                // 01 N 1 name_index(4+): Literal Field Line with Name Reference, static table.
                out.writePrefixed(4, staticName, neverIndex ? 0x70 : 0x50);
            } else {
                // 001 N H name_length(3+): Literal Field Line with Literal Name.
                this.writeName(out, name, 3, neverIndex ? 0x30 : 0x20, 0x08);
            }
        }
        this.writeString(out, value);
        return nameReference;
    }

    /** 查找名称和值都相同的最新条目，条目必须能被引用。 */
    private long lookupField(String name, String value, long referenceLimit) {
        Long matched = this.newestField.get(new QpackHeaderField(name, value));
        return matched != null && matched < referenceLimit ? matched : -1;
    }

    /** 查找名称相同的最新条目。 */
    private long lookupName(String name) {
        Long matched = this.newestName.get(name);
        return matched != null ? matched : -1;
    }

    /**
     * 把一个新的字段行插入动态表，并产生对应的 encoder stream 指令。
     * 调用方必须先通过 {@link #makeRoom} 确认有足够的空间。
     * @return 新条目的绝对索引
     */
    private long insert(String name, String value, int size) {
        int staticName = QpackStaticTable.findNameIndex(name);
        if (staticName >= 0) {
            // 1 1 name_index(6+): Insert with Name Reference, static table.
            this.instructions.writePrefixed(6, staticName, 0xC0);
        } else {
            long nameReference = this.lookupName(name);
            if (nameReference >= this.table.droppedCount()) {
                // 1 0 name_index(6+): Insert with Name Reference, dynamic table.
                this.instructions.writePrefixed(6, this.table.insertCount() - nameReference - 1, 0x80);
            } else {
                // 01 H name_length(5+): Insert with Literal Name.
                this.writeName(this.instructions, name, 5, 0x40, 0x20);
            }
        }
        this.writeString(this.instructions, value);

        // References on the encoder stream never preclude eviction: the decoder processes the
        // instruction above before the one that evicts the entry.
        while (this.table.currentSize() + size > this.table.maxSize()) {
            long oldest = this.table.droppedCount();
            if (oldest >= this.knownReceivedCount || this.references.containsKey(oldest)) {
                throw new IllegalStateException("QPACK encoder would evict an entry that is not evictable: " + oldest);
            }
            this.forget(this.table.evict(), oldest);
        }
        QpackHeaderField field = new QpackHeaderField(name, value);
        long absolute = this.table.add(field);
        this.newestField.put(field, absolute);
        this.newestName.put(name, absolute);
        return absolute;
    }

    /** 判断驱逐可以被驱逐的条目之后，表能否容纳给定大小的新条目。 */
    private boolean makeRoom(int size) {
        int free = this.table.maxSize() - this.table.currentSize();
        if (free >= size) {
            return true;
        }
        long acknowledged = Math.min(this.knownReceivedCount, this.table.insertCount());
        for (long absolute = this.table.droppedCount(); absolute < acknowledged && free < size; absolute++) {
            // Entries are evicted oldest first, so a pinned entry also keeps every newer entry.
            if (this.references.containsKey(absolute)) {
                break;
            }
            free += this.table.get(absolute).size();
        }
        return free >= size;
    }

    private void forget(QpackHeaderField evicted, long absolute) {
        // An older duplicate then no longer has a lookup index and is encoded as a literal.
        this.newestField.remove(evicted, absolute);
        this.newestName.remove(evicted.name(), absolute);
    }

    private void announceCapacity() {
        if (this.announcedCapacity != this.maxCapacity) {
            // 001 capacity(5+): Set Dynamic Table Capacity.
            this.instructions.writePrefixed(5, this.maxCapacity, 0x20);
            this.announcedCapacity = this.maxCapacity;
        }
        if (this.table.maxSize() != this.maxCapacity) {
            // Growing the capacity never evicts; reductions go through reduceCapacity.
            this.table.setCapacity(this.maxCapacity);
        }
    }

    /** 缩小表容量，仍然被引用的条目要先等对端确认，确认到达之前暂缓缩小。 */
    private void reduceCapacity(int capacity) {
        long acknowledged = Math.min(this.knownReceivedCount, this.table.insertCount());
        for (long absolute = this.table.droppedCount(); this.table.currentSize() > capacity; absolute++) {
            if (absolute >= acknowledged || this.references.containsKey(absolute)) {
                this.pendingCapacityReduction = capacity;
                return;
            }
            this.forget(this.table.evict(), absolute);
        }
        this.instructions.writePrefixed(5, capacity, 0x20);
        this.announcedCapacity = capacity;
        this.table.setCapacity(capacity);
        this.pendingCapacityReduction = -1;
    }

    private long encodeRequiredInsertCount(long requiredInsertCount) {
        if (requiredInsertCount == 0) {
            return 0;
        }
        long maxEntries = this.table.maxEntries();
        return maxEntries <= 0 ? 0 : requiredInsertCount % (2 * maxEntries) + 1;
    }

    /** 拼接字段区段前缀和已经写入 {@link #lines} 的字段行。 */
    private byte[] assemble(long encodedInsertCount, long deltaBase) {
        QpackWriter head = this.head;
        head.reset();
        head.writePrefixed(8, encodedInsertCount);
        // The Base is never below the Required Insert Count in this encoder, so the Sign bit is 0.
        head.writePrefixed(7, deltaBase);

        byte[] body = this.lines.take();
        byte[] section = new byte[head.length() + body.length];
        head.copyTo(section, 0);
        System.arraycopy(body, 0, section, head.length(), body.length);
        return section;
    }

    /**
     * 写入一个带 N 位前缀长度的字符串字面量。
     * @param prefixBits 首字节中留给长度的位数
     * @param flags 首字节高位的表示类型和 N 位
     * @param huffmanBit 首字节中的 Huffman 标志位
     */
    private void writeName(QpackWriter out, String text, int prefixBits, int flags, int huffmanBit) {
        byte[] raw = QpackHeaderField.octets(text);
        int huffman = this.useHuffman ? QpackHuffman.encodedLength(raw, 0, raw.length) : raw.length;
        if (raw.length > 0 && huffman < raw.length) {
            out.writePrefixed(prefixBits, huffman, flags | huffmanBit);
            out.write(QpackHuffman.encode(raw, 0, raw.length), 0, huffman);
        } else {
            out.writePrefixed(prefixBits, raw.length, flags);
            out.write(raw, 0, raw.length);
        }
    }

    /** 写入一个 8 位前缀长度的字符串字面量，Huffman 标志是首字节的最高位。 */
    private void writeString(QpackWriter out, String text) {
        this.writeName(out, text, 7, 0, 0x80);
    }

    /**
     * 取出尚未发送的 encoder stream 指令并清空。
     * @return 指令字节；没有待发送的指令时返回 {@code null}
     */
    public synchronized byte[] takeInstructions() {
        return this.instructions.length() == 0 ? null : this.instructions.take();
    }

    /**
     * 处理对端 decoder stream 上收到的一段数据，执行其中完整的指令。
     * <p>
     * 指令没有帧边界，不完整的尾部会保留到下一次调用。
     * @param data decoder stream 上的字节
     * @param offset 起始偏移
     * @param length 字节长度
     * @throws QpackDecoderStreamException 指令无效
     */
    public synchronized void receiveDecoderStream(byte[] data, int offset, int length) {
        Objects.checkFromIndexSize(offset, length, data.length);
        if (length == 0) {
            return;
        }
        if (this.decoderLength + length > this.decoderBuffer.length) {
            byte[] grown = new byte[Math.max(this.decoderBuffer.length * 2, this.decoderLength + length)];
            System.arraycopy(this.decoderBuffer, 0, grown, 0, this.decoderLength);
            this.decoderBuffer = grown;
        }
        System.arraycopy(data, offset, this.decoderBuffer, this.decoderLength, length);
        this.decoderLength += length;

        QpackReader reader = this.reader;
        reader.setIncremental(true);
        reader.setMaxLength(Integer.MAX_VALUE);
        int consumed = 0;
        try {
            while (consumed < this.decoderLength) {
                reader.reset(this.decoderBuffer, consumed, this.decoderLength);
                try {
                    this.decodeDecoderInstruction(reader);
                } catch (QpackReader.Truncated pending) {
                    break;
                }
                consumed = reader.position();
            }
        } catch (RuntimeException failure) {
            // The connection has failed; nothing of the partial stream is worth keeping.
            this.decoderLength = 0;
            throw failure;
        }

        if (consumed > 0) {
            this.decoderLength -= consumed;
            System.arraycopy(this.decoderBuffer, consumed, this.decoderBuffer, 0, this.decoderLength);
        }
        if (this.decoderLength > MAX_DECODER_BUFFER) {
            throw new QpackDecoderStreamException("QPACK: decoder stream instruction is too long");
        }
    }

    private void decodeDecoderInstruction(QpackReader reader) {
        int first = reader.peek();
        if ((first & 0x80) != 0) {
            // 1 stream_id(7+): Section Acknowledgment
            long streamId = reader.readPrefixed(7);
            ArrayDeque<PendingSection> sections = this.pending.get(streamId);
            if (sections == null || sections.isEmpty()) {
                throw new QpackDecoderStreamException("QPACK: Section Acknowledgment for a stream without unacknowledged field sections: " + streamId);
            }
            // Each acknowledgment covers the earliest unacknowledged field section on the stream.
            PendingSection section = sections.poll();
            if (sections.isEmpty()) {
                this.pending.remove(streamId);
            }
            this.retire(section);
            // The acknowledgment implies receipt of every insertion the field section depends on.
            if (section.requiredInsertCount > this.knownReceivedCount) {
                this.knownReceivedCount = section.requiredInsertCount;
                this.unblock();
            }
        } else if ((first & 0xC0) == 0x40) {
            // 01 stream_id(6+): Stream Cancellation
            ArrayDeque<PendingSection> sections = this.pending.remove(reader.readPrefixed(6));
            if (sections != null) {
                // A stream that never referenced the dynamic table needs no cancellation.
                while (!sections.isEmpty()) {
                    this.retire(sections.poll());
                }
            }
        } else {
            // 00 increment(6+): Insert Count Increment
            long increment = reader.readPrefixed(6);
            if (increment <= 0 || increment > this.table.insertCount() - this.knownReceivedCount) {
                throw new QpackDecoderStreamException("QPACK: Insert Count Increment exceeds the insertions that were sent: " + increment);
            }
            this.knownReceivedCount += increment;
            this.unblock();
        }
        // Releasing references or acknowledging insertions can make a deferred capacity reduction possible.
        if (this.pendingCapacityReduction >= 0) {
            this.reduceCapacity(this.pendingCapacityReduction);
        }
    }

    /** 释放一个字段区段持有的全部引用。 */
    private void retire(PendingSection section) {
        this.pendingCount--;
        if (section.requiredInsertCount > this.knownReceivedCount) {
            this.blockingCount--;
            this.blockingSections.computeIfPresent(section.requiredInsertCount, (ignored, count) -> count > 1 ? count - 1 : null);
        }
        for (long reference : section.references) {
            this.references.computeIfPresent(reference, (ignored, count) -> count > 1 ? count - 1 : null);
        }
    }

    /** Known Received Count 增长之后，依赖它覆盖的插入的字段区段不再有阻塞风险。 */
    private void unblock() {
        Map<Long, Integer> acknowledged = this.blockingSections.headMap(this.knownReceivedCount, true);
        if (!acknowledged.isEmpty()) {
            for (int count : acknowledged.values()) {
                this.blockingCount -= count;
            }
            acknowledged.clear();
        }
    }

    /**
     * 返回 Required Insert Count 超过 Known Received Count 的未确认字段区段数，
     * 它们在对端有可能处于阻塞状态。
     */
    public synchronized int blockingSectionCount() {
        return this.blockingCount;
    }

    /**
     * 返回尚未确认的字段区段总数。
     */
    public synchronized int pendingSectionCount() {
        return this.pendingCount;
    }

    /**
     * 返回 RFC 9204 第 2.1.4 节定义的 Known Received Count，也就是对端已经确认收到的插入数。
     */
    public synchronized long knownReceivedCount() {
        return this.knownReceivedCount;
    }

    /** 释放编码器持有的全部状态。 */
    public synchronized void release() {
        this.table.clear();
        this.pending.clear();
        this.blockingSections.clear();
        this.references.clear();
        this.newestField.clear();
        this.newestName.clear();
        this.instructions.reset();
        this.decoderLength = 0;
        this.blockingCount = 0;
        this.pendingCount = 0;
        this.knownReceivedCount = 0;
        this.announcedCapacity = -1;
        this.pendingCapacityReduction = -1;
    }
}
