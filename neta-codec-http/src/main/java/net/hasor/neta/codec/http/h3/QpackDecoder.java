/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;
import net.hasor.neta.codec.http.DefaultHttpHeaders;
import net.hasor.neta.codec.http.HttpHeaderTooLargeException;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpObjectUtils;

/**
 * HTTP/3 字段压缩所使用的 QPACK 解码器，定义见 RFC 9204。
 * <p>
 * 解码器负责两件事：
 * <ul>
 * <li>把 HEADERS 或 PUSH_PROMISE 携带的编码字段区段还原为 {@link HttpHeaders}，
 *     支持 RFC 9204 第 4.5 节的全部五种字段行表示和 Huffman 字符串。</li>
 * <li>执行对端 encoder stream 上的指令，维护本端持有的动态表副本。</li>
 * </ul>
 * <p>
 * 字段区段引用的动态表条目可能晚于字段区段到达，这时称该 stream 被阻塞。
 * {@link #decodeSection} 遇到尚未收到的条目时返回 {@code null}，并登记该 stream；
 * encoder stream 上的插入补齐之后，调用方应当对同一份数据重新调用 {@link #decodeSection}。
 * 同时被阻塞的 stream 数量不能超过本端通告的 SETTINGS_QPACK_BLOCKED_STREAMS。
 * <p>
 * 解码器产生的 decoder stream 指令（Section Acknowledgment、Stream Cancellation、
 * Insert Count Increment）通过 {@link #takeInstructions} 取出，由调用方写到本端的 decoder stream。
 * <p>
 * 同一连接的各个 stream 由不同线程驱动，因此所有方法都是同步的。
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 * @see QpackEncoder
 * @see QpackDynamicTable
 * @see QpackStaticTable
 */
public final class QpackDecoder {
    /** 字段区段没有关联的 stream，只在脱离连接单独使用解码器时出现。 */
    private static final long NO_STREAM = -1L;

    /**
     * 解码过程中逐个接收字段的回调，用于在字段加入结果之前校验 HTTP 语义。
     * <p>
     * 语义错误不能打断共享的压缩状态，所以校验通过回调进行，而不是由解码器判断。
     */
    @FunctionalInterface
    public interface FieldSink {
        /**
         * 收到一个解码后的字段。
         * @param name 字段名称
         * @param value 字段值
         * @param sensitive 对端是否设置了 N 位
         * @param staticName 名称是否来自静态表，静态表中的名称语法一定合法
         * @return {@code false} 表示该字段不加入结果
         */
        boolean field(String name, String value, boolean sensitive, boolean staticName);

        /** 字段区段结束。 */
        default void finish() {
        }
    }

    private final QpackDynamicTable table;
    private final int               maxFieldSectionSize;
    private final Set<Long>         blockedStreams = new HashSet<>();
    private final QpackWriter       instructions   = new QpackWriter();
    private final QpackReader       reader         = new QpackReader();
    // encoder stream 没有帧边界，一条指令可能分多次到达，这里保留尚未完整的尾部。
    private       byte[]            encoderBuffer  = new byte[128];
    private       int               encoderLength;
    private       int               blockedStreamsLimit;
    // 编码端能够推断的 Known Received Count，用于保证 Insert Count Increment 不会让它超过已发送的插入数。
    private       long              inferredKnownCount;

    /**
     * 创建一个新的 QPACK 解码器。
     * @param maxTableSize 动态表最大容量，也就是本端通告的 SETTINGS_QPACK_MAX_TABLE_CAPACITY
     * @param maxFieldSectionSize 本端接受的字段区段大小上限，也就是本端通告的 SETTINGS_MAX_FIELD_SECTION_SIZE
     */
    public QpackDecoder(int maxTableSize, int maxFieldSectionSize) {
        if (maxTableSize < 0) {
            throw new IllegalArgumentException("QPACK table capacity must be non-negative: " + maxTableSize);
        }
        this.table = new QpackDynamicTable(maxTableSize);
        this.maxFieldSectionSize = maxFieldSectionSize < 0 || maxFieldSectionSize == Integer.MAX_VALUE ? Integer.MAX_VALUE : maxFieldSectionSize;
    }

    /**
     * 使用默认参数创建一个新的 QPACK 解码器。
     */
    public QpackDecoder() {
        this((int) Http3Settings.DEFAULT_LOCAL_QPACK_MAX_TABLE_CAPACITY, (int) Http3Settings.DEFAULT_LOCAL_MAX_FIELD_SECTION_SIZE);
    }

    /**
     * 设置允许同时阻塞的 stream 数量，取值为本端通告的 SETTINGS_QPACK_BLOCKED_STREAMS。
     * @param limit 允许的阻塞 stream 数量
     */
    public void setBlockedStreamsLimit(int limit) {
        synchronized (this) {
            this.blockedStreamsLimit = Math.max(0, limit);
        }
    }

    /**
     * 返回当前解码器使用的动态表。
     */
    public QpackDynamicTable dynamicTable() {
        return this.table;
    }

    /**
     * 返回当前因等待动态表插入而阻塞的 stream 数量。
     */
    public synchronized int blockedStreamCount() {
        return this.blockedStreams.size();
    }

    /**
     * 解码一个没有 stream 关联的编码字段区段。
     * <p>
     * 该方法不会产生 Section Acknowledgment。字段区段若引用了尚未收到的动态表条目，
     * 由于没有 encoder stream 可以补齐，按解码失败处理。
     * @param data 编码后的字节数组
     * @param offset 起始偏移
     * @param length 需要解码的字节数
     * @return 解码后的 HTTP 字段
     */
    public synchronized HttpHeaders decode(byte[] data, int offset, int length) {
        return this.decodeSection(NO_STREAM, data, offset, length, null);
    }

    /**
     * 解码一个 stream 上的编码字段区段。
     * <p>
     * 解码成功后，如果字段区段的 Required Insert Count 不为 0，解码器会产生一条 Section Acknowledgment。
     * 字段区段通过 {@code sink} 校验失败时，压缩状态已经完整消费，同样会产生确认。
     * @param streamId 携带该字段区段的 QUIC stream ID
     * @param data 编码后的字节数组
     * @param offset 起始偏移
     * @param length 需要解码的字节数
     * @param sink 字段校验回调，{@code null} 表示不校验
     * @return 解码后的 HTTP 字段；所需动态表条目尚未收到时返回 {@code null}
     * @throws QpackDecodingException 字段区段无效，或阻塞的 stream 超过了允许的数量
     */
    public synchronized HttpHeaders decodeSection(long streamId, byte[] data, int offset, int length, FieldSink sink) {
        return this.decodeSection(streamId, data, offset, length, sink, HttpObjectUtils::newHeaders);
    }

    /**
     * 解码一个字段区段，结果放进 {@code headerBlock} 创建的对象，例如 {@code LastHttpHeaders} 或 {@code TrailerHttpHeaders}。
     * @param headerBlock 承载结果的字段对象的工厂
     */
    public synchronized HttpHeaders decodeSection(long streamId, byte[] data, int offset, int length, FieldSink sink, Supplier<DefaultHttpHeaders> headerBlock) {
        Objects.checkFromIndexSize(offset, length, data.length);
        QpackReader reader = this.reader;
        reader.setIncremental(false);
        reader.setMaxLength(this.maxFieldSectionSize);
        reader.reset(data, offset, offset + length);

        long requiredInsertCount;
        try {
            requiredInsertCount = this.readRequiredInsertCount(reader.readPrefixed(8));
        } catch (QpackReader.Truncated pending) {
            throw new QpackDecodingException("QPACK: truncated field section prefix");
        }

        if (requiredInsertCount > this.table.insertCount()) {
            if (streamId == NO_STREAM) {
                throw new QpackDecodingException("QPACK: field section requires dynamic table entries that have not been received");
            }
            if (this.blockedStreams.add(streamId) && this.blockedStreams.size() > this.blockedStreamsLimit) {
                throw new QpackDecodingException("QPACK: blocked streams exceed SETTINGS_QPACK_BLOCKED_STREAMS: " + this.blockedStreams.size() + " > " + this.blockedStreamsLimit);
            }
            return null;
        }
        this.blockedStreams.remove(streamId);

        DefaultHttpHeaders headers = headerBlock.get();
        try {
            RuntimeException rejected = this.decodeFieldLines(reader, streamId, requiredInsertCount, headers, sink);
            // A semantic rejection still consumes the entire field section.
            if (requiredInsertCount != 0 && streamId != NO_STREAM) {
                this.acknowledge(streamId, requiredInsertCount);
            }
            if (rejected != null) {
                throw rejected;
            }
            return headers;
        } catch (RuntimeException | Error failure) {
            headers.release();
            throw failure;
        }
    }

    /** @return 字段校验的失败原因；校验失败后剩余字段仍然解压完毕，以保证压缩状态同步。 */
    private RuntimeException decodeFieldLines(QpackReader reader, long streamId, long requiredInsertCount, DefaultHttpHeaders headers, FieldSink sink) {
        try {
            boolean negativeBase = (reader.peek() & 0x80) != 0;
            long deltaBase = reader.readPrefixed(7);
            if (negativeBase && requiredInsertCount <= deltaBase) {
                throw new QpackDecodingException("QPACK: field section Base is negative");
            }
            // A field section without dynamic references can carry any Base; zero is the shortest encoding.
            long base = requiredInsertCount == 0 ? 0 : negativeBase ? requiredInsertCount - deltaBase - 1 : requiredInsertCount + deltaBase;

            RuntimeException rejected = null;
            long totalSize = 0;
            while (reader.remaining() > 0) {
                int first = reader.peek();
                String name;
                String value;
                boolean sensitive = false;
                boolean staticName = false;

                if ((first & 0x80) != 0) {
                    // 1 T index(6+): Indexed Field Line
                    long index = reader.readPrefixed(6);
                    if ((first & 0x40) != 0) {
                        QpackHeaderField field = this.staticEntry(index, false);
                        name = field.name();
                        value = field.value();
                        staticName = true;
                    } else {
                        QpackHeaderField field = this.dynamicEntry(base - index - 1, requiredInsertCount);
                        name = field.name();
                        value = field.value();
                    }
                } else if ((first & 0xC0) == 0x40) {
                    // 01 N T name_index(4+): Literal Field Line with Name Reference
                    long index = reader.readPrefixed(4);
                    if ((first & 0x10) != 0) {
                        name = this.staticEntry(index, false).name();
                        staticName = true;
                    } else {
                        name = this.dynamicEntry(base - index - 1, requiredInsertCount).name();
                    }
                    value = reader.readString();
                    sensitive = (first & 0x20) != 0;
                } else if ((first & 0xE0) == 0x20) {
                    // 001 N H name_length(3+): Literal Field Line with Literal Name
                    int nameLength = reader.readStringHeader(4);
                    name = reader.readStringBytes(nameLength);
                    value = reader.readString();
                    sensitive = (first & 0x10) != 0;
                } else if ((first & 0xF0) == 0x10) {
                    // 0001 index(4+): Indexed Field Line with Post-Base Index
                    long index = reader.readPrefixed(4);
                    QpackHeaderField field = this.dynamicEntry(base + index, requiredInsertCount);
                    name = field.name();
                    value = field.value();
                } else {
                    // 0000 N name_index(3+): Literal Field Line with Post-Base Name Reference
                    long index = reader.readPrefixed(3);
                    name = this.dynamicEntry(base + index, requiredInsertCount).name();
                    value = reader.readString();
                    sensitive = (first & 0x08) != 0;
                }

                totalSize += QpackDynamicTable.entrySize(name, value);
                if (totalSize > this.maxFieldSectionSize) {
                    // Decoding stops here. Release dynamic references without acknowledging the section.
                    if (requiredInsertCount != 0 && streamId != NO_STREAM) {
                        this.cancelStream(streamId);
                    }
                    throw new HttpHeaderTooLargeException("QPACK: field section size exceeds SETTINGS_MAX_FIELD_SECTION_SIZE: " + totalSize + " > " + this.maxFieldSectionSize, this.maxFieldSectionSize, totalSize);
                }
                if (rejected == null && sink != null) {
                    try {
                        if (sink.field(name, value, sensitive, staticName)) {
                            headers.addHeader(name, value, sensitive);
                        }
                    } catch (RuntimeException failure) {
                        rejected = failure;
                    }
                } else if (sink == null) {
                    headers.addHeader(name, value, sensitive);
                }
            }
            if (rejected == null && sink != null) {
                try {
                    sink.finish();
                } catch (RuntimeException failure) {
                    rejected = failure;
                }
            }
            return rejected;
        } catch (QpackReader.Truncated pending) {
            throw new QpackDecodingException("QPACK: truncated encoded field section");
        }
    }

    /**
     * 处理对端 encoder stream 上收到的一段数据，执行其中完整的指令。
     * <p>
     * 指令没有帧边界，不完整的尾部会保留到下一次调用。新条目进入动态表后，
     * 解码器会发送 Insert Count Increment，被阻塞的 stream 因此可能可以继续解码。
     * @param data encoder stream 上的字节
     * @param offset 起始偏移
     * @param length 字节长度
     * @return 本次新插入动态表的条目数
     * @throws QpackEncoderStreamException 指令无效
     */
    public synchronized int receiveEncoderStream(byte[] data, int offset, int length) {
        Objects.checkFromIndexSize(offset, length, data.length);
        if (length == 0) {
            return 0;
        }
        // An encoder must not send any instruction while the maximum table capacity is zero.
        int maxCapacity = this.table.maxCapacity();
        if (maxCapacity == 0) {
            throw new QpackEncoderStreamException("QPACK: received an encoder instruction while SETTINGS_QPACK_MAX_TABLE_CAPACITY is zero");
        }

        if (this.encoderLength + length > this.encoderBuffer.length) {
            byte[] grown = new byte[Math.max(this.encoderBuffer.length * 2, this.encoderLength + length)];
            System.arraycopy(this.encoderBuffer, 0, grown, 0, this.encoderLength);
            this.encoderBuffer = grown;
        }
        System.arraycopy(data, offset, this.encoderBuffer, this.encoderLength, length);
        this.encoderLength += length;

        long inserts = this.table.insertCount();
        QpackReader reader = this.reader;
        reader.setIncremental(true);
        reader.setMaxLength(maxCapacity);
        int consumed = 0;
        while (consumed < this.encoderLength) {
            reader.reset(this.encoderBuffer, consumed, this.encoderLength);
            try {
                this.decodeEncoderInstruction(reader);
            } catch (QpackReader.Truncated pending) {
                break;
            }
            consumed = reader.position();
        }

        if (consumed > 0) {
            this.encoderLength -= consumed;
            System.arraycopy(this.encoderBuffer, consumed, this.encoderBuffer, 0, this.encoderLength);
        }
        // The longest instruction is one entry of the full table capacity plus its framing.
        if (this.encoderLength > maxCapacity + 64) {
            throw new QpackEncoderStreamException("QPACK: encoder stream instruction exceeds the dynamic table capacity");
        }

        int inserted = (int) (this.table.insertCount() - inserts);
        if (inserted > 0) {
            this.reportInserts();
        }
        return inserted;
    }

    private void decodeEncoderInstruction(QpackReader reader) {
        int first = reader.peek();
        if ((first & 0x80) != 0) {
            // 1 T name_index(6+): Insert with Name Reference
            long index = reader.readPrefixed(6);
            String name = (first & 0x40) != 0 ? this.staticEntry(index, true).name() : this.relativeEntry(index).name();
            this.insert(name, reader.readString());
        } else if ((first & 0xC0) == 0x40) {
            // 01 H name_length(5+): Insert with Literal Name
            int nameLength = reader.readStringHeader(6);
            String name = reader.readStringBytes(nameLength);
            this.insert(name, reader.readString());
        } else if ((first & 0xE0) == 0x20) {
            // 001 capacity(5+): Set Dynamic Table Capacity
            long capacity = reader.readPrefixed(5);
            if (capacity > this.table.maxCapacity()) {
                throw new QpackEncoderStreamException("QPACK: dynamic table capacity exceeds SETTINGS_QPACK_MAX_TABLE_CAPACITY: " + capacity + " > " + this.table.maxCapacity());
            }
            this.table.setCapacity((int) capacity);
        } else {
            // 000 index(5+): Duplicate
            QpackHeaderField entry = this.relativeEntry(reader.readPrefixed(5));
            this.insert(entry.name(), entry.value());
        }
    }

    private void insert(String name, String value) {
        if (QpackDynamicTable.entrySize(name, value) > this.table.maxSize()) {
            throw new QpackEncoderStreamException("QPACK: inserted entry exceeds the dynamic table capacity");
        }
        this.table.insert(name, value);
    }

    private QpackHeaderField staticEntry(long index, boolean encoderStream) {
        if (index >= QpackStaticTable.length()) {
            String message = "QPACK: static table index out of range: " + index;
            throw encoderStream ? new QpackEncoderStreamException(message) : new QpackDecodingException(message);
        }
        return QpackStaticTable.get((int) index);
    }

    private QpackHeaderField relativeEntry(long relativeIndex) {
        long absolute = this.table.insertCount() - relativeIndex - 1;
        QpackHeaderField entry = this.table.get(absolute);
        if (entry == null) {
            throw new QpackEncoderStreamException("QPACK: encoder instruction references an evicted dynamic table entry: " + absolute);
        }
        return entry;
    }

    private QpackHeaderField dynamicEntry(long absoluteIndex, long requiredInsertCount) {
        // A reference at or beyond the declared Required Insert Count, or to an evicted entry, is invalid.
        if (absoluteIndex < this.table.droppedCount() || absoluteIndex >= requiredInsertCount) {
            throw new QpackDecodingException("QPACK: invalid dynamic table reference: " + absoluteIndex + " (required insert count " + requiredInsertCount + ", dropped " + this.table.droppedCount() + ")");
        }
        QpackHeaderField entry = this.table.get(absoluteIndex);
        if (entry == null) {
            throw new QpackDecodingException("QPACK: dynamic table entry is not available: " + absoluteIndex);
        }
        return entry;
    }

    // RFC 9204 Section 4.5.1.1.
    private long readRequiredInsertCount(long encodedInsertCount) {
        if (encodedInsertCount == 0) {
            return 0;
        }
        long maxEntries = this.table.maxEntries();
        long fullRange = 2 * maxEntries;
        if (maxEntries == 0 || encodedInsertCount > fullRange) {
            throw new QpackDecodingException("QPACK: invalid encoded Required Insert Count: " + encodedInsertCount);
        }

        long maxValue = this.table.insertCount() + maxEntries;
        long required = Math.floorDiv(maxValue, fullRange) * fullRange + encodedInsertCount - 1;
        if (required > maxValue) {
            if (required <= fullRange) {
                throw new QpackDecodingException("QPACK: invalid encoded Required Insert Count: " + encodedInsertCount);
            }
            required -= fullRange;
        }
        // A value of zero must be encoded as zero.
        if (required <= 0) {
            throw new QpackDecodingException("QPACK: invalid encoded Required Insert Count: " + encodedInsertCount);
        }
        return required;
    }

    private void acknowledge(long streamId, long requiredInsertCount) {
        // 1 stream_id(7+): Section Acknowledgment
        this.instructions.writePrefixed(7, streamId, 0x80);
        // The acknowledgment implies that every insertion the section depends on has been received.
        this.inferredKnownCount = Math.max(this.inferredKnownCount, requiredInsertCount);
    }

    private void reportInserts() {
        long insertCount = this.table.insertCount();
        if (insertCount > this.inferredKnownCount) {
            // 00 increment(6+): Insert Count Increment
            this.instructions.writePrefixed(6, insertCount - this.inferredKnownCount, 0x00);
            this.inferredKnownCount = insertCount;
        }
    }

    /**
     * 通知编码端本端放弃了某个 stream，例如收到了 RESET_STREAM 或本端主动取消了请求。
     * <p>
     * stream 如果处于阻塞状态会被解除登记，不再计入阻塞数量。
     * 本端的动态表容量为零时可以不发送 Stream Cancellation，因为对端不可能有动态表引用。
     * @param streamId 被放弃的 QUIC stream ID
     */
    public synchronized void cancelStream(long streamId) {
        this.blockedStreams.remove(streamId);
        if (this.table.maxCapacity() > 0) {
            // 01 stream_id(6+): Stream Cancellation
            this.instructions.writePrefixed(6, streamId, 0x40);
        }
    }

    /**
     * 取出尚未发送的 decoder stream 指令并清空。
     * @return 指令字节；没有待发送的指令时返回 {@code null}
     */
    public synchronized byte[] takeInstructions() {
        return this.instructions.length() == 0 ? null : this.instructions.take();
    }

    /** 释放解码器持有的全部状态。 */
    public synchronized void release() {
        this.table.clear();
        this.blockedStreams.clear();
        this.instructions.reset();
        this.encoderLength = 0;
    }
}
