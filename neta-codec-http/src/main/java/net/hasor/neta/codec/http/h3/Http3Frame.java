/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h3;
import java.util.Arrays;
import net.hasor.neta.channel.transport.quic.QuicVarInt;

/**
 * 表示 RFC 9114 第 7.1 节定义的 HTTP/3 frame。
 * <p>
 * 它是二进制线格式（{@code ByteBuf}）与语义 HTTP 对象（{@code HttpObject}）之间的中间表示。
 * <p>
 * 与 HTTP/2 不同，HTTP/3 frame 头中不编码 stream ID，该信息由底层 QUIC 传输提供。
 * 这里将 stream ID 和 stream 类型作为每个 frame 的传输元数据携带：
 * <ul>
 * <li>{@link #streamId}：QUIC stream 的标识。没有 QUIC stream 时（例如单独测试编解码器）由调用方提供。</li>
 * <li>{@link #streamType}：所属 stream 的类型。双向请求 stream 固定为 {@link Http3StreamType#REQUEST}；
 *     单向 stream 的类型由 stream 开头的可变长整数决定。</li>
 * </ul>
 * <p>
 * frame 格式（RFC 9114 第 7.1 节）：
 * <pre>
 * HTTP/3 Frame {
 * Type (i), — QUIC variable-length integer
 * Length (i), — QUIC variable-length integer
 * Frame Payload (..),
 * }
 * </pre>
 * <p>
 * 除了线格式中的 frame 类型，frame 解码器还会产生三种只在本实现内部使用的类型，它们不会出现在网络上：
 * <ul>
 * <li>{@link #STREAM_OPEN}：单向 stream 开头的 stream type 已经读到，{@code streamType} 是它的值；
 *     push stream 的负载是随后的 Push ID。</li>
 * <li>{@link #RAW}：没有帧边界的数据，例如 QPACK encoder stream 和 decoder stream 上的指令。</li>
 * <li>{@link #END_OF_STREAM}：stream 结束，没有负载。</li>
 * </ul>
 * <p>
 * 解码路径：{@code ByteBuf → Http3Frame → HttpObject}<br>
 * 编码路径：{@code HttpObject → Http3Frame → ByteBuf}
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 * @see Http3FrameType
 * @see Http3StreamType
 */
public record Http3Frame(long type, long streamId, long streamType, byte[] payload, int payloadOffset, int payloadLength, boolean fin) {
    /** stream 结束的标记 frame，由 frame 解码器在对端 FIN 时产生。 */
    public static final long END_OF_STREAM = -1L;
    /** 单向 stream 的类型已经确定，{@code streamType} 是它的值。 */
    public static final long STREAM_OPEN   = -2L;
    /** 没有帧边界的数据，例如 QPACK 指令流。 */
    public static final long RAW           = -3L;

    private static final byte[] EMPTY = new byte[0];

    /** 没有负载的 frame 统一使用空数组，{@link #payload()} 不会返回 {@code null}。 */
    public Http3Frame {
        if (payload == null) {
            payload = EMPTY;
        }
    }

    /**
     * 使用完整参数创建一个 HTTP/3 frame，它属于双向请求 stream。
     * @param type frame 类型，例如 {@link Http3FrameType#DATA}
     * @param streamId QUIC stream 标识，作为传输元数据
     * @param fin 是否结束所属的 stream，对应 QUIC FIN
     * @param payload frame 负载字节数组
     * @param payloadOffset 负载数组中的起始偏移
     * @param payloadLength 负载字节长度
     */
    public Http3Frame(long type, long streamId, boolean fin, byte[] payload, int payloadOffset, int payloadLength) {
        this(type, streamId, Http3StreamType.REQUEST, payload != null ? payload : EMPTY, payloadOffset, payloadLength, fin);
    }

    /**
     * 使用完整负载创建一个 HTTP/3 frame，它属于双向请求 stream。
     * @param type frame 类型
     * @param streamId stream ID
     * @param fin 是否结束 stream
     * @param payload 完整负载
     */
    public Http3Frame(long type, long streamId, boolean fin, byte[] payload) {
        this(type, streamId, fin, payload, 0, payload != null ? payload.length : 0);
    }

    /**
     * 创建一个无负载的 HTTP/3 frame，它属于双向请求 stream。
     * @param type frame 类型
     * @param streamId stream ID
     * @param fin 是否结束 stream
     */
    public Http3Frame(long type, long streamId, boolean fin) {
        this(type, streamId, fin, EMPTY, 0, 0);
    }

    // ========================= 工厂方法 =========================

    /**
     * 创建一个 DATA frame。
     */
    public static Http3Frame data(long streamId, boolean fin, byte[] payload, int offset, int length) {
        return new Http3Frame(Http3FrameType.DATA, streamId, fin, payload, offset, length);
    }

    /**
     * 使用完整负载创建一个 DATA frame。
     */
    public static Http3Frame data(long streamId, boolean fin, byte[] payload) {
        return new Http3Frame(Http3FrameType.DATA, streamId, fin, payload);
    }

    /**
     * 创建一个 HEADERS frame。
     */
    public static Http3Frame headers(long streamId, boolean fin, byte[] headerBlock, int offset, int length) {
        return new Http3Frame(Http3FrameType.HEADERS, streamId, fin, headerBlock, offset, length);
    }

    /**
     * 创建一个无负载的 HEADERS frame。
     */
    public static Http3Frame headers(long streamId, boolean fin) {
        return new Http3Frame(Http3FrameType.HEADERS, streamId, fin);
    }

    /**
     * 使用完整负载创建一个 HEADERS frame。
     */
    public static Http3Frame headers(long streamId, boolean fin, byte[] headerBlock) {
        return new Http3Frame(Http3FrameType.HEADERS, streamId, fin, headerBlock);
    }

    /**
     * 创建一个 SETTINGS frame，它是 control stream 的第一个 frame。
     * @param payload 成对的可变长整数：setting 标识和 setting 值
     */
    public static Http3Frame settings(byte[] payload) {
        return new Http3Frame(Http3FrameType.SETTINGS, 0, Http3StreamType.CONTROL, payload, 0, payload.length, false);
    }

    /**
     * 创建一个 GOAWAY frame。服务端发送的是客户端双向 stream ID，客户端发送的是 Push ID。
     * @param id 最后一个仍被接受的 stream ID 或 Push ID
     */
    public static Http3Frame goaway(long id) {
        return idFrame(Http3FrameType.GOAWAY, id);
    }

    /**
     * 创建一个 MAX_PUSH_ID frame，由客户端发送。
     * @param pushId 服务端可以使用的最大 Push ID
     */
    public static Http3Frame maxPushId(long pushId) {
        return idFrame(Http3FrameType.MAX_PUSH_ID, pushId);
    }

    /**
     * 创建一个 CANCEL_PUSH frame。
     * @param pushId 要取消的 Push ID
     */
    public static Http3Frame cancelPush(long pushId) {
        return idFrame(Http3FrameType.CANCEL_PUSH, pushId);
    }

    /**
     * 创建一个 PUSH_PROMISE frame，由服务端在请求 stream 上发送。
     * @param streamId 承载这个承诺的请求 stream
     * @param pushId 服务端为这次推送分配的 Push ID
     * @param headerBlock QPACK 编码的请求字段区段
     */
    public static Http3Frame pushPromise(long streamId, long pushId, byte[] headerBlock) {
        byte[] pushIdBytes = QuicVarInt.encode(pushId);
        byte[] payload = new byte[pushIdBytes.length + headerBlock.length];
        System.arraycopy(pushIdBytes, 0, payload, 0, pushIdBytes.length);
        System.arraycopy(headerBlock, 0, payload, pushIdBytes.length, headerBlock.length);
        return new Http3Frame(Http3FrameType.PUSH_PROMISE, streamId, false, payload);
    }

    private static Http3Frame idFrame(long type, long id) {
        byte[] payload = QuicVarInt.encode(id);
        return new Http3Frame(type, 0, Http3StreamType.CONTROL, payload, 0, payload.length, false);
    }

    // ========================= 访问器 =========================

    @Override
    public String toString() {
        String name = this.type == END_OF_STREAM ? "END_OF_STREAM" : this.type == STREAM_OPEN ? "STREAM_OPEN" : this.type == RAW ? "RAW" : Http3FrameType.name(this.type);
        return "Http3Frame{type=" + name + ", stream=" + this.streamId + ", streamType=" + Http3StreamType.name(this.streamType) + ", fin=" + this.fin + ", len=" + this.payloadLength + '}';
    }

    /**
     * 返回 frame 类型码，例如 {@link Http3FrameType#HEADERS}。
     */
    @Override
    public long type() {
        return this.type;
    }

    /**
     * 返回 QUIC stream 标识，也就是该 frame 的传输元数据。
     */
    @Override
    public long streamId() {
        return this.streamId;
    }

    /**
     * 返回所属 stream 的类型，取值见 {@link Http3StreamType}。
     */
    @Override
    public long streamType() {
        return this.streamType;
    }

    /**
     * 返回原始负载字节数组，需要结合 {@link #payloadOffset()} 和 {@link #payloadLength()} 使用。
     */
    @Override
    public byte[] payload() {
        return this.payload;
    }

    /**
     * 返回负载数组中的偏移位置。
     */
    @Override
    public int payloadOffset() {
        return this.payloadOffset;
    }

    /**
     * 返回负载字节数。
     */
    @Override
    public int payloadLength() {
        return this.payloadLength;
    }

    /**
     * 当 frame 是所属 stream 的最后一个 frame 时返回 {@code true}，编码时随后发送 QUIC FIN。
     */
    @Override
    public boolean fin() {
        return this.fin;
    }

    /**
     * 返回负载开头的可变长整数。
     * <p>
     * GOAWAY、MAX_PUSH_ID、CANCEL_PUSH 的整个负载就是一个可变长整数；
     * PUSH_PROMISE 和 push stream 的 {@link #STREAM_OPEN} 以 Push ID 开头。
     * @return 负载开头的可变长整数；负载为空或不是完整的可变长整数时返回 -1
     */
    public long id() {
        if (this.payloadLength <= 0) {
            return -1;
        }
        int width = 1 << ((this.payload[this.payloadOffset] & 0xFF) >>> 6);
        if (width > this.payloadLength) {
            return -1;
        }
        long value = this.payload[this.payloadOffset] & 0x3F;
        for (int i = 1; i < width; i++) {
            value = (value << 8) | (this.payload[this.payloadOffset + i] & 0xFF);
        }
        return value;
    }

    /**
     * 返回跳过开头可变长整数之后的负载偏移，用于读取 PUSH_PROMISE 中 Push ID 之后的字段区段。
     * @return 偏移位置；负载不是以完整的可变长整数开头时返回 -1
     */
    public int idLength() {
        if (this.payloadLength <= 0) {
            return -1;
        }
        int width = 1 << ((this.payload[this.payloadOffset] & 0xFF) >>> 6);
        return width <= this.payloadLength ? width : -1;
    }

    /**
     * 返回负载的副本；frame 没有负载时返回空数组。
     */
    public byte[] payloadCopy() {
        return this.payloadLength == 0 ? EMPTY : Arrays.copyOfRange(this.payload, this.payloadOffset, this.payloadOffset + this.payloadLength);
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof Http3Frame other && this.type == other.type && this.streamId == other.streamId && this.streamType == other.streamType && Arrays.equals(this.payloadRegion(), other.payloadRegion()) && this.fin == other.fin;
    }

    @Override
    public int hashCode() {
        int hash = Long.hashCode(this.type);
        hash = 31 * hash + Long.hashCode(this.streamId);
        hash = 31 * hash + Long.hashCode(this.streamType);
        hash = 31 * hash + Arrays.hashCode(this.payloadRegion());
        hash = 31 * hash + Boolean.hashCode(this.fin);
        return hash;
    }

    private byte[] payloadRegion() {
        return this.payloadLength == 0 ? EMPTY : Arrays.copyOfRange(this.payload, this.payloadOffset, this.payloadOffset + this.payloadLength);
    }
}
