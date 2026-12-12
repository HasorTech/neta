/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package net.hasor.neta.codec.http.h3;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.codec.http.HttpProtocolConnectionException;

/**
 * HTTP/3 二进制 frame 解码器，把字节流（{@code ByteBuf}）转换为 {@link Http3Frame}，
 * 对应 RFC 9114 第 6.2 节（单向 stream）和第 7.1 节（frame 布局）。
 * <p>
 * 每个解码器实例对应一个管线。在 QUIC 传输上一个管线只承载一个 stream；
 * 没有 QUIC 传输时（单独测试编解码器、虚拟通道、UDP 承载）stream ID 和结束标记由
 * {@link #pushFallbackMeta(long, boolean)} 提供，没有提供时每条非空消息视为一个完整的 stream。
 * <p>
 * 解码是增量的：frame 头和负载可以跨越任意多的 {@code ByteBuf}，负载缓冲区随实际到达的字节增长。
 * <p>
 * <b>输出约定</b>
 * <ul>
 * <li>双向 stream 上的 frame，{@code streamType} 固定为 {@link Http3StreamType#REQUEST}。</li>
 * <li>单向 stream 的类型确定后先输出一个 {@link Http3Frame#STREAM_OPEN}，push stream 等读到 Push ID 后才输出。
 *     control stream 和 push stream 随后按 frame 解析；QPACK encoder/decoder stream、保留类型和未知类型
 *     上的字节原样输出为 {@link Http3Frame#RAW}。</li>
 * <li>DATA frame 是流式的：负载不必到齐就可以分批输出，每批至少 8192 字节，除非 frame 到此结束。</li>
 * <li>stream 在某个 frame 的末尾结束时，该 frame 的 {@code fin} 为 {@code true}；
 *     否则在结束时输出一个 {@link Http3Frame#END_OF_STREAM}。</li>
 * </ul>
 * <b>检出的连接错误</b>（以 {@link HttpProtocolConnectionException} 抛出）
 * <ul>
 * <li>HTTP/2 保留的 frame 类型（PRIORITY、PING、WINDOW_UPDATE、CONTINUATION），或者出现在不该出现的
 *     stream 上的 frame：{@code H3_FRAME_UNEXPECTED}。</li>
 * <li>frame 长度超过上限，或者 stream 在 frame 中途结束：{@code H3_FRAME_ERROR}。</li>
 * <li>客户端收到服务端发起的双向 stream：{@code H3_STREAM_CREATION_ERROR}。</li>
 * </ul>
 * 单向 stream 在类型读到之前被关闭或重置不视为错误，见 RFC 9114 第 6.2 节。
 * <p>
 * <b>解码路径：</b>{@code ByteBuf → Http3Frame → HttpObject}
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 * @see Http3Frame
 * @see Http3FrameEncoder
 * @see Http3ObjectDecoder
 */
public class Http3FrameDecoder implements ProtoHandler<ByteBuf, Http3Frame> {
    private static final Logger logger = Logger.getLogger(Http3FrameDecoder.class);

    /** SETTINGS、GOAWAY 等连接级 frame 的负载上限。 */
    private static final int  MAX_CONTROL_FRAME_SIZE = 64 * 1024;
    /** DATA frame 流式输出时的最小批量。 */
    private static final int  DATA_BATCH_SIZE        = 8192;
    /** 字段区段压缩块的长度的硬上限。 */
    private static final long MAX_HEADER_BLOCK_SIZE  = 64L * 1024 * 1024;
    /** Huffman 编码最坏情况下的膨胀倍数，再加每个字段行的指令开销。 */
    private static final long HEADER_BLOCK_OVERHEAD  = 1024;

    /** 双向 stream：等待 frame 类型。 */
    private static final int PH_FRAME_TYPE  = 0;
    /** 单向 stream：等待 stream 类型。 */
    private static final int PH_STREAM_TYPE = 1;
    /** push stream：等待 Push ID。 */
    private static final int PH_PUSH_ID     = 2;
    /** 单向 stream 的类型已知，{@code STREAM_OPEN} 尚未输出。 */
    private static final int PH_OPEN        = 3;
    /** QPACK encoder/decoder stream 等不按 frame 解析的 stream。 */
    private static final int PH_RAW         = 4;
    /** 等待 frame 长度。 */
    private static final int PH_FRAME_LEN   = 5;
    /** 正在接收 frame 负载。 */
    private static final int PH_PAYLOAD     = 6;
    /** 正在分批输出 DATA frame 的负载。 */
    private static final int PH_DATA        = 7;
    /** 正在丢弃保留类型或未知类型 frame 的负载。 */
    private static final int PH_SKIP        = 8;

    private final boolean                 serverMode;
    /** HEADERS、PUSH_PROMISE 的负载上限，由本端的 SETTINGS_MAX_FIELD_SECTION_SIZE 推出。 */
    private final long                    headerBlockLimit;
    /** 非 QUIC 场景下由调用方提供的消息元数据，内容为 streamId + fin。 */
    private final Queue<long[]>           fallbackMeta  = new ConcurrentLinkedQueue<>();
    /** 正在解码的 stream，键为 stream ID。 */
    private final Map<Long, StreamParser> parsers       = new HashMap<>();
    /** 没有 QUIC 传输时为每条消息分配的 stream ID。 */
    private       long                    standaloneIds = 0;

    /** 正在消费的消息所属的 stream，-1 表示没有消费到一半的消息。 */
    private long                    currentStreamId = -1L;
    private boolean                 currentFin;
    private boolean                 currentHasMeta;
    private boolean                 failed;
    private boolean                 inputClosing;
    private boolean                 localClosing;
    private boolean                 remoteClosing;
    private CompletableFuture<Void> closeCompletion;

    /**
     * 创建一个新的 HTTP/3 二进制 frame 解码器，使用默认的本地 settings。
     * @param serverMode 当前端点的角色
     */
    public Http3FrameDecoder(boolean serverMode) {
        this(serverMode, Http3Settings.defaultLocalSettings(serverMode));
    }

    /**
     * 创建一个新的 HTTP/3 二进制 frame 解码器。
     * @param serverMode 当前端点的角色；客户端收到服务端发起的双向 stream 属于连接错误
     * @param localSettings 本端的 settings，其中的 SETTINGS_MAX_FIELD_SECTION_SIZE 决定 HEADERS frame 的负载上限
     */
    public Http3FrameDecoder(boolean serverMode, Http3Settings localSettings) {
        this.serverMode = serverMode;
        Http3Settings settings = localSettings != null ? new Http3Settings(localSettings) : Http3Settings.defaultLocalSettings(serverMode);

        long maxFieldSectionSize = Math.max(0L, settings.localMaxFieldSectionSize());
        long expanded;
        try {
            expanded = Math.addExact(Math.multiplyExact(maxFieldSectionSize, 4L), HEADER_BLOCK_OVERHEAD);
        } catch (ArithmeticException e) {
            expanded = Long.MAX_VALUE;
        }
        this.headerBlockLimit = Math.min(expanded, MAX_HEADER_BLOCK_SIZE);
    }

    /**
     * 返回一条单向 stream 已经宣布的类型，见 {@link Http3StreamType}；类型还没有读到时返回 -1。
     * 连接层用它判断一条被重置的 stream 是否属于关键 stream。
     */
    long streamTypeOf(long streamId) {
        StreamParser parser = this.parsers.get(streamId);
        return parser != null ? parser.streamType : -1L;
    }

    /**
     * 为下一条入站消息预加载 stream 元数据，供没有 QUIC 传输的场景使用。
     * <p>
     * stream ID 相同的多条消息按顺序拼接，{@code fin} 为 {@code true} 的那条消息是 stream 的最后一段。
     * @param streamId QUIC stream ID
     * @param fin 是否为该 stream 的最后一段数据
     */
    public void pushFallbackMeta(long streamId, boolean fin) {
        this.fallbackMeta.offer(new long[] { streamId, fin ? 1 : 0 });
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event) throws Throwable {
        if (event.getData() instanceof SoInputCloseEvent close) {
            this.inputClosing = true;
            this.localClosing = close.isLocal();
            this.remoteClosing = !close.isLocal();
            try {
                // The end of the stream is acknowledged only after every buffered frame has been delivered.
                this.closeCompletion = close.defer();
            } catch (IllegalStateException e) {
                this.closeCompletion = null;
            }
            return false;
        }
        return true;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<Http3Frame> dst) throws Throwable {
        if (this.failed) {
            return ProtoStatus.Abort;
        }

        SoChannel<?> channel = context.getChannel();
        QuicStreamChannel quicStream = channel instanceof QuicStreamChannel ? (QuicStreamChannel) channel : null;
        boolean printLog = context.getConfig().isPrintLog();
        long channelId = channel != null ? channel.getChannelId() : 0;
        // A QUIC stream ends with the transport's fin, so "whole stream" is decided by the remote close.
        // Any other carrier has no fin: a message with pushed stream metadata continues that stream
        // (see pushFallbackMeta), and a message without metadata is a complete stream by convention.
        boolean quicCarrier = quicStream != null;

        try {
            while (src.hasMore()) {
                ByteBuf input = src.peekMessage();
                // Nothing follows the last buffered message once the peer has finished the stream.
                boolean whole = quicCarrier ? this.remoteClosing && src.queueSize() == 1 : this.fallbackMeta.isEmpty();
                if (this.currentStreamId < 0) {
                    this.beginMessage(quicStream, input, whole);
                    if (this.currentStreamId < 0) {
                        // An empty message without metadata carries nothing to decode.
                        this.messageDone(src);
                        continue;
                    }
                }

                StreamParser parser = this.parserFor(this.currentStreamId);
                if (!this.drain(parser, input, dst, this.currentFin || whole, channelId, printLog)) {
                    return ProtoStatus.Stop;
                }
                this.messageDone(src);
                if (parser.ended) {
                    this.parsers.remove(parser.streamId);
                }
            }

            if (this.inputClosing) {
                Iterator<StreamParser> iterator = this.parsers.values().iterator();
                while (iterator.hasNext()) {
                    StreamParser parser = iterator.next();
                    if (!this.endStream(parser, dst, channelId, printLog)) {
                        return ProtoStatus.Stop;
                    }
                    iterator.remove();
                }
                CompletableFuture<Void> completion = this.closeCompletion;
                this.closeCompletion = null;
                if (completion != null) {
                    completion.complete(null);
                }
            }
            return ProtoStatus.Next;
        } catch (HttpProtocolConnectionException e) {
            this.failed = true;
            throw e;
        }
    }

    /** Determines the stream and the end flag of the message that is about to be consumed. */
    private void beginMessage(QuicStreamChannel quicStream, ByteBuf input, boolean whole) {
        if (quicStream != null) {
            this.currentStreamId = quicStream.getStreamId();
            this.currentFin = whole;
            return;
        }

        long[] meta = this.fallbackMeta.peek();
        if (meta != null) {
            this.currentStreamId = meta[0];
            this.currentFin = whole || meta[1] != 0;
            this.currentHasMeta = true;
        } else if (input.readableBytes() > 0) {
            // Without metadata every non-empty message is one complete stream.
            this.currentStreamId = this.standaloneIds;
            this.standaloneIds += 4;
            this.currentFin = true;
        }
    }

    /** Drops the consumed message together with the metadata that belonged to it. */
    private void messageDone(ProtoRcvQueue<ByteBuf> src) {
        src.skipMessage(1);
        if (this.currentHasMeta) {
            this.fallbackMeta.poll();
            this.currentHasMeta = false;
        }
        this.currentStreamId = -1L;
        this.currentFin = false;
    }

    private StreamParser parserFor(long streamId) {
        StreamParser parser = this.parsers.get(streamId);
        if (parser == null) {
            boolean uni = (streamId & 0x02) != 0;
            if (!uni && !this.serverMode && (streamId & 0x01) != 0) {
                throw new HttpProtocolConnectionException(Http3ErrorCode.H3_STREAM_CREATION_ERROR, "HTTP/3: server-initiated bidirectional stream " + streamId + " is not allowed");
            }
            parser = new StreamParser(streamId, uni);
            this.parsers.put(streamId, parser);
        }
        return parser;
    }

    /**
     * Feeds the readable bytes of one buffer to the parser.
     * @param flush {@code true} when the stream ends with this buffer
     * @return {@code false} when the output queue has no slot and unread bytes remain
     */
    private boolean drain(StreamParser parser, ByteBuf input, ProtoSndQueue<Http3Frame> dst, boolean flush, long channelId, boolean printLog) throws Throwable {
        while (true) {
            switch (parser.phase) {
                case PH_STREAM_TYPE -> {
                    if (!readVarint(parser, input)) {
                        // An incomplete integer at the end of the stream is judged by endStream.
                        break;
                    }
                    parser.streamType = varintValue(parser);
                    parser.phase = parser.streamType == Http3StreamType.PUSH ? PH_PUSH_ID : PH_OPEN;
                    if (printLog) {
                        logger.info("[H3-RCV-FRAME] ch=" + channelId + " UNI-STREAM type=" + Http3StreamType.name(parser.streamType) + " stream=" + parser.streamId);
                    }
                }
                case PH_PUSH_ID -> {
                    if (!readVarint(parser, input)) {
                        // An incomplete integer at the end of the stream is judged by endStream.
                        break;
                    }
                    parser.pushId = Arrays.copyOf(parser.varint, parser.varintNeed);
                    parser.phase = PH_OPEN;
                }
                case PH_OPEN -> {
                    if (!dst.hasSlot()) {
                        return false;
                    }
                    int pushIdLength = parser.pushId.length;
                    dst.offerMessage(new Http3Frame(Http3Frame.STREAM_OPEN, parser.streamId, parser.streamType, parser.pushId, 0, pushIdLength, false));
                    parser.phase = Http3StreamType.isFramed(parser.streamType) ? PH_FRAME_TYPE : PH_RAW;
                }
                case PH_RAW -> {
                    int readable = input.readableBytes();
                    if (readable == 0) {
                        break;
                    }
                    if (!dst.hasSlot()) {
                        return false;
                    }
                    byte[] bytes = new byte[readable];
                    input.getBytes(0, bytes, 0, readable);
                    consume(input, readable);
                    boolean fin = flush;
                    dst.offerMessage(new Http3Frame(Http3Frame.RAW, parser.streamId, parser.streamType, bytes, 0, readable, fin));
                    if (fin) {
                        parser.ended = true;
                        return true;
                    }
                }
                case PH_FRAME_TYPE -> {
                    if (!readVarint(parser, input)) {
                        // An incomplete integer at the end of the stream is judged by endStream.
                        break;
                    }
                    long type = varintValue(parser);
                    String name = Http3FrameType.name(type);
                    if (!Http3FrameType.allowedOn(type, parser.streamType)) {
                        throw new HttpProtocolConnectionException(Http3ErrorCode.H3_FRAME_UNEXPECTED, "HTTP/3: " + name + " frame is not allowed on a " + Http3StreamType.name(parser.streamType) + " stream");
                    }
                    parser.frameType = type;
                    parser.phase = PH_FRAME_LEN;
                }
                case PH_FRAME_LEN -> {
                    if (!readVarint(parser, input)) {
                        // An incomplete integer at the end of the stream is judged by endStream.
                        break;
                    }
                    this.beginPayload(parser, varintValue(parser));
                }
                case PH_PAYLOAD -> {
                    int want = (int) Math.min(input.readableBytes(), parser.frameLength - parser.payloadRead);
                    if (want > 0) {
                        ensurePayload(parser, parser.payloadRead + want);
                        input.getBytes(0, parser.payload, parser.payloadRead, want);
                        consume(input, want);
                        parser.payloadRead += want;
                    }
                    if (parser.payloadRead < parser.frameLength) {
                        // An incomplete payload at the end of the stream is judged by endStream.
                        break;
                    }
                    if (!dst.hasSlot()) {
                        return false;
                    }
                    boolean fin = flush && input.readableBytes() == 0;
                    int count = parser.payloadRead;
                    byte[] bytes = parser.payload;
                    parser.payload = null;
                    parser.payloadRead = 0;
                    parser.phase = PH_FRAME_TYPE;
                    dst.offerMessage(new Http3Frame(parser.frameType, parser.streamId, parser.streamType, bytes, 0, count, fin));
                    logFrame(channelId, printLog, parser.frameType, parser.streamId, fin, count);
                    if (fin) {
                        parser.ended = true;
                        return true;
                    }
                }
                case PH_DATA -> {
                    long left = parser.frameLength - parser.emitted - parser.payloadRead;
                    int available = (int) Math.min(input.readableBytes(), left);
                    if (available < left && !flush) {
                        // Small pieces of a large DATA frame wait until a full batch has arrived.
                        available = Math.min(available, DATA_BATCH_SIZE - parser.payloadRead);
                    }
                    if (available > 0) {
                        ensurePayload(parser, parser.payloadRead + available);
                        input.getBytes(0, parser.payload, parser.payloadRead, available);
                        consume(input, available);
                        parser.payloadRead += available;
                    }
                    boolean frameEnd2 = parser.emitted + parser.payloadRead == parser.frameLength;
                    if (parser.payloadRead > 0 && (flush || frameEnd2 || parser.payloadRead >= DATA_BATCH_SIZE)) {
                        if (!dst.hasSlot()) {
                            return false;
                        }
                        boolean fin = flush && frameEnd2 && input.readableBytes() == 0;
                        int count = parser.payloadRead;
                        byte[] bytes = parser.payload;
                        parser.payload = null;
                        parser.payloadRead = 0;
                        parser.emitted += count;
                        if (frameEnd2) {
                            parser.phase = PH_FRAME_TYPE;
                        }
                        dst.offerMessage(new Http3Frame(Http3FrameType.DATA, parser.streamId, parser.streamType, bytes, 0, count, fin));
                        logFrame(channelId, printLog, Http3FrameType.DATA, parser.streamId, fin, count);
                        if (fin) {
                            parser.ended = true;
                            return true;
                        }
                    }
                }
                default -> {
                    int count = (int) Math.min(input.readableBytes(), parser.remaining);
                    consume(input, count);
                    parser.remaining -= count;
                    if (parser.remaining == 0) {
                        parser.phase = PH_FRAME_TYPE;
                    }
                }
            }

            if (input.readableBytes() == 0) {
                if (parser.phase == PH_PAYLOAD && parser.payloadRead == parser.frameLength) {
                    // A frame without payload is complete as soon as its length has been read.
                    continue;
                }
                if (parser.phase == PH_OPEN) {
                    // The stream type (and Push ID) is complete: announce the stream now, one buffer at a time may arrive.
                    continue;
                }
                if (!flush) {
                    return true;
                }
                return this.endStream(parser, dst, channelId, printLog);
            }
        }
    }

    /** Checks the announced length and selects how the payload of the frame is received. */
    private void beginPayload(StreamParser parser, long length) {
        long type = parser.frameType;
        if (!Http3FrameType.isKnown(type)) {
            // Reserved and unknown frame types carry nothing this endpoint has to interpret.
            parser.remaining = length;
            parser.phase = PH_SKIP;
            return;
        }

        // DATA is streamed, every other known frame has to be buffered as a whole.
        long limit = Http3FrameType.isControlOnly(type) ? MAX_CONTROL_FRAME_SIZE : type == Http3FrameType.DATA ? Long.MAX_VALUE : this.headerBlockLimit;
        if (length > limit) {
            throw new HttpProtocolConnectionException(Http3ErrorCode.H3_FRAME_ERROR, "HTTP/3: " + Http3FrameType.name(type) + " frame of " + length + " bytes exceeds the limit of " + limit);
        }

        parser.frameLength = length;
        parser.payload = null;
        parser.payloadRead = 0;
        parser.emitted = 0;
        parser.phase = type == Http3FrameType.DATA && length > 0 ? PH_DATA : PH_PAYLOAD;
    }

    /**
     * Ends a stream whose last byte has been consumed.
     * @return {@code false} when the output queue has no slot for the remaining events
     */
    private boolean endStream(StreamParser parser, ProtoSndQueue<Http3Frame> dst, long channelId, boolean printLog) throws Throwable {
        if (this.localClosing) {
            // The application stopped reading; the stream is abandoned, not finished.
            parser.ended = true;
            return true;
        }

        switch (parser.phase) {
            case PH_STREAM_TYPE, PH_PUSH_ID -> {
                // RFC 9114 Section 6.2: a peer may close or reset a unidirectional stream
                // before its type or Push ID has been received.
                parser.ended = true;
                return true;
            }
            case PH_OPEN -> {
                if (!dst.hasSlot()) {
                    return false;
                }
                int pushIdLength = parser.pushId.length;
                dst.offerMessage(new Http3Frame(Http3Frame.STREAM_OPEN, parser.streamId, parser.streamType, parser.pushId, 0, pushIdLength, false));
                parser.phase = Http3StreamType.isFramed(parser.streamType) ? PH_FRAME_TYPE : PH_RAW;
            }
            case PH_FRAME_TYPE, PH_FRAME_LEN, PH_RAW -> {
                if (parser.varintRead > 0) {
                    throw truncated(parser, "frame header");
                }
            }
            case PH_DATA -> {
                // Bytes that were held back for batching are still handed over before the error.
                int count = parser.payloadRead;
                if (count > 0) {
                    if (!dst.hasSlot()) {
                        return false;
                    }
                    byte[] bytes = parser.payload;
                    parser.payload = null;
                    parser.payloadRead = 0;
                    parser.emitted += count;
                    dst.offerMessage(new Http3Frame(Http3FrameType.DATA, parser.streamId, parser.streamType, bytes, 0, count, false));
                    logFrame(channelId, printLog, Http3FrameType.DATA, parser.streamId, false, count);
                }
                throw truncated(parser, "DATA frame");
            }
            default -> throw truncated(parser, Http3FrameType.name(parser.frameType) + " frame");
        }

        if (!dst.hasSlot()) {
            return false;
        }
        dst.offerMessage(new Http3Frame(Http3Frame.END_OF_STREAM, parser.streamId, parser.streamType, null, 0, 0, true));
        if (printLog) {
            logger.info("[H3-RCV-FRAME] ch=" + channelId + " END_OF_STREAM stream=" + parser.streamId + " type=" + Http3StreamType.name(parser.streamType));
        }
        parser.ended = true;
        return true;
    }

    private static HttpProtocolConnectionException truncated(StreamParser parser, String where) {
        return new HttpProtocolConnectionException(Http3ErrorCode.H3_FRAME_ERROR, "HTTP/3: stream " + parser.streamId + " ended inside a " + where);
    }

    /** Reads more bytes of the variable-length integer the parser is waiting for. */
    private static boolean readVarint(StreamParser parser, ByteBuf input) {
        int readable = input.readableBytes();
        if (parser.varintRead == 0) {
            if (readable == 0) {
                return false;
            }
            parser.varintNeed = 1 << ((input.getByte(0) & 0xFF) >>> 6);
        }
        int count = Math.min(readable, parser.varintNeed - parser.varintRead);
        if (count > 0) {
            input.getBytes(0, parser.varint, parser.varintRead, count);
            consume(input, count);
            parser.varintRead += count;
        }
        if (parser.varintRead < parser.varintNeed) {
            return false;
        }
        parser.varintRead = 0;
        return true;
    }

    private static long varintValue(StreamParser parser) {
        long value = parser.varint[0] & 0x3F;
        for (int i = 1; i < parser.varintNeed; i++) {
            value = (value << 8) | (parser.varint[i] & 0xFF);
        }
        return value;
    }

    /** Grows the payload buffer of the parser to the requested size. */
    private static void ensurePayload(StreamParser parser, int size) {
        if (parser.payload != null && parser.payload.length >= size) {
            return;
        }
        long grown = Math.min(parser.frameLength, Math.max(size, parser.payload == null ? 1024 : parser.payload.length * 2));
        parser.payload = parser.payload == null ? new byte[(int) grown] : Arrays.copyOf(parser.payload, (int) grown);
    }

    private static void consume(ByteBuf input, int count) {
        input.skipReadableBytes(count);
        input.markReader();
    }

    private static void logFrame(long channelId, boolean printLog, long type, long streamId, boolean fin, int length) {
        if (printLog) {
            logger.info("[H3-RCV-FRAME] ch=" + channelId + " " + Http3FrameType.name(type) + " stream=" + streamId + " fin=" + fin + " len=" + length);
        }
    }

    @Override
    public void onClose(ProtoContext context) {
        this.fallbackMeta.clear();
        this.parsers.clear();
        this.closeCompletion = null;
    }

    /** 一个 stream 的解码状态。 */
    private static final class StreamParser {
        final long streamId;
        /** 所在 stream 的类型，取值见 {@link Http3StreamType}；单向 stream 的类型读到之前没有意义。 */
        long    streamType;
        int     phase;
        /** 正在读取的可变长整数。 */
        byte[]  varint     = new byte[8];
        int     varintRead;
        int     varintNeed = 1;
        /** push stream 的 Push ID。 */
        byte[]  pushId     = new byte[0];
        long    frameType;
        long    frameLength;
        /** 已暂存但尚未输出的负载。 */
        byte[]  payload;
        int     payloadRead;
        /** DATA frame 中已经输出的字节数。 */
        long    emitted;
        /** 丢弃中的 frame 剩余字节数。 */
        long    remaining;
        boolean ended;

        StreamParser(long streamId, boolean uni) {
            this.streamId = streamId;
            this.phase = uni ? PH_STREAM_TYPE : PH_FRAME_TYPE;
            this.streamType = uni ? -4L : Http3StreamType.REQUEST;
        }
    }
}
