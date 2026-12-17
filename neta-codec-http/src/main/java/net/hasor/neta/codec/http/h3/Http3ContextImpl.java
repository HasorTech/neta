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
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Supplier;
import net.hasor.cobble.concurrent.future.BasicFuture;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.concurrent.future.Futures;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.ProtoBuildContext;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.SoChannel;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.QuicVarInt;
import net.hasor.neta.codec.http.*;

/**
 * 一条 HTTP/3 连接的协议状态，对应 RFC 9114 第 5.2 节、第 6.2 节、第 7.2.3 节到第 7.2.7 节和 RFC 9204 第 4.2 节。
 * <p>
 * HTTP/3 的 QPACK 动态表、settings 和 control stream 都属于连接而不是 stream，所以每个 QUIC 连接只有一个实例。
 * {@link Http3ConnectionHandler} 在连接激活时创建它，并让各个 stream 通过 {@link Http3Context} 共享同一个实例。
 * <p>
 * <b>连接层负责的事</b>
 * <ul>
 * <li>对端 SETTINGS：必须是 control stream 的第一个 frame，之后不能再有；保存对端的 limits 并据此配置本端的 QPACK 编码器。</li>
 * <li>GOAWAY：标识类型和单调性；MAX_PUSH_ID：只能由客户端发送且不能减小；CANCEL_PUSH：Push ID 必须是承诺过的。</li>
 * <li>关键单向 stream：control stream、QPACK encoder/decoder stream 只能各有一条，被关闭或重置是连接错误。</li>
 * <li>QPACK 指令流的收发；字段区段被 QPACK 阻塞的 stream 在指令到达后被重新唤醒。</li>
 * <li>服务端推送的 Push ID 分配、承诺记录，以及客户端对 PUSH_PROMISE 的校验。</li>
 * <li>协议错误：{@link #fail} 记录错误并以对应的应用层错误码关闭连接。</li>
 * </ul>
 * <p>
 * 连接状态由多个 stream 管线线程并发访问：状态修改在实例锁内完成，对 QUIC 通道的写操作和唤醒都在锁外进行。
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 * @see Http3Context
 * @see Http3ConnectionHandler
 */
final class Http3ContextImpl implements Http3Context {
    private static final Logger                              logger            = Logger.getLogger(Http3ContextImpl.class);
    /** 本端的 control stream。 */
    static final         int                                 CONTROL_STREAM    = 0;
    /** 本端的 QPACK encoder stream。 */
    static final         int                                 ENCODER_STREAM    = 1;
    /** 本端的 QPACK decoder stream。 */
    static final         int                                 DECODER_STREAM    = 2;
    /** 三种本地单向 stream 的 stream type，也就是各自写出的第一段数据。 */
    private static final byte[][]                            STREAM_TYPES      = { { 0x00 }, { 0x02 }, { 0x03 } };
    private static final String[]                            STREAM_NAMES      = { "control", "QPACK encoder", "QPACK decoder" };
    private static final long                                NO_ID             = -1L;
    private final        boolean                             serverMode;
    private final        Http3Settings                       localSettings;
    /** 对端的 settings；SETTINGS 到达之前是协议默认值。 */
    private static final Http3Settings                       DEFAULT_REMOTE    = new Http3Settings();
    private              Http3Settings                       remoteSettings;
    private final        QpackEncoder                        qpackEncoder;
    private final        QpackDecoder                        qpackDecoder;
    /** 字段区段正在等待 QPACK 动态表的 stream 管线，键是 channel ID。 */
    private final        Map<Long, Wake>                     blocked           = new HashMap<>();
    private final        QuicChannel                         quic;
    private final        BiConsumer<ProtoBuildContext, Long> pushInitializer;
    /** 本端单向 stream 的写出通道；脱离 QUIC 连接单独运行时为 {@code null}。 */
    private              Transport                           transport;
    private              boolean                             started;
    private              boolean                             closed;
    private              HttpProtocolException               failure;
    private              long                                peerControlStream = NO_ID;
    private              long                                peerEncoderStream = NO_ID;
    private              long                                peerDecoderStream = NO_ID;
    private final        BasicFuture<Void>                   peerSettings      = new BasicFuture<>();
    /** 目前见到的最大的请求 stream ID；还没有请求时为 -1。 */
    private              long                                lastRequestStream = NO_ID;
    /** 对端 GOAWAY 中的标识；没有收到过时为 -1。 */
    private              long                                goAwayId          = NO_ID;
    /** 本端已经发出的 GOAWAY 标识；没有发送过时为 -1。 */
    private              long                                sentGoAwayId      = NO_ID;
    /** 客户端允许的最大 Push ID；没有发送或收到 MAX_PUSH_ID 时为 -1。 */
    private              long                                maxPushId         = NO_ID;
    /** 服务端下一个可以分配的 Push ID。 */
    private              long                                nextPushId;
    /** 服务端：承诺过的 Push ID；客户端：push stream 头里出现过的 Push ID。 */
    private final        Set<Long>                           promised          = new HashSet<>();
    /** 客户端：收到的承诺。 */
    private final        Map<Long, Promise>                  promises          = new HashMap<>();

    Http3ContextImpl(boolean serverMode, Http3Settings localSettings, Transport transport) {
        this(serverMode, localSettings, transport, null, null);
    }

    Http3ContextImpl(boolean serverMode, Http3Settings localSettings, QuicChannel quic, BiConsumer<ProtoBuildContext, Long> pushInitializer) {
        this(serverMode, localSettings, null, quic, pushInitializer);
    }

    private Http3ContextImpl(boolean serverMode, Http3Settings localSettings, Transport transport, QuicChannel quic, BiConsumer<ProtoBuildContext, Long> pushInitializer) {
        this.serverMode = serverMode;
        this.localSettings = localSettings != null ? new Http3Settings(localSettings) : Http3Settings.defaultLocalSettings(serverMode);
        this.quic = quic;
        this.pushInitializer = pushInitializer;
        this.transport = quic != null ? new QuicTransport(quic, this::fail) : transport;

        int capacity = (int) Math.min(Integer.MAX_VALUE, this.localSettings.qpackMaxTableCapacity());
        this.qpackDecoder = new QpackDecoder(capacity, this.localSettings.localMaxFieldSectionSize());
        this.qpackDecoder.setBlockedStreamsLimit((int) Math.min(Integer.MAX_VALUE, this.localSettings.qpackBlockedStreams()));
        // Until the peer's SETTINGS arrive the peer allows no dynamic table, so only static references are used.
        this.qpackEncoder = new QpackEncoder(0, true);
    }

    /**
     * 返回 {@code context} 所在 stream 管线所属的连接状态，并把它登记到这个管线。
     * <p>
     * 连接管线上没有 {@link Http3ContextImpl} 时（单独测试编解码器、虚拟通道），管线使用一个私有的实例：
     * 没有控制流，QPACK 只用静态表和 Huffman。
     */
    static Http3ContextImpl resolve(ProtoContext context, boolean serverMode, Http3Settings localSettings) {
        if (context.context(Http3Context.class) instanceof Http3ContextImpl attached) {
            return attached;
        }

        SoChannel<?> channel = context.getChannel();
        if (channel instanceof QuicStreamChannel stream && stream.getParent() != null && stream.getParent().findProtoContext(Http3Context.class) instanceof Http3ContextImpl connection) {
            context.context(Http3Context.class, connection);
            return connection;
        }

        Http3ContextImpl standalone = new Http3ContextImpl(serverMode, localSettings, null);
        context.context(Http3Context.class, standalone);
        return standalone;
    }

    /**
     * 打开本端的 control stream 并发送 SETTINGS，随后打开 QPACK encoder stream 和 decoder stream。
     * <p>
     * 连接管线上由框架在激活时调用；重复调用没有效果。
     */
    void start() {
        Transport transport;
        byte[] settings;
        synchronized (this) {
            if (this.started || this.transport == null || this.failure != null) {
                return;
            }
            this.started = true;
            transport = this.transport;
            settings = settingsFrame(this.localSettings);
        }
        try {
            for (int kind = 0; kind < STREAM_TYPES.length; kind++) {
                transport.open(kind);
            }
            transport.write(CONTROL_STREAM, settings);
        } catch (RuntimeException e) {
            this.fail(new HttpProtocolConnectionException(Http3ErrorCode.H3_STREAM_CREATION_ERROR, "HTTP/3: cannot open the control stream or the QPACK streams", e));
        }
    }

    /**
     * 记录一个连接级或 stream 级的协议错误，并以其中的错误码关闭连接。
     * <p>
     * 已经失败的连接再报告错误不会有效果，第一个错误被保留。
     */
    void fail(HttpProtocolException error) {
        Transport transport;
        List<Wake> wakeups;
        synchronized (this) {
            if (this.failure != null || error == null) {
                return;
            }
            this.failure = error;
            this.closed = true;
            transport = this.transport;
            this.transport = null;
            wakeups = new ArrayList<>(this.blocked.values());
            this.blocked.clear();
            this.releaseQpack();
        }
        if (!this.isReady()) {
            this.peerSettings.failed(error);
        }
        logger.warn("HTTP/3 connection failed, " + Http3ErrorCode.name(error.errorCode()) + ": " + error.getMessage());
        // Streams waiting for QPACK state observe the failure on their next pass.
        for (Wake wakeup : wakeups) {
            wakeup.wake();
        }
        if (transport != null) {
            transport.close(error.errorCode(), error.getMessage());
        }
    }

    /** 连接关闭：释放 QPACK 状态。之后的协议数据不再处理。 */
    void shutdown() {
        synchronized (this) {
            if (this.closed) {
                return;
            }
            this.closed = true;
            this.transport = null;
            this.blocked.clear();
            this.releaseQpack();
        }
        if (!this.isReady()) {
            this.peerSettings.failed(new HttpProtocolStateException("HTTP/3 connection closed before SETTINGS"));
        }
    }

    private void releaseQpack() {
        this.qpackEncoder.release();
        this.qpackDecoder.release();
    }

    // ========================= Http3Context =========================

    private Http3Settings remoteSettings() {
        return this.remoteSettings != null ? this.remoteSettings : DEFAULT_REMOTE;
    }

    @Override
    public Future<Void> whenPeerSettingsReceived() {
        BasicFuture<Void> waiter = new BasicFuture<>();
        this.peerSettings.onFinal(f -> {
            if (f.getCause() == null) {
                waiter.completed(null);
            } else {
                waiter.failed(f.getCause());
            }
        });
        return waiter;
    }

    @Override
    public boolean isReady() {
        synchronized (this) {
            return this.remoteSettings != null;
        }
    }

    @Override
    public boolean isServer() {
        return this.serverMode;
    }

    @Override
    public boolean isClient() {
        return !this.serverMode;
    }

    @Override
    public long lastStreamId() {
        synchronized (this) {
            return Math.max(0, this.lastRequestStream);
        }
    }

    @Override
    public long maxFieldSectionSize() {
        synchronized (this) {
            return this.remoteSettings().maxFieldSectionSize();
        }
    }

    @Override
    public long qpackMaxTableCapacity() {
        synchronized (this) {
            return this.remoteSettings().qpackMaxTableCapacity();
        }
    }

    @Override
    public long qpackBlockedStreams() {
        synchronized (this) {
            return this.remoteSettings().qpackBlockedStreams();
        }
    }

    boolean acceptsExtendedConnect() {
        return this.localSettings.enableConnectProtocol();
    }

    @Override
    public boolean enableConnectProtocol() {
        synchronized (this) {
            return this.remoteSettings().enableConnectProtocol();
        }
    }

    @Override
    public long goAwayId() {
        synchronized (this) {
            return this.goAwayId;
        }
    }

    @Override
    public HttpProtocolException failure() {
        synchronized (this) {
            return this.failure;
        }
    }

    @Override
    public boolean isFailed() {
        synchronized (this) {
            return this.failure != null;
        }
    }

    @Override
    public long sentGoAwayId() {
        synchronized (this) {
            return this.sentGoAwayId;
        }
    }

    /** 记录一个请求 stream，{@link #lastStreamId()} 据此增长。 */
    void requestStream(long streamId) {
        synchronized (this) {
            if (streamId > this.lastRequestStream) {
                this.lastRequestStream = streamId;
            }
        }
    }

    // ========================= 入站：单向 stream =========================

    /**
     * 对端发起的单向 stream 类型已确定，见 RFC 9114 第 6.2 节。
     * @param frame {@code STREAM_OPEN} frame，push stream 的负载是 Push ID
     */
    void streamOpened(Http3Frame frame) {
        long streamId = frame.streamId();
        long streamType = frame.streamType();
        synchronized (this) {
            this.ensureAlive();
            if (streamType == Http3StreamType.CONTROL) {
                if (this.peerControlStream != NO_ID) {
                    throw creationError("a second control stream " + streamId);
                }
                this.peerControlStream = streamId;
            } else if (streamType == Http3StreamType.QPACK_ENCODER) {
                if (this.peerEncoderStream != NO_ID) {
                    throw creationError("a second QPACK encoder stream " + streamId);
                }
                this.peerEncoderStream = streamId;
            } else if (streamType == Http3StreamType.QPACK_DECODER) {
                if (this.peerDecoderStream != NO_ID) {
                    throw creationError("a second QPACK decoder stream " + streamId);
                }
                this.peerDecoderStream = streamId;
            } else if (streamType == Http3StreamType.PUSH) {
                this.pushStreamOpened(frame);
            }
            // Reserved and unknown stream types carry nothing to interpret; their data is discarded.
        }
    }

    private void pushStreamOpened(Http3Frame frame) {
        if (this.serverMode) {
            throw creationError("a push stream " + frame.streamId() + " from a client");
        }
        long pushId = frame.id();
        if (pushId < 0) {
            throw frameError("push stream " + frame.streamId() + " without a Push ID");
        }
        if (pushId > this.maxPushId) {
            throw new HttpProtocolConnectionException(Http3ErrorCode.H3_ID_ERROR, "HTTP/3: push stream " + frame.streamId() + " references push ID " + pushId + ", which is not allowed (" + this.describeMaxPushId() + ")");
        }
        if (!this.promised.add(pushId)) {
            throw new HttpProtocolConnectionException(Http3ErrorCode.H3_ID_ERROR, "HTTP/3: push ID " + pushId + " is used by more than one push stream");
        }
    }

    /**
     * 不按 frame 解析的单向 stream 上的一段数据：QPACK encoder stream 或 decoder stream 上的指令。
     * 保留类型和未知类型 stream 上的数据被丢弃。
     */
    void rawData(Http3Frame frame) {
        byte[] encoderBytes = null;
        List<Wake> wakeups = null;
        synchronized (this) {
            this.ensureAlive();
            long streamType = frame.streamType();
            if (streamType == Http3StreamType.QPACK_ENCODER) {
                this.qpackDecoder.receiveEncoderStream(frame.payload(), frame.payloadOffset(), frame.payloadLength());
                if (!this.blocked.isEmpty()) {
                    wakeups = new ArrayList<>(this.blocked.values());
                }
            } else if (streamType == Http3StreamType.QPACK_DECODER) {
                this.qpackEncoder.receiveDecoderStream(frame.payload(), frame.payloadOffset(), frame.payloadLength());
                encoderBytes = this.qpackEncoder.takeInstructions();
            }
        }
        this.send(ENCODER_STREAM, encoderBytes);
        this.wake(wakeups);
    }

    /**
     * 对端的单向 stream 正常结束。control stream 和两种 QPACK stream 不允许结束，
     * 见 RFC 9114 第 6.2.1 节和 RFC 9204 第 4.2 节。
     * @param streamType 结束的 stream 类型；类型还没有读到时没有意义
     */
    void streamEnded(long streamId, long streamType) {
        synchronized (this) {
            if (this.connectionClosing()) {
                return;
            }
            this.ensureAlive();
            if (Http3StreamType.isCritical(streamType)) {
                throw criticalClosed(streamType, streamId);
            }
        }
    }

    /**
     * 对端的 stream 在结束之前被重置，或者本端放弃读取。关键 stream 被重置同样属于连接错误；
     * 类型还没有读到就被重置的单向 stream 必须被容忍。
     */
    void streamAbandoned(long streamId, long streamType) {
        synchronized (this) {
            if (this.connectionClosing()) {
                return;
            }
            if (this.failure == null && Http3StreamType.isCritical(streamType)) {
                throw criticalClosed(streamType, streamId);
            }
        }
    }

    private boolean connectionClosing() {
        return this.closed || (this.quic != null && this.quic.isClose());
    }

    private static HttpProtocolConnectionException creationError(String what) {
        return new HttpProtocolConnectionException(Http3ErrorCode.H3_STREAM_CREATION_ERROR, "HTTP/3: the peer opened " + what);
    }

    private static HttpProtocolConnectionException criticalClosed(long streamType, long streamId) {
        String name;
        if (streamType == Http3StreamType.CONTROL) {
            name = "control";
        } else if (streamType == Http3StreamType.QPACK_ENCODER) {
            name = "QPACK encoder";
        } else {
            name = "QPACK decoder";
        }
        return new HttpProtocolConnectionException(Http3ErrorCode.H3_CLOSED_CRITICAL_STREAM, "HTTP/3: the peer closed or reset its " + name + " stream " + streamId);
    }

    private static HttpProtocolConnectionException frameError(String message) {
        return new HttpProtocolConnectionException(Http3ErrorCode.H3_FRAME_ERROR, "HTTP/3: " + message);
    }

    // ========================= 入站：control stream =========================

    /**
     * 处理对端 control stream 上的一个 frame。SETTINGS 必须是第一个 frame；
     * GOAWAY、CANCEL_PUSH 通过 {@link Http3GoawayEvent}、{@link Http3CancelPushEvent} 通知下游。
     * @throws Throwable 事件投递失败
     */
    void controlFrame(ProtoContext context, Http3Frame frame) throws Throwable {
        long type = frame.type();
        if (type == Http3FrameType.SETTINGS) {
            synchronized (this) {
                this.ensureAlive();
                this.receiveSettings(frame);
            }
            // Application callbacks may open streams. Run them outside the connection lock.
            this.peerSettings.completed(null);
            return;
        }

        Http3GoawayEvent goAway = null;
        Http3CancelPushEvent cancelPush = null;
        synchronized (this) {
            this.ensureAlive();
            if (this.remoteSettings == null) {
                throw new HttpProtocolConnectionException(Http3ErrorCode.H3_MISSING_SETTINGS, "HTTP/3: the first frame of the control stream must be SETTINGS, not " + Http3FrameType.name(type));
            }

            if (type == Http3FrameType.GOAWAY) {
                long id = exactId(frame, "GOAWAY");
                if (!this.serverMode && (id & 0x03) != 0) {
                    throw new HttpProtocolConnectionException(Http3ErrorCode.H3_ID_ERROR, "HTTP/3: GOAWAY carries " + id + ", which is not a client-initiated bidirectional stream ID");
                }
                if (this.goAwayId != NO_ID && id > this.goAwayId) {
                    throw new HttpProtocolConnectionException(Http3ErrorCode.H3_ID_ERROR, "HTTP/3: GOAWAY identifier " + id + " is greater than the previously received " + this.goAwayId);
                }
                this.goAwayId = id;
                goAway = new Http3GoawayEvent(id, 0, null);
            } else if (type == Http3FrameType.MAX_PUSH_ID) {
                long id = exactId(frame, "MAX_PUSH_ID");
                if (!this.serverMode) {
                    throw frameUnexpected("a client must not receive a MAX_PUSH_ID frame");
                }
                if (id < this.maxPushId) {
                    throw new HttpProtocolConnectionException(Http3ErrorCode.H3_ID_ERROR, "HTTP/3: MAX_PUSH_ID " + id + " is smaller than the previously received " + this.maxPushId);
                }
                this.maxPushId = id;
            } else if (type == Http3FrameType.CANCEL_PUSH) {
                long pushId = exactId(frame, "CANCEL_PUSH");
                if (this.serverMode) {
                    if (!this.promised.remove(pushId)) {
                        throw new HttpProtocolConnectionException(Http3ErrorCode.H3_ID_ERROR, "HTTP/3: CANCEL_PUSH for push ID " + pushId + ", which has not been promised");
                    }
                } else {
                    if (pushId > this.maxPushId) {
                        throw new HttpProtocolConnectionException(Http3ErrorCode.H3_ID_ERROR, "HTTP/3: CANCEL_PUSH for push ID " + pushId + ", which is not allowed (" + this.describeMaxPushId() + ")");
                    }
                    this.promises.remove(pushId);
                }
                cancelPush = new Http3CancelPushEvent(frame.streamId(), pushId);
            } else if (type == Http3FrameType.PUSH_PROMISE) {
                throw frameUnexpected("a PUSH_PROMISE frame on the control stream");
            }
            // Reserved and unknown frame types are ignored.
        }

        if (goAway != null) {
            context.fireEventRcv(Http3GoawayEvent.class, goAway);
        } else if (cancelPush != null) {
            context.fireEventRcv(Http3CancelPushEvent.class, cancelPush);
        }
    }

    private String describeMaxPushId() {
        return this.maxPushId == NO_ID ? "no MAX_PUSH_ID frame was received" : "MAX_PUSH_ID is " + this.maxPushId;
    }

    /** 负载必须恰好是一个可变长整数的 frame，见 RFC 9114 第 10.8 节。 */
    private static long exactId(Http3Frame frame, String name) {
        long id = frame.id();
        if (id < 0 || frame.idLength() != frame.payloadLength()) {
            throw frameError(name + " frame payload is not exactly one variable-length integer");
        }
        return id;
    }

    private static HttpProtocolConnectionException frameUnexpected(String what) {
        return new HttpProtocolConnectionException(Http3ErrorCode.H3_FRAME_UNEXPECTED, "HTTP/3: received " + what);
    }

    private void receiveSettings(Http3Frame frame) {
        if (this.remoteSettings != null) {
            throw frameUnexpected("a second SETTINGS frame on the control stream");
        }

        byte[] payload = frame.payload();
        int position = frame.payloadOffset();
        int end = position + frame.payloadLength();
        Http3Settings settings = new Http3Settings();
        while (position < end) {
            long id;
            long value;
            try {
                long[] identifier = QuicVarInt.decode(payload, position);
                position += identifier[1];
                if (position >= end) {
                    throw frameError("SETTINGS frame ends in the middle of a setting");
                }
                long[] settingValue = QuicVarInt.decode(payload, position);
                position += settingValue[1];
                id = identifier[0];
                value = settingValue[0];
            } catch (IllegalArgumentException e) {
                throw frameError("SETTINGS frame ends in the middle of a setting");
            }
            if (Http3Settings.isHttp2Reserved(id)) {
                throw new HttpProtocolConnectionException(Http3ErrorCode.H3_SETTINGS_ERROR, "HTTP/3: setting 0x" + Long.toHexString(id) + " was reserved in HTTP/2 and must not be sent");
            }
            if (id == Http3Settings.SETTINGS_ENABLE_CONNECT_PROTOCOL && value > 1) {
                throw new HttpProtocolConnectionException(Http3ErrorCode.H3_SETTINGS_ERROR, "HTTP/3: SETTINGS_ENABLE_CONNECT_PROTOCOL must be 0 or 1, not " + value);
            }
            // A repeated setting identifier is tolerated, the last value wins. Unknown settings are ignored.
            settings.applySetting(id, value);
        }

        this.remoteSettings = settings;
        // SETTINGS_QPACK_BLOCKED_STREAMS of the peer limits how many streams our ENCODER may leave blocked;
        // the limit of our own decoder is the local setting and does not change.
        this.qpackEncoder.configure((int) Math.min(Integer.MAX_VALUE, settings.qpackMaxTableCapacity()), (int) Math.min(Integer.MAX_VALUE, settings.qpackBlockedStreams()));
    }

    // ========================= 入站：QPACK 字段区段 =========================

    /**
     * 解码请求 stream 或 push stream 上的一个字段区段。
     *
     * @param context 当前 stream 管线的上下文，字段区段被阻塞时用它唤醒这条管线
     * @param streamId 携带字段区段的 QUIC stream ID
     * @param sink 字段校验回调，{@code null} 表示不校验
     * @param headerBlock 承载结果的字段对象的工厂，例如 {@code LastHttpHeaders} 或 {@code TrailerHttpHeaders}
     * @return 解码后的字段；所需的动态表条目还没有到达时返回 {@code null}
     */
    HttpHeaders decodeSection(ProtoContext context, long streamId, byte[] data, int offset, int length, QpackDecoder.FieldSink sink, Supplier<DefaultHttpHeaders> headerBlock) {
        try {
            synchronized (this) {
                this.ensureAlive();
                return this.decodeSectionLocked(context, streamId, data, offset, length, sink, headerBlock);
            }
        } finally {
            // A rejected field section may also produce an acknowledgment or cancellation.
            this.flushQpack();
        }
    }

    /** 重试前先撤销上一次等待，只有仍然缺少动态表条目时才重新登记。 */
    private HttpHeaders decodeSectionLocked(ProtoContext context, long streamId, byte[] data, int offset, int length, //
            QpackDecoder.FieldSink sink, Supplier<DefaultHttpHeaders> headerBlock) {
        this.blocked.remove(channelId(context));
        HttpHeaders headers;
        try {
            headers = this.qpackDecoder.decodeSection(streamId, data, offset, length, sink, headerBlock);
        } catch (HttpHeaderTooLargeException tooLarge) {
            throw new HttpProtocolStreamException(streamId, Http3ErrorCode.H3_REQUEST_CANCELLED, tooLarge.getMessage(), tooLarge);
        }
        if (headers == null) {
            Wake wake = new Wake(context);
            this.blocked.put(wake.channelId, wake);
        }
        return headers;
    }

    /**
     * 客户端收到请求 stream 上的 PUSH_PROMISE，见 RFC 9114 第 4.6 节和第 7.2.5 节。
     *
     * @return 通知下游的事件；承诺的请求字段还在等待 QPACK 时返回 {@code null}
     */
    Http3PushPromiseEvent pushPromise(ProtoContext context, Http3Frame frame, QpackDecoder.FieldSink sink) {
        byte[] decoderBytes = null;
        try {
            synchronized (this) {
                this.ensureAlive();
                try {
                    return this.receivePromise(context, frame, sink);
                } finally {
                    decoderBytes = this.qpackDecoder.takeInstructions();
                }
            }
        } finally {
            this.send(DECODER_STREAM, decoderBytes);
        }
    }

    private Http3PushPromiseEvent receivePromise(ProtoContext context, Http3Frame frame, QpackDecoder.FieldSink sink) {
        long pushId = frame.id();
        long requestStreamId = frame.streamId();
        if (this.serverMode) {
            throw frameUnexpected("a PUSH_PROMISE frame on the server side");
        }
        if (pushId < 0) {
            throw frameError("PUSH_PROMISE frame without a Push ID");
        }
        if (pushId > this.maxPushId) {
            throw new HttpProtocolConnectionException(Http3ErrorCode.H3_ID_ERROR, "HTTP/3: PUSH_PROMISE carries push ID " + pushId + ", which is not allowed (" + this.describeMaxPushId() + ")");
        }

        int offset = frame.payloadOffset() + frame.idLength();
        HttpHeaders headers = this.decodeSectionLocked(context, requestStreamId, frame.payload(), offset, //
                frame.payloadLength() - frame.idLength(), sink, HttpObjectUtils::newHeaders);
        if (headers == null) {
            return null;
        }
        Promise existing = this.promises.get(pushId);
        List<String[]> fields = fieldList(headers);
        if (existing != null) {
            if (!existing.sameFields(fields)) {
                headers.release();
                throw new HttpProtocolConnectionException(Http3ErrorCode.H3_GENERAL_PROTOCOL_ERROR, "HTTP/3: push ID " + pushId + " is promised again with different request fields");
            }
        } else {
            this.promises.put(pushId, new Promise(fields));
        }
        return Http3PushPromiseEvent.received(requestStreamId, pushId, headers);
    }

    /** 一个 stream 在所有字段区段处理完之前被放弃：通知编码端它可以回收这个 stream 上的动态表引用。 */
    void cancelSection(ProtoContext context, long streamId) {
        byte[] decoderBytes = null;
        synchronized (this) {
            this.blocked.remove(channelId(context));
            if (this.failure == null && !this.closed) {
                this.qpackDecoder.cancelStream(streamId);
                decoderBytes = this.qpackDecoder.takeInstructions();
            }
        }
        this.send(DECODER_STREAM, decoderBytes);
    }

    // ========================= 出站 =========================

    /**
     * 为一个 stream 编码字段区段，按对端的 SETTINGS 使用动态表和 Huffman 编码。
     * 产生的 encoder stream 指令会立即写出。
     */
    byte[] encodeSection(long streamId, HttpHeaders headers) {
        byte[] section;
        byte[] encoderBytes;
        synchronized (this) {
            this.ensureAlive();
            section = this.qpackEncoder.encodeSection(streamId, headers);
            encoderBytes = this.qpackEncoder.takeInstructions();
        }
        this.send(ENCODER_STREAM, encoderBytes);
        return section;
    }

    @Override
    public void sendGoaway(long id) {
        if (id < 0 || id > (this.serverMode ? MAX_SERVER_GOAWAY : MAX_CLIENT_GOAWAY)) {
            throw new IllegalArgumentException("HTTP/3: invalid GOAWAY identifier: " + id);
        }
        Http3Frame frame = null;
        synchronized (this) {
            if (this.failure != null) {
                return;
            }
            if (this.sentGoAwayId != NO_ID) {
                if (id > this.sentGoAwayId) {
                    throw new IllegalArgumentException("HTTP/3: GOAWAY identifier " + id + " is greater than the previously sent " + this.sentGoAwayId);
                }
                if (id == this.sentGoAwayId) {
                    return;
                }
            }
            this.sentGoAwayId = id;
            frame = Http3Frame.goaway(id);
        }
        this.sendControl(frame);
    }

    @Override
    public void sendGoaway() {
        long id;
        synchronized (this) {
            id = this.serverMode ? Math.min(MAX_SERVER_GOAWAY, Math.max(0L, this.lastRequestStream)) : MAX_CLIENT_GOAWAY;
        }
        this.sendGoaway(id);
    }

    @Override
    public void sendMaxPushId(long id) {
        if (id < 0 || id > MAX_CLIENT_GOAWAY) {
            throw new IllegalArgumentException("HTTP/3: invalid MAX_PUSH_ID value: " + id);
        }
        Http3Frame frame;
        synchronized (this) {
            if (this.serverMode) {
                throw new HttpProtocolStateException("HTTP/3: only a client can send MAX_PUSH_ID");
            }
            if (this.failure != null) {
                return;
            }
            if (this.maxPushId != NO_ID && id < this.maxPushId) {
                throw new IllegalArgumentException("HTTP/3: MAX_PUSH_ID " + id + " is smaller than the previously sent " + this.maxPushId);
            }
            this.maxPushId = id;
            frame = Http3Frame.maxPushId(id);
        }
        this.sendControl(frame);
    }

    @Override
    public void cancelPush(long pushId) {
        if (pushId < 0) {
            throw new IllegalArgumentException("HTTP/3: invalid push ID: " + pushId);
        }
        Http3Frame frame;
        synchronized (this) {
            if (this.failure != null) {
                return;
            }
            if (this.serverMode) {
                this.promised.remove(pushId);
            } else {
                this.promises.remove(pushId);
            }
            frame = Http3Frame.cancelPush(pushId);
        }
        this.sendControl(frame);
    }

    @Override
    public long allocatePushId() {
        synchronized (this) {
            if (!this.serverMode) {
                throw new HttpProtocolStateException("HTTP/3: only a server can push");
            }
            if (this.sentGoAwayId != NO_ID) {
                throw new HttpProtocolStateException("HTTP/3: no new push can be promised after GOAWAY");
            }
            if (this.nextPushId > this.maxPushId) {
                throw new HttpProtocolStateException("HTTP/3: the client does not allow more server pushes, (" + this.describeMaxPushId() + ")");
            }
            long pushId = this.nextPushId++;
            this.promised.add(pushId);
            return pushId;
        }
    }

    @Override
    public Future<QuicStreamChannel> openPushStream(long pushId) {
        if (!this.serverMode || this.quic == null) {
            return Futures.buildFailed(new HttpProtocolStateException("HTTP/3: server push needs a server-side QUIC connection"));
        }
        if (pushId < 0 || pushId > MAX_CLIENT_GOAWAY) {
            return Futures.buildFailed(new IllegalArgumentException("HTTP/3: invalid push ID: " + pushId));
        }
        return this.quic.newUniStreamAsync(context -> this.pushInitializer.accept(context, pushId));
    }

    private void flushQpack() {
        byte[] encoderBytes;
        byte[] decoderBytes;
        synchronized (this) {
            if (this.failure != null || this.closed) {
                return;
            }
            encoderBytes = this.qpackEncoder.takeInstructions();
            decoderBytes = this.qpackDecoder.takeInstructions();
        }
        this.send(ENCODER_STREAM, encoderBytes);
        this.send(DECODER_STREAM, decoderBytes);
    }

    private void sendControl(Http3Frame frame) {
        byte[] type = QuicVarInt.encode(frame.type());
        byte[] length = QuicVarInt.encode(frame.payloadLength());
        byte[] bytes = new byte[type.length + length.length + frame.payloadLength()];
        System.arraycopy(type, 0, bytes, 0, type.length);
        System.arraycopy(length, 0, bytes, type.length, length.length);
        System.arraycopy(frame.payload(), frame.payloadOffset(), bytes, type.length + length.length, frame.payloadLength());
        this.send(CONTROL_STREAM, bytes);
    }

    private void send(int streamKind, byte[] bytes) {
        if (bytes == null || bytes.length == 0) {
            return;
        }
        Transport transport;
        synchronized (this) {
            transport = this.transport;
        }
        if (transport != null) {
            transport.write(streamKind, bytes);
        }
    }

    private void wake(List<Wake> wakeups) {
        if (wakeups == null) {
            return;
        }
        // Outside the lock: waking a stream runs its pipeline, which calls back into this connection.
        for (Wake wakeup : wakeups) {
            wakeup.wake();
        }
    }

    private void ensureAlive() {
        if (this.failure != null) {
            throw this.failure;
        }
        if (this.closed) {
            throw new HttpProtocolStateException("HTTP/3: connection is closed");
        }
    }

    private static String describe(Future<?> future) {
        Throwable cause = future.getCause();
        return cause != null ? cause.toString() : "the stream was not created";
    }

    private static long channelId(ProtoContext context) {
        SoChannel<?> channel = context.getChannel();
        return channel != null ? channel.getChannelId() : 0L;
    }

    private static List<String[]> fieldList(HttpHeaders headers) {
        List<String[]> fields = new ArrayList<>();
        headers.forEachHeader((name, value, sensitive) -> fields.add(new String[] { name, value }));
        return fields;
    }

    /** SETTINGS frame：本端的通告值加一个保留的 grease setting。 */
    private static byte[] settingsFrame(Http3Settings settings) {
        byte[] payload = settings.settingsPayload();
        byte[] frame = new byte[1 + QuicVarInt.encodedLength(payload.length) + payload.length];
        int offset = QuicVarInt.encodeTo(frame, 0, Http3FrameType.SETTINGS);
        offset += QuicVarInt.encodeTo(frame, offset, payload.length);
        System.arraycopy(payload, 0, frame, offset, payload.length);
        return frame;
    }

    /** 同一 Push ID 的承诺可以来自不同请求 stream，字段必须相同。 */
    private record Promise(List<String[]> fields) {
        boolean sameFields(List<String[]> other) {
            if (this.fields.size() != other.size()) {
                return false;
            }
            for (int i = 0; i < this.fields.size(); i++) {
                if (!this.fields.get(i)[0].equals(other.get(i)[0]) || !this.fields.get(i)[1].equals(other.get(i)[1])) {
                    return false;
                }
            }
            return true;
        }
    }

    /** 一条被 QPACK 阻塞的 stream 管线，字段区段依赖的动态表条目到达后重新驱动它。 */
    private record Wake(SoContextService service, long channelId) {
        Wake(ProtoContext context) {
            this(context.getSoContext() instanceof SoContextService service ? service : null, Http3ContextImpl.channelId(context));
        }

        void wake() {
            if (this.service != null) {
                // A pass without data lets the blocked decoder retry with the new table state.
                this.service.notifyRcvChannelData(this.channelId);
            }
        }
    }

    /** 本端单向 stream 的写出通道：QUIC 连接，或者测试里的回环。 */
    interface Transport {
        /** 打开本端的一种单向 stream。 */
        void open(int streamKind);

        /** 向本端已经打开或正在打开的单向 stream 追加数据。 */
        void write(int streamKind, byte[] data);

        /** 以应用层错误码关闭连接。 */
        void close(long errorCode, String reason);
    }

    /**
     * QUIC 连接上的单向 stream。连接建立时对端可能还没有放开 stream 数量限制，
     * 写出的数据先排队，stream 创建成功后按顺序写出。
     */
    private static final class QuicTransport implements Transport {
        private final QuicChannel                     channel;
        private final Consumer<HttpProtocolException> failure;
        private final ArrayDeque<byte[]>[]            pending = new ArrayDeque[STREAM_TYPES.length];
        private final QuicStreamChannel[]             streams = new QuicStreamChannel[STREAM_TYPES.length];

        QuicTransport(QuicChannel channel, Consumer<HttpProtocolException> failure) {
            this.channel = channel;
            this.failure = failure;
        }

        @Override
        public void open(int streamKind) {
            Future<QuicStreamChannel> opening;
            synchronized (this) {
                if (this.pending[streamKind] != null) {
                    return;
                }
                this.pending[streamKind] = new ArrayDeque<>();
                this.pending[streamKind].add(STREAM_TYPES[streamKind]);
            }
            opening = this.channel.newUniStreamAsync(context -> {
                // Critical streams send their stream type and payload directly as QUIC bytes.
            });
            opening.onFinal(future -> this.opened(streamKind, future));
        }

        private void opened(int streamKind, Future<QuicStreamChannel> future) {
            QuicStreamChannel stream = future.getResult();
            if (stream == null) {
                this.failure.accept(new HttpProtocolConnectionException(Http3ErrorCode.H3_INTERNAL_ERROR, "HTTP/3: cannot open the " + STREAM_NAMES[streamKind] + " stream: " + describe(future)));
                return;
            }
            byte[] batch;
            synchronized (this) {
                this.streams[streamKind] = stream;
                batch = this.take(streamKind);
            }
            this.send(stream, batch);
        }

        @Override
        public void write(int streamKind, byte[] data) {
            QuicStreamChannel stream;
            byte[] batch = null;
            synchronized (this) {
                if (this.pending[streamKind] == null) {
                    return;
                }
                this.pending[streamKind].add(data);
                stream = this.streams[streamKind];
                if (stream != null) {
                    batch = this.take(streamKind);
                }
            }
            this.send(stream, batch);
        }

        private byte[] take(int streamKind) {
            ArrayDeque<byte[]> queue = this.pending[streamKind];
            int size = 0;
            for (byte[] bytes : queue) {
                size += bytes.length;
            }
            byte[] batch = new byte[size];
            int offset = 0;
            while (!queue.isEmpty()) {
                byte[] bytes = queue.poll();
                System.arraycopy(bytes, 0, batch, offset, bytes.length);
                offset += bytes.length;
            }
            return batch;
        }

        private void send(QuicStreamChannel stream, byte[] batch) {
            if (batch == null || batch.length == 0) {
                return;
            }
            stream.sendRawData(batch).onFailed(future -> this.failure.accept(new HttpProtocolConnectionException(Http3ErrorCode.H3_INTERNAL_ERROR, "HTTP/3: cannot write a local unidirectional stream: " + Http3ContextImpl.describe(future))));
        }

        @Override
        public void close(long errorCode, String reason) {
            this.channel.closeWithApplicationError(errorCode, reason);
        }
    }
}
