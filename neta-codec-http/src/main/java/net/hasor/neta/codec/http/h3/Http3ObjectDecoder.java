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
import java.util.ArrayDeque;
import java.util.concurrent.CompletableFuture;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.*;

/**
 * 把 {@link Http3Frame} 解码为 {@link HttpObject}，对应 RFC 9114 第 4.1 节到第 4.6 节。
 * <p>
 * 一个管线承载一个 stream，解码器按 frame 所属的 stream 分发：
 * <ul>
 * <li>请求 stream：请求（服务端方向）或者响应（客户端方向），以及客户端收到的 PUSH_PROMISE。</li>
 * <li>push stream：被推送的响应。</li>
 * <li>control stream：交给 {@link Http3ContextImpl} 处理 SETTINGS、GOAWAY 等连接级 frame。</li>
 * <li>QPACK encoder/decoder stream：原样交给连接层的 QPACK 状态；保留类型和未知类型的数据被丢弃。</li>
 * </ul>
 * <p>
 * <b>消息的组成</b>（RFC 9114 第 4.1 节）：一个 HEADERS frame 承载起始行和首部，零个或多个 DATA frame
 * 承载内容，最后可以有一个 HEADERS frame 承载 trailer。违反这个顺序属于连接错误 H3_FRAME_UNEXPECTED；
 * 字段区段不合法、Content-Length 与收到的内容不一致属于 stream 错误 H3_MESSAGE_ERROR。
 * 交给应用的对象依次是 start line、{@code LastHttpHeaders}、若干 {@code HttpContent}、
 * {@code LastHttpContent}；trailer 是一个 {@code TrailerHttpHeaders}。
 * <p>
 * 字段区段依赖的 QPACK 动态表条目还没有到达时，这个 stream 被阻塞：frame 留在队列里，
 * 等对端的 encoder stream 指令到达、连接层重新驱动这条管线之后再解码。
 * <p>
 * <b>解码路径：</b>{@code ByteBuf → Http3Frame → HttpObject}
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 * @see Http3ObjectEncoder
 * @see Http3ObjectDuplex
 */
public class Http3ObjectDecoder implements ProtoHandler<Http3Frame, HttpObject> {
    private final boolean                   serverMode;
    private final Http3Settings             localSettings;
    private       Http3ContextImpl          connection;
    private       ProtoContext              context;
    /** 被 QPACK 阻塞的 HEADERS 或 PUSH_PROMISE frame，对端的 encoder stream 指令到达后重试。 */
    private       Http3Frame                pending;
    /** 已经生成、等待下游空位的对象。 */
    private final ArrayDeque<HttpObject>    outbox = new ArrayDeque<>();
    private       ProtoSndQueue<HttpObject> downstream;
    private       CompletableFuture<Void>   closeCompletion;
    private       boolean                   inputClosing;
    private       boolean                   localClosing;
    private       boolean                   failed;

    /**
     * 创建一个新的解码器，使用默认的本地 settings。
     * @param serverMode 当前端点的角色
     */
    public Http3ObjectDecoder(boolean serverMode) {
        this(serverMode, Http3Settings.defaultLocalSettings(serverMode));
    }

    /**
     * 创建一个新的解码器，使用指定的本地 limits。
     * @param serverMode 当前端点的角色
     * @param maxTableSize 本地 QPACK 动态表容量
     * @param maxHeaderListSize 本地 field section 大小上限
     */
    public Http3ObjectDecoder(boolean serverMode, int maxTableSize, int maxHeaderListSize) {
        this(serverMode, Http3Settings.defaultLocalSettings(serverMode, maxTableSize, maxHeaderListSize, Http3Settings.DEFAULT_LOCAL_QPACK_BLOCKED_STREAMS));
    }

    /**
     * 创建一个新的解码器。
     * @param serverMode 当前端点的角色：决定请求 stream 上是请求还是响应
     * @param localSettings 本端的 settings；管线属于一条 QUIC 连接时连接层以连接上的实例为准
     */
    public Http3ObjectDecoder(boolean serverMode, Http3Settings localSettings) {
        this.serverMode = serverMode;
        this.localSettings = localSettings != null ? new Http3Settings(localSettings) : Http3Settings.defaultLocalSettings(serverMode);
    }

    @Override
    public void onInit(String name, int poolSize, ProtoContext context) {
        this.context = context;
        this.connection = Http3ContextImpl.resolve(context, this.serverMode, this.localSettings);
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event) throws Throwable {
        if (event.getData() instanceof SoInputCloseEvent close) {
            this.inputClosing = true;
            this.localClosing = close.isLocal();
            try {
                // The end of the input is acknowledged once every decoded object has been delivered.
                this.closeCompletion = close.defer();
            } catch (IllegalStateException e) {
                this.closeCompletion = null;
            }
            return false;
        }
        return true;
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Http3Frame> src, ProtoSndQueue<HttpObject> dst) throws Throwable {
        if (this.failed) {
            return ProtoStatus.Abort;
        }
        this.downstream = dst;
        if (this.connection.isFailed()) {
            this.failed = true;
            this.inboundAborted("HTTP/3: connection failed: " + this.connection.failure().getMessage());
            return ProtoStatus.Abort;
        }

        try {
            if (!this.drain(dst)) {
                return ProtoStatus.Stop;
            }
            if (this.pending != null) {
                Http3Frame frame = this.pending;
                this.pending = null;
                if (this.blocked(frame)) {
                    this.pending = frame;
                    return ProtoStatus.Stop;
                }
            }
            while (src.hasMore()) {
                Http3Frame frame = src.peekMessage();
                if (frame == null) {
                    src.skipMessage(1);
                    continue;
                }
                // A blocked frame is kept in this.pending and retried on the next pass, it leaves the queue now.
                boolean waiting = this.blocked(frame);
                src.skipMessage(1);
                if (waiting) {
                    return ProtoStatus.Stop;
                }
                if (!this.drain(dst)) {
                    return ProtoStatus.Stop;
                }
            }
        } catch (HttpProtocolException e) {
            // The message on this stream is over, whatever follows is not decoded any more.
            this.failed = true;
            throw e;
        }

        if (this.inputClosing) {
            if (!this.drain(dst)) {
                return ProtoStatus.Stop;
            }
            if (this.localClosing) {
                this.inboundAborted("HTTP/3: reading was stopped before the message was complete");
            }
            CompletableFuture<Void> completion = this.closeCompletion;
            this.closeCompletion = null;
            if (completion != null) {
                completion.complete(null);
            }
        }
        return ProtoStatus.Next;
    }

    /** 处理一个 frame。返回 {@code true} 表示字段区段还在等待 QPACK 的动态表。 */
    private boolean blocked(Http3Frame frame) throws Throwable {
        long type = frame.type();
        long streamType = frame.streamType();
        if (type == Http3Frame.STREAM_OPEN) {
            this.connection.streamOpened(frame);
            return false;
        }
        if (type == Http3Frame.RAW) {
            this.connection.rawData(frame);
            return false;
        }
        if (type == Http3Frame.END_OF_STREAM) {
            this.connection.streamEnded(frame.streamId(), streamType);
            if (streamType == Http3StreamType.REQUEST || streamType == Http3StreamType.PUSH) {
                this.endOfStream(frame.streamId(), this.downstream);
            }
            return false;
        }
        if (streamType == Http3StreamType.CONTROL) {
            this.connection.controlFrame(this.context, frame);
            return false;
        }
        // Request streams and push streams carry HEADERS, DATA and (on request streams) PUSH_PROMISE.
        if (type == Http3FrameType.HEADERS) {
            return this.headers(frame, this.downstream);
        }
        if (type == Http3FrameType.DATA) {
            this.content(frame, this.downstream);
            return false;
        }
        if (type == Http3FrameType.PUSH_PROMISE) {
            return this.pushPromise(frame);
        }
        return false;
    }

    /** 取得这条管线上 ID 为 {@code streamId} 的 stream 状态，第一次见到它时登记到连接层。 */
    private Http3Stream streamOf(long streamId) {
        Http3Stream stream = this.context.context(Http3Stream.class);
        if (stream != null && stream.streamId() == streamId) {
            return stream;
        }
        if ((streamId & 0x02) == 0) {
            this.connection.requestStream(streamId);
            if (this.serverMode) {
                long goAway = this.connection.sentGoAwayId();
                // RFC 9114 Section 4.1.1: a request the server will not process is rejected, not cancelled.
                if (goAway >= 0 && streamId > goAway) {
                    throw new HttpProtocolStreamException(streamId, Http3ErrorCode.H3_REQUEST_REJECTED, "HTTP/3: request on stream " + streamId + " arrives after GOAWAY " + goAway);
                }
            }
        }
        stream = new Http3Stream(streamId);
        this.context.context(Http3Stream.class, stream);
        return stream;
    }

    // ========================= HEADERS =========================

    /** 处理一个 HEADERS frame：请求头、响应头（可以是 interim）、或者 trailer。 */
    private boolean headers(Http3Frame frame, ProtoSndQueue<HttpObject> dst) throws Throwable {
        long streamId = frame.streamId();
        boolean request = frame.streamType() == Http3StreamType.REQUEST && this.serverMode;
        Http3Stream stream = this.streamOf(streamId);
        if (stream.trailersReceived) {
            throw unexpected("HEADERS frame after the trailing HEADERS frame on stream " + streamId);
        }
        if (stream.tunnel) {
            // RFC 9114 Section 4.4: only DATA frames are permitted once CONNECT has completed.
            throw unexpected("HEADERS frame on the CONNECT tunnel " + streamId);
        }
        boolean trailers = stream.headersReceived && (request || stream.finalResponse);
        boolean fin = frame.fin();

        Http3MessageFields fields = new Http3MessageFields(streamId, request, trailers, this.connection.acceptsExtendedConnect());
        HttpHeaders headers;
        try {
            headers = this.connection.decodeSection(this.context, streamId, frame.payload(), frame.payloadOffset(), frame.payloadLength(), fields, fields::newHeaderBlock);
        } catch (HttpHeaderTooLargeException tooLarge) {
            // RFC 9114 Section 4.2.2: a header section above SETTINGS_MAX_FIELD_SECTION_SIZE is not processed.
            throw new HttpProtocolStreamException(streamId, Http3ErrorCode.H3_REQUEST_CANCELLED, tooLarge.getMessage(), tooLarge);
        }
        if (headers == null) {
            // The field section waits for dynamic table entries that are still in flight.
            this.pending = frame;
            return true;
        }

        boolean handedOver = false;
        try {
            if (fields.mergeCookies) {
                HttpHeaderUtils.combineCookieFields(headers);
            }
            if (fields.normalizeContentLength) {
                headers.setHeader(HttpHeaderNames.CONTENT_LENGTH, Long.toString(fields.contentLength));
            }
            this.context.context(HttpVersion.class, HttpVersion.HTTP_3_0);
            this.context.context(HttpScope.class, HttpScope.STREAM);

            if (trailers) {
                stream.trailersReceived = true;
                this.emit(dst, streamId, headers);
                handedOver = true;
                if (fin) {
                    this.finishMessage(stream, dst);
                }
                return false;
            }
            if (request) {
                stream.headersReceived = true;
                stream.state(Http3StreamState.OPEN);
                stream.contentLength = fields.contentLength;
                stream.lengthApplies = fields.contentLength >= 0;
                stream.received = 0;
                stream.request(fields.method, fields.protocol != null);

                DefaultHttpRequest start = new DefaultHttpRequest(HttpVersion.HTTP_3_0, HttpMethod.valueOf(fields.method), fields.path != null ? fields.path : fields.authority);
                start.method(start.method(), fields.methodSensitive);
                start.uri(start.uri(), fields.path != null ? fields.pathSensitive : fields.authoritySensitive);
                start.scheme(fields.scheme, fields.schemeSensitive);
                if (fields.authority != null) {
                    // RFC 9114 Section 4.3.1: :authority is where HTTP/3 carries the request's authority.
                    headers.removeHeader(HttpHeaderNames.HOST);
                    headers.addHeader(HttpHeaderNames.HOST, fields.authority, fields.authoritySensitive);
                }
                if (fields.protocol != null) {
                    headers.addHeader(HttpHeaderNames.PSEUDO_PROTOCOL, fields.protocol, fields.protocolSensitive);
                }
                this.emit(dst, streamId, start);
                this.emit(dst, streamId, headers);
                handedOver = true;
            } else {
                if (fields.isInformational()) {
                    if (fin) {
                        throw malformed(streamId, "an interim response cannot end the stream");
                    }
                    // RFC 9114 Section 4.1: an interim response has neither content nor trailers.
                    FullHttpResponse information = HttpObjectUtils.newFullResponse(HttpVersion.HTTP_3_0, HttpStatus.valueOf(fields.status));
                    information.status(information.status(), fields.statusSensitive);
                    this.copyFields(headers, information);
                    this.emit(dst, streamId, information);
                    handedOver = true;
                    return false;
                }

                stream.headersReceived = true;
                stream.finalResponse = true;
                stream.state(Http3StreamState.OPEN);
                boolean bodyForbidden = stream.isResponseContentForbidden(fields.status);
                // RFC 9114 Section 4.4: after a 2xx response to CONNECT the stream carries tunnel data.
                stream.tunnel = stream.isRequestMethod("CONNECT") && fields.status >= 200 && fields.status < 300;
                stream.contentLength = fields.contentLength;
                // A response that is defined as never having content may carry a Content-Length anyway.
                stream.lengthApplies = fields.contentLength >= 0 && !bodyForbidden && !stream.tunnel;
                stream.received = 0;

                Http3Response start = new Http3Response(HttpVersion.HTTP_3_0, HttpStatus.valueOf(fields.status), bodyForbidden);
                start.status(start.status(), fields.statusSensitive);
                this.emit(dst, streamId, start);
                this.emit(dst, streamId, headers);
                handedOver = true;
            }
            if (fin) {
                this.finishMessage(stream, dst);
            }
            return false;
        } finally {
            if (!handedOver) {
                headers.release();
            }
        }
    }

    private void copyFields(HttpHeaders source, HttpHeaders target) {
        source.forEachHeader((name, value, sensitive) -> target.addHeader(name, value, sensitive));
        HttpHeaderUtils.combineCookieFields(target);
        source.release();
    }

    // ========================= DATA =========================

    private void content(Http3Frame frame, ProtoSndQueue<HttpObject> dst) {
        long streamId = frame.streamId();
        Http3Stream stream = this.streamOf(streamId);
        if (!stream.headersReceived) {
            throw unexpected("DATA frame before any HEADERS frame on stream " + streamId);
        }
        if (stream.trailersReceived) {
            throw unexpected("DATA frame after the trailing HEADERS frame on stream " + streamId);
        }

        int length = frame.payloadLength();
        stream.received += length;
        if (stream.lengthApplies && stream.received > stream.contentLength) {
            throw malformed(streamId, "content longer than Content-Length " + stream.contentLength);
        }
        boolean fin = frame.fin();
        if (length == 0 && !fin) {
            // An empty DATA frame that does not end the stream carries nothing.
            return;
        }
        if (fin) {
            checkContentLength(stream);
            stream.terminalReceived = true;
            stream.state(Http3StreamState.HALF_CLOSED);
            this.emit(dst, streamId, HttpObjectUtils.newLastContent(buffer(frame)));
        } else {
            this.emit(dst, streamId, HttpObjectUtils.newContent(buffer(frame)));
        }
    }

    /** DATA frame 的负载：整个数组就是这个 frame 时直接包装，否则复制出来。 */
    private static ByteBuf buffer(Http3Frame frame) {
        if (frame.payloadLength() == 0) {
            return ByteBuf.EMPTY;
        }
        if (frame.payloadOffset() == 0 && frame.payloadLength() == frame.payload().length) {
            return ByteBuf.wrap(frame.payload());
        }
        ByteBuf buffer = ByteBufAllocator.DEFAULT.buffer(frame.payloadLength());
        buffer.writeBytes(frame.payload(), frame.payloadOffset(), frame.payloadLength());
        buffer.markWriter();
        return buffer;
    }

    private static void checkContentLength(Http3Stream stream) {
        if (stream.lengthApplies && stream.received != stream.contentLength) {
            // RFC 9114 Section 4.1.2: Content-Length must equal the sum of the DATA frame lengths.
            throw malformed(stream.streamId(), "Content-Length " + stream.contentLength + " does not match the " + stream.received + " bytes of content received");
        }
    }

    // ========================= stream 结束 =========================

    private void endOfStream(long streamId, ProtoSndQueue<HttpObject> dst) {
        Http3Stream stream = this.context.context(Http3Stream.class);
        if (stream == null || stream.streamId() != streamId || !stream.headersReceived) {
            // RFC 9114 Section 4.1: a stream that ends before its message is complete.
            throw new HttpProtocolStreamException(streamId, Http3ErrorCode.H3_REQUEST_INCOMPLETE, "HTTP/3: stream " + streamId + " ended before any HEADERS frame");
        }
        if (!stream.terminalReceived) {
            this.finishMessage(stream, dst);
        }
    }

    /** 消息到此结束：核对 Content-Length，并交给应用一个空的 {@code LastHttpContent}。 */
    private boolean finishMessage(Http3Stream stream, ProtoSndQueue<HttpObject> dst) {
        checkContentLength(stream);
        stream.terminalReceived = true;
        stream.state(Http3StreamState.HALF_CLOSED);
        this.emit(dst, stream.streamId(), HttpObjectUtils.newLastContent());
        return this.drain(dst);
    }

    // ========================= 服务端推送 =========================

    /** 客户端收到请求 stream 上的 PUSH_PROMISE，见 RFC 9114 第 7.2.5 节。 */
    private boolean pushPromise(Http3Frame frame) throws Throwable {
        long streamId = frame.streamId();
        this.streamOf(streamId);
        Http3MessageFields fields = new Http3MessageFields(streamId, true, false, this.connection.enableConnectProtocol());
        Http3PushPromiseEvent event = this.connection.pushPromise(this.context, frame, fields);
        if (event == null) {
            this.pending = frame;
            return true;
        }
        if (!fields.isPushable()) {
            // RFC 9114 Section 4.6: the client SHOULD cancel a promise that carries content or is not known to be safe.
            this.connection.cancelPush(event.pushId());
        }
        this.context.fireEventRcv(Http3PushPromiseEvent.class, event);
        return false;
    }

    // ========================= 输出 =========================

    private void emit(ProtoSndQueue<HttpObject> dst, long streamId, HttpObject message) {
        message.streamId(streamId);
        if (this.outbox.isEmpty() && dst.hasSlot()) {
            dst.offerMessage(message);
        } else {
            this.outbox.add(message);
        }
    }

    /** 把积压的对象交给下游，全部交付后返回 {@code true}。 */
    private boolean drain(ProtoSndQueue<HttpObject> dst) {
        while (!this.outbox.isEmpty() && dst.hasSlot()) {
            dst.offerMessage(this.outbox.poll());
        }
        return this.outbox.isEmpty();
    }

    /**
     * 入站消息在没有完成的情况下中断：对端重置了 stream，或者连接失败。
     * 已经开始的最后一个对象（标记为 bad 的 {@code LastHttpContent}）交给应用，未完成的字段区段通知对端回收引用。
     */
    void inboundAborted(String reason) {
        boolean sectionPending = this.pending != null;
        this.pending = null;
        if (sectionPending) {
            // A field section that was never decoded still holds references in the peer's dynamic table.
            this.connection.cancelSection(this.streamId());
        }
        Http3Stream stream = this.context != null ? this.context.context(Http3Stream.class) : null;
        if (stream == null || !stream.headersReceived || stream.terminalReceived) {
            return;
        }
        stream.terminalReceived = true;
        DefaultLastHttpContent last = HttpObjectUtils.newLastContent();
        last.streamId(stream.streamId());
        last.markBad(reason);
        this.outbox.add(last);
        if (this.downstream != null) {
            this.drain(this.downstream);
        }
    }

    private long streamId() {
        Http3Stream stream = this.context != null ? this.context.context(Http3Stream.class) : null;
        return stream != null ? stream.streamId() : -1L;
    }

    // ========================= 错误与生命周期 =========================

    private static HttpProtocolConnectionException unexpected(String message) {
        return new HttpProtocolConnectionException(Http3ErrorCode.H3_FRAME_UNEXPECTED, "HTTP/3: " + message);
    }

    private static HttpProtocolStreamException malformed(long streamId, String message) {
        return new HttpProtocolStreamException(streamId, Http3ErrorCode.H3_MESSAGE_ERROR, "HTTP/3: " + message);
    }

    @Override
    public void onClose(ProtoContext context) {
        while (!this.outbox.isEmpty()) {
            this.outbox.poll().release();
        }
        this.pending = null;
        this.closeCompletion = null;
    }

    /** 收到的响应：按解码结果决定这个响应是否允许带内容。 */
    static final class Http3Response extends DefaultHttpResponse {
        Http3Response(HttpVersion version, HttpStatus status, boolean bodyForbidden) {
            super(version, status, bodyForbidden);
        }
    }
}
