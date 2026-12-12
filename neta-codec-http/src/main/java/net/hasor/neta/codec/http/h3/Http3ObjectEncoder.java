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
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayDeque;
import java.util.Locale;
import java.util.Set;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.QuicVarInt;
import net.hasor.neta.codec.http.*;

/**
 * 把 {@link HttpObject} 编码为 {@link Http3Frame}，对应 RFC 9114 第 4.1 节到第 4.3 节。
 * <p>
 * 一个管线承载一个 stream：客户端在请求 stream 上发送请求，服务端在请求 stream 上发送响应、
 * 在 push stream 上发送被推送的响应。请求和最终响应各只能有一个；最终响应之前可以有任意多个 1xx 的 interim 响应。
 * <p>
 * 消息可以用两种形式交给编码器：
 * <ul>
 * <li>完整的 {@code FullHttpRequest}、{@code FullHttpResponse}：首部、内容、trailer 一次给齐，
 *     没有内容也没有 trailer 时 HEADERS frame 直接结束 stream。</li>
 * <li>分开的对象：start line（{@code HttpRequest}、{@code HttpResponse}）跟着它的 {@code LastHttpHeaders}，
 *     然后若干 {@code HttpContent}，最后以 {@code LastHttpContent} 结束（没有内容时也要给一个空的），
 *     内容之后、结束之前可以给一个 {@code TrailerHttpHeaders}。</li>
 * </ul>
 * 字段在编码之前按 RFC 9114 第 4.2 节、第 4.3 节校验，并且不超过对端通告的 SETTINGS_MAX_FIELD_SECTION_SIZE。
 * 格式错误的消息不会被发到连接上，而是作为 {@code HttpProtocolStreamException} 拒绝，由 {@link Http3ObjectDuplex}
 * 复位这个 stream。字段名称转为小写，{@code Host} 转为 {@code :authority}，连接相关的字段被丢弃。
 * <p>
 * <b>编码路径：</b>{@code HttpObject → Http3Frame → ByteBuf}
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 * @see Http3ObjectDecoder
 * @see Http3ObjectDuplex
 */
public class Http3ObjectEncoder implements ProtoHandler<HttpObject, Http3Frame> {
    private static final String METHOD_CONNECT = "CONNECT";

    private final boolean                serverMode;
    private final Http3Settings          localSettings;
    private final ArrayDeque<Http3Frame> outbox = new ArrayDeque<>();

    private Http3ContextImpl          connection;
    private ProtoContext              context;
    private Http3Stream               stream;
    /** {@link #useStreamId(long)} 指定的 stream ID，没有 QUIC 传输时使用。 */
    private long                      fixedStreamId  = -1L;
    /** push stream 的 Push ID，由 {@link Http3ContextImpl#openPushStream} 传入。 */
    private long                      pushId         = -1L;
    private boolean                   pushHeaderSent = false;
    private boolean                   failed         = false;
    private ProtoSndQueue<Http3Frame> downstream;

    /**
     * 创建一个新的编码器，使用默认的本地 settings。
     * @param serverMode 当前端点的角色
     */
    public Http3ObjectEncoder(boolean serverMode) {
        this(serverMode, Http3Settings.defaultLocalSettings(serverMode));
    }

    /**
     * 创建一个新的编码器，使用指定的本地 limits。
     * @param serverMode 当前端点的角色
     * @param maxTableSize 本地 QPACK 动态表容量
     * @param maxHeaderListSize 本地 field section 大小上限
     */
    public Http3ObjectEncoder(boolean serverMode, int maxTableSize, int maxHeaderListSize) {
        this(serverMode, Http3Settings.defaultLocalSettings(serverMode, maxTableSize, maxHeaderListSize, Http3Settings.DEFAULT_LOCAL_QPACK_BLOCKED_STREAMS));
    }

    /**
     * 创建一个新的编码器。
     * @param serverMode 当前端点的角色：请求 stream 上发送请求还是响应
     * @param localSettings 本端的 settings；管线属于一条 QUIC 连接时连接层以连接上的实例为准
     */
    public Http3ObjectEncoder(boolean serverMode, Http3Settings localSettings) {
        this.serverMode = serverMode;
        this.localSettings = localSettings != null ? new Http3Settings(localSettings) : Http3Settings.defaultLocalSettings(serverMode);
    }

    /**
     * 没有 QUIC 传输时使用这个 stream ID 编码字段区段；有 QUIC 传输时以通道的 stream 为准。
     * @param streamId stream ID
     */
    public void useStreamId(long streamId) {
        this.fixedStreamId = streamId;
        if (this.context != null) {
            this.stream = new Http3Stream(streamId);
            this.context.context(Http3Stream.class, this.stream);
        }
    }

    /** 把这个编码器绑定到一个 push stream：写出的第一个字节是 stream type 和 Push ID。 */
    void pushStream(long pushId) {
        this.pushId = pushId;
    }

    @Override
    public void onInit(String name, int poolSize, ProtoContext context) {
        this.context = context;
        this.connection = Http3ContextImpl.resolve(context, this.serverMode, this.localSettings);
        Http3Stream stream = context.context(Http3Stream.class);
        if (stream == null) {
            SoChannel<?> channel = context.getChannel();
            long streamId = channel instanceof QuicStreamChannel quic ? quic.getStreamId() : Math.max(0L, this.fixedStreamId);
            stream = new Http3Stream(streamId);
            context.context(Http3Stream.class, stream);
        }
        this.stream = stream;
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event) throws Throwable {
        if (event.getData() instanceof Http3PushPromiseEvent promise) {
            this.pushPromise(promise);
            return false;
        }
        return true;
    }

    /**
     * 服务端：在请求 stream 上发送 PUSH_PROMISE，见 RFC 9114 第 7.2.5 节。
     * 事件的 Push ID 为负数时由连接层分配；{@code headers} 是被推送请求的完整字段区段，伪首部字段写成小写的字段名。
     */
    void pushPromise(Http3PushPromiseEvent promise) {
        if (!this.serverMode) {
            // RFC 9114 Section 7.2.5: a client MUST NOT send a PUSH_PROMISE frame.
            throw this.error("only a server can push");
        }
        if (this.failed || this.stream.sendClosed) {
            throw this.error("the sending direction of the stream is already closed");
        }
        long requestStreamId = promise.streamId() > 0 ? promise.streamId() : this.stream.streamId();
        long pushId = promise.pushId() >= 0 ? promise.pushId() : this.connection.allocatePushId();
        if (pushId != promise.pushId()) {
            // Tell the application which Push ID was allocated for the push stream it is about to open.
            promise.allocatedPushId(pushId);
        }
        HttpHeaders headers = promise.headers();
        this.validate(headers, true, false);
        this.pushStreamHeader();
        this.outbox.add(Http3Frame.pushPromise(requestStreamId, pushId, this.connection.encodeSection(requestStreamId, headers)));
        this.emitNow(this.context);
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Http3Frame> dst) throws Throwable {
        this.downstream = dst;
        if (this.failed) {
            // The stream is over; nothing the application still writes can be sent.
            src.skipMessage(src.queueSize());
            return ProtoStatus.Abort;
        }
        if (!this.drain(dst)) {
            return ProtoStatus.Next;
        }
        while (src.hasMore()) {
            HttpObject message = src.peekMessage();
            if (message == null) {
                src.skipMessage(1);
                continue;
            }
            try {
                this.encode(message);
                src.skipMessage(1);
            } catch (HttpProtocolStreamException failure) {
                // Nothing of a rejected message reaches the connection.
                this.failed = true;
                this.outbox.clear();
                throw failure;
            }
            if (!this.drain(dst)) {
                return ProtoStatus.Next;
            }
        }
        return ProtoStatus.Next;
    }

    private boolean drain(ProtoSndQueue<Http3Frame> dst) {
        while (!this.outbox.isEmpty() && dst.hasSlot()) {
            dst.offerMessage(this.outbox.poll());
        }
        return this.outbox.isEmpty();
    }

    /** 事件和错误处理不在消息回调里，没有下游队列可用：把积压的 frame 立刻送进发送路径。 */
    private void emitNow(ProtoContext context) {
        if (this.downstream != null) {
            this.drain(this.downstream);
        }
        while (!this.outbox.isEmpty()) {
            context.sendEncoded(this.outbox.poll());
        }
    }

    /** 在消息回调之外发送一个完整的对象，例如拒绝请求之前生成的协议响应。 */
    void send(ProtoContext context, HttpObject message) {
        this.encode(message);
        message.release();
        this.emitNow(context);
    }

    // ========================= 消息状态机 =========================

    private void encode(HttpObject message) {
        boolean consumed = false;
        try {
            if (message.isBad()) {
                throw this.error("cannot send a malformed message");
            }
            if (this.stream.sendClosed && !this.stream.sentTrailers) {
                throw this.error("the sending direction of the stream is already closed");
            }
            if (message instanceof FullHttpRequest || message instanceof FullHttpResponse) {
                this.fullMessage(message);
            } else if (message instanceof HttpRequest request) {
                this.stageRequest(request);
            } else if (message instanceof HttpResponse response) {
                this.stageResponse(response);
            } else if (message instanceof HttpHeaders) {
                this.headers((HttpHeaders) message);
            } else if (message instanceof HttpContent || message instanceof HttpByteBuf) {
                this.content(message);
            } else {
                throw this.error("unsupported outgoing object " + message.getClass().getName());
            }
            consumed = true;
        } finally {
            if (consumed) {
                message.release();
            }
        }
    }

    /** 客户端：暂存请求的 start line，等它的 headers 到达后一起编码。 */
    private void stageRequest(HttpRequest request) {
        if (this.serverMode) {
            throw this.error("a server cannot send a request on a request stream");
        }
        if (this.stream.sentHeaders || this.stream.startLinePending) {
            // RFC 9114 Section 4.1: a client MUST send only a single request on a given stream.
            throw this.error("only one request can be sent on a stream");
        }
        this.refuseAfterGoAway();
        this.stream.startLinePending = true;
        this.stream.pendingMethod = request.method().name();
        this.stream.pendingMethodSensitive = request.isMethodSensitive();
        this.stream.pendingUri = request.uri();
        this.stream.pendingUriSensitive = request.isUriSensitive();
        this.stream.pendingScheme = request.scheme();
        this.stream.pendingSchemeSensitive = request.isSchemeSensitive();
    }

    /** 服务端：暂存响应的 start line，等它的 headers 到达后一起编码。 */
    private void stageResponse(HttpResponse response) {
        if (!this.serverMode) {
            throw this.error("a client cannot send a response on a request stream");
        }
        if (this.stream.startLinePending) {
            throw this.error("a start line is still waiting for its headers");
        }
        if (this.stream.sentFinal) {
            // RFC 9114 Section 4.1: a single final response follows any interim responses.
            throw this.error("a final response was already sent on this stream");
        }
        this.stream.startLinePending = true;
        this.stream.pendingStatus = response.status().codeAsString();
        this.stream.pendingStatusSensitive = response.isStatusSensitive();
    }

    /** 发送暂存的 start line 和它的 headers。{@code regular} 为 {@code null} 时 start line 独自发送。 */
    private void flushStartLine(HttpHeaders regular) {
        Http3Stream stream = this.stream;
        boolean request = !this.serverMode;
        HttpHeaders target = request ? this.buildRequest(stream.pendingMethod, stream.pendingMethodSensitive, stream.pendingUri, stream.pendingUriSensitive, stream.pendingScheme, stream.pendingSchemeSensitive, regular) : this.buildResponse(stream.pendingStatus, stream.pendingStatusSensitive, regular);
        boolean published = false;
        try {
            Http3MessageFields fields = this.validate(target, request, false);
            if (request) {
                this.requestSent(fields, -1L);
            } else {
                this.responseSent(fields, -1L);
            }
            stream.startLinePending = false;
            // In the split form the stream is ended by the LastHttpContent, not by the HEADERS frame.
            this.offerHeaders(target, false);
            published = true;
        } finally {
            if (!published) {
                target.release();
            }
        }
    }

    private void headers(HttpHeaders headers) {
        Http3Stream stream = this.stream;
        if (stream.startLinePending) {
            this.flushStartLine(headers);
            return;
        }
        if (!(headers instanceof TrailerHttpHeaders)) {
            throw this.error("headers without a start line");
        }
        if (this.serverMode ? !stream.sentFinal : !stream.sentHeaders) {
            throw this.error("trailers require a message that has started");
        }
        if (stream.sentTrailers) {
            // RFC 9114 Section 4.1: the trailer section is a single HEADERS frame that ends the message.
            throw this.error("trailers were already sent on this stream");
        }
        this.validate(headers, !this.serverMode, true);
        this.checkOutgoingLength(stream);
        stream.sentTrailers = true;
        stream.sendClosed = true;
        this.offerHeaders(headers, true);
    }

    private void content(HttpObject message) {
        Http3Stream stream = this.stream;
        ByteBuf body = message instanceof HttpContent ? ((HttpContent) message).content() : ((HttpByteBuf) message).content();
        int length = body != null ? body.readableBytes() : 0;
        boolean last = message instanceof LastHttpContent;

        if (stream.startLinePending) {
            // The application sent no headers: the start line travels alone.
            this.flushStartLine(null);
        }
        if (stream.sentTrailers) {
            if (last && length == 0) {
                // The trailers already ended the stream; this object only closes the message.
                return;
            }
            throw this.error("content after trailers");
        }
        if (this.serverMode ? !stream.sentFinal : !stream.sentHeaders) {
            // Only an interim response can precede the final one, and it carries no content.
            throw this.error("content before the headers were sent");
        }
        stream.sentBody += length;
        if (last) {
            this.checkOutgoingLength(stream);
            stream.sendClosed = true;
        }
        if (length == 0 && !last) {
            return;
        }
        this.offerData(body, last);
    }

    private void fullMessage(HttpObject message) {
        Http3Stream stream = this.stream;
        if (stream.startLinePending) {
            throw this.error("a start line is still waiting for its headers");
        }
        boolean request = message instanceof FullHttpRequest;
        if (request) {
            if (this.serverMode) {
                throw this.error("a server cannot send a request on a request stream");
            }
            if (stream.sentHeaders) {
                throw this.error("only one request can be sent on a stream");
            }
            this.refuseAfterGoAway();
        } else {
            if (!this.serverMode) {
                throw this.error("a client cannot send a response on a request stream");
            }
            if (stream.sentFinal) {
                throw this.error("a final response was already sent on this stream");
            }
        }
        FullHttpRequest httpRequest = request ? (FullHttpRequest) message : null;
        FullHttpResponse httpResponse = request ? null : (FullHttpResponse) message;
        ByteBuf body = request ? httpRequest.content() : httpResponse.content();
        int length = body != null ? body.readableBytes() : 0;
        boolean hasTrailers = request ? httpRequest.hasTrailingHeaders() : httpResponse.hasTrailingHeaders();

        HttpHeaders target = request ? this.buildRequest(httpRequest.method().name(), httpRequest.isMethodSensitive(), httpRequest.uri(), httpRequest.isUriSensitive(), httpRequest.scheme(), httpRequest.isSchemeSensitive(), httpRequest) : this.buildResponse(httpResponse.status().codeAsString(), httpResponse.isStatusSensitive(), httpResponse);
        boolean published = false;
        try {
            Http3MessageFields fields = this.validate(target, request, false);
            boolean interim = !request && fields.isInformational();
            // RFC 9114 Section 4.4: after a CONNECT request or a 2xx response to CONNECT the stream carries tunnel data.
            boolean tunnel = request ? fields.isConnect() : stream.isRequestMethod(METHOD_CONNECT) && fields.status >= 200 && fields.status < 300;
            if (interim && (length > 0 || hasTrailers)) {
                // RFC 9114 Section 4.1: interim responses do not contain content or trailer sections.
                throw this.error("an interim response cannot carry content or trailers");
            }
            if (request) {
                this.requestSent(fields, length);
            } else {
                this.responseSent(fields, length);
            }
            boolean ends = !interim && !tunnel;
            this.offerHeaders(target, ends && length == 0 && !hasTrailers);
            published = true;
            if (length > 0) {
                this.offerData(body, ends && !hasTrailers);
            }
            if (hasTrailers) {
                TrailerHttpHeaders trailers = request ? httpRequest.trailingHeaders() : httpResponse.trailingHeaders();
                this.validate(trailers, request, true);
                stream.sentTrailers = true;
                if (ends) {
                    stream.sendClosed = true;
                }
                this.offerHeaders(trailers, ends);
            }
        } finally {
            if (!published) {
                target.release();
            }
        }
    }

    private void refuseAfterGoAway() {
        if (this.connection.goAwayId() >= 0) {
            // RFC 9114 Section 5.2: no new request is initiated after a GOAWAY was received.
            throw new HttpProtocolStreamException(this.stream.streamId(), Http3ErrorCode.H3_REQUEST_CANCELLED, "HTTP/3: the server is draining the connection, the request cannot be sent");
        }
    }

    private void requestSent(Http3MessageFields fields, long bodyLength) {
        Http3Stream stream = this.stream;
        stream.sentHeaders = true;
        stream.state(Http3StreamState.OPEN);
        stream.request(fields.method, fields.isExtendedConnect());
        // A request that declares a Content-Length must send exactly that much content.
        stream.outContentLength = fields.contentLength;
        stream.sentBody = Math.max(0L, bodyLength);
        if (bodyLength >= 0) {
            this.checkOutgoingLength(stream);
        }
    }

    private void responseSent(Http3MessageFields fields, long bodyLength) {
        Http3Stream stream = this.stream;
        if (fields.isInformational()) {
            // An interim response does not start a message: the final response is still to come.
            return;
        }
        stream.sentFinal = true;
        stream.sentHeaders = true;
        stream.state(Http3StreamState.OPEN);
        // A response that is defined as never having content may declare a Content-Length without sending it.
        boolean tunnel = stream.isRequestMethod(METHOD_CONNECT) && fields.status >= 200 && fields.status < 300;
        stream.outContentLength = fields.contentLength >= 0 && !stream.isResponseContentForbidden(fields.status) && !tunnel ? fields.contentLength : -1L;
        stream.sentBody = Math.max(0L, bodyLength);
        if (bodyLength >= 0) {
            this.checkOutgoingLength(stream);
        }
    }

    private void checkOutgoingLength(Http3Stream stream) {
        if (stream.outContentLength >= 0 && stream.sentBody != stream.outContentLength) {
            // The peer would treat this message as malformed, so it is not sent at all.
            throw this.error("Content-Length " + stream.outContentLength + " does not match the " + stream.sentBody + " bytes of content");
        }
    }

    // ========================= 字段 =========================

    private HttpHeaders buildRequest(String method, boolean methodSensitive, String uri, boolean uriSensitive, String startScheme, boolean schemeSensitive, HttpHeaders regular) {
        this.requireNoTransferCoding(regular);
        HttpHeaders target = HttpObjectUtils.newHeaders();
        boolean published = false;
        try {
            String protocol = regular != null ? regular.getString(HttpHeaderNames.PSEUDO_PROTOCOL) : null;
            String authority = regular != null ? regular.getString(HttpHeaderNames.PSEUDO_AUTHORITY) : null;
            target.addHeader(HttpHeaderNames.PSEUDO_METHOD, method, methodSensitive);
            if (METHOD_CONNECT.equals(method) && protocol == null) {
                // RFC 9114 Section 4.4: CONNECT carries :authority and omits :scheme and :path.
                target.addHeader(HttpHeaderNames.PSEUDO_AUTHORITY, uri, uriSensitive);
            } else {
                if (protocol != null) {
                    addMappedHeader(target, HttpHeaderNames.PSEUDO_PROTOCOL, protocol, regular, HttpHeaderNames.PSEUDO_PROTOCOL, false);
                }
                String host = authority != null ? authority : regular != null ? regular.getString(HttpHeaderNames.HOST) : null;
                String scheme = regular != null ? regular.getString(HttpHeaderNames.PSEUDO_SCHEME) : null;
                if (StringUtils.isEmpty(scheme)) {
                    scheme = startScheme;
                }
                if (StringUtils.isEmpty(scheme)) {
                    throw this.error("request scheme is required");
                }
                if (!HttpUriUtils.isUriScheme(scheme)) {
                    throw this.error("invalid request scheme " + scheme);
                }
                String path = uri;
                if (!uri.startsWith("/") && !"*".equals(uri)) {
                    // An absolute-form target: its scheme, authority and path become the pseudo-headers.
                    URI absolute = this.parseTarget(uri);
                    if (!StringUtils.equalsIgnoreCase(scheme, absolute.getScheme())) {
                        throw this.error("the request scheme conflicts with the absolute request target");
                    }
                    if (authority != null && !StringUtils.equalsIgnoreCase(authority, absolute.getRawAuthority())) {
                        throw this.error("the request authority conflicts with the absolute request target");
                    }
                    host = absolute.getRawAuthority();
                    path = absolute.getRawPath();
                    String query = absolute.getRawQuery();
                    path = StringUtils.isEmpty(path) ? "/" : query == null ? path : path + "?" + query;
                }
                target.addHeader(HttpHeaderNames.PSEUDO_PATH, path, uriSensitive);
                if (host != null) {
                    addMappedHeader(target, HttpHeaderNames.PSEUDO_AUTHORITY, host, regular, authority != null ? HttpHeaderNames.PSEUDO_AUTHORITY : HttpHeaderNames.HOST, false);
                }
                addMappedHeader(target, HttpHeaderNames.PSEUDO_SCHEME, StringUtils.lowerCase(scheme, Locale.ROOT), regular, HttpHeaderNames.PSEUDO_SCHEME, schemeSensitive);
            }
            this.copyFields(regular, target, true, false);
            published = true;
            return target;
        } finally {
            if (!published) {
                target.release();
            }
        }
    }

    private URI parseTarget(String uri) {
        try {
            URI absolute = new URI(uri);
            if (StringUtils.isEmpty(absolute.getScheme()) || StringUtils.isEmpty(absolute.getRawAuthority())) {
                throw this.error("invalid request target: " + uri);
            }
            return absolute;
        } catch (URISyntaxException e) {
            throw this.error("invalid request target: " + uri);
        }
    }

    private HttpHeaders buildResponse(String status, boolean statusSensitive, HttpHeaders regular) {
        this.requireNoTransferCoding(regular);
        HttpHeaders target = HttpObjectUtils.newHeaders();
        boolean published = false;
        try {
            target.addHeader(HttpHeaderNames.PSEUDO_STATUS, status, statusSensitive);
            this.copyFields(regular, target, false, false);
            published = true;
            return target;
        } finally {
            if (!published) {
                target.release();
            }
        }
    }

    /** HTTP 对象里的内容已经是解块之后的字节，其它 transfer coding 必须在编码之前处理掉。 */
    private void requireNoTransferCoding(HttpHeaders headers) {
        if (HttpHeaderUtils.hasAppliedTransferCoding(headers)) {
            throw this.error("decode the transfer coding before encoding the content in HTTP/3");
        }
    }

    /** 把常规字段复制到编码目标。伪首部字段只允许出现在请求的首部里。 */
    private void copyFields(HttpHeaders source, HttpHeaders target, boolean request, boolean trailers) {
        if (source == null || source.headerSize() == 0) {
            return;
        }
        Set<String> connectionFields = Set.of();
        if (!trailers && source.containsHeader(HttpHeaderNames.CONNECTION)) {
            // Connection options name the fields that only apply to this hop; they are dropped, also from trailers.
            try {
                connectionFields = HttpHeaderUtils.connectionOptions(source);
            } catch (HttpBadRequestException failure) {
                throw this.error(failure.getMessage());
            }
        }
        Set<String> dropped = connectionFields;
        source.forEachHeader((headerName, value, sensitive) -> {
            for (int i = 0; i < headerName.length(); i++) {
                if (headerName.charAt(i) > 127) {
                    throw this.error("non-ASCII field name");
                }
            }
            // RFC 9114 Section 4.2: field names are lowercased before they are encoded.
            String name = StringUtils.lowerCase(headerName, Locale.ROOT);
            if (trailers && HttpHeaderUtils.isHeaderOnlyField(name)) {
                throw this.error("header-only field in trailers: " + name);
            }
            if (name.startsWith(":")) {
                boolean supported = !trailers && request && (StringUtils.equals(name, ":protocol") || StringUtils.equals(name, ":authority") || StringUtils.equals(name, ":scheme"));
                if (!supported || source.getValues(headerName).size() != 1) {
                    throw this.error("unexpected outgoing pseudo-header");
                }
                return;
            }
            if (StringUtils.equals(name, HttpHeaderNames.UPGRADE)) {
                // RFC 9114 Section 4.5: HTTP/3 has no Upgrade mechanism.
                throw this.error("Upgrade is not supported; use extended CONNECT");
            }
            if (StringUtils.equals(name, HttpHeaderNames.CONNECTION) || StringUtils.equals(name, HttpHeaderNames.TRANSFER_ENCODING) || StringUtils.equals(name, HttpHeaderNames.KEEP_ALIVE) || StringUtils.equals(name, HttpHeaderNames.PROXY_CONNECTION)
                    // Host travels as :authority.
                    || StringUtils.equals(name, HttpHeaderNames.HOST)) {
                if (trailers) {
                    throw this.error("connection or routing field in trailers");
                }
                return;
            }
            if (dropped.contains(name)) {
                return;
            }
            target.addHeader(name, value, sensitive);
        });
    }

    /** 加入一个由 start line 或者 Host 映射来的伪首部字段，沿用来源字段的 sensitive 标记。 */
    private static void addMappedHeader(HttpHeaders target, String name, String value, HttpHeaders source, String sourceName, boolean sensitive) {
        boolean[] inherited = { sensitive };
        if (source != null) {
            source.forEachHeader((field, ignored, flag) -> {
                if (flag && StringUtils.equalsIgnoreCase(field, sourceName)) {
                    inherited[0] = true;
                }
            });
        }
        target.addHeader(name, value, inherited[0]);
    }

    /** 用接收方向的规则校验完整的字段区段；不合法的消息属于本端的错误，以 H3_INTERNAL_ERROR 拒绝。 */
    private Http3MessageFields validate(HttpHeaders headers, boolean request, boolean trailers) {
        long streamId = this.stream.streamId();
        Http3MessageFields fields = new Http3MessageFields(streamId, request, trailers, this.connection.enableConnectProtocol());
        headers.forEachHeader((name, value, sensitive) -> fields.field(name, value, sensitive, false));
        if (fields.error() != null) {
            throw new HttpProtocolStreamException(streamId, Http3ErrorCode.H3_INTERNAL_ERROR, "HTTP/3: " + fields.error());
        }
        try {
            fields.finish();
        } catch (HttpProtocolStreamException failure) {
            throw new HttpProtocolStreamException(streamId, Http3ErrorCode.H3_INTERNAL_ERROR, failure.getMessage());
        }
        if (fields.normalizeContentLength) {
            headers.setHeader(HttpHeaderNames.CONTENT_LENGTH, Long.toString(fields.contentLength));
        }
        return fields;
    }

    // ========================= frame =========================

    private void offerHeaders(HttpHeaders headers, boolean fin) {
        long streamId = this.stream.streamId();
        // RFC 9114 Section 4.2.2: the size counts the name and the value plus 32 bytes of overhead per field.
        long[] size = { 0L };
        headers.forEachHeader((name, value, sensitive) -> size[0] += name.length() + value.length() + 32);
        long limit = this.connection.maxFieldSectionSize();
        if (size[0] > limit) {
            // An implementation that has received the setting SHOULD NOT send a larger header.
            throw new HttpProtocolStreamException(streamId, Http3ErrorCode.H3_INTERNAL_ERROR, "HTTP/3: the field section of " + size[0] + " bytes exceeds the peer's SETTINGS_MAX_FIELD_SECTION_SIZE " + limit);
        }
        this.pushStreamHeader();
        this.outbox.add(Http3Frame.headers(streamId, fin, this.connection.encodeSection(streamId, headers)));
    }

    private void offerData(ByteBuf body, boolean fin) {
        int length = body != null ? body.readableBytes() : 0;
        byte[] payload = new byte[length];
        if (length > 0) {
            body.getBytes(0, payload, 0, length);
        }
        this.pushStreamHeader();
        this.outbox.add(Http3Frame.data(this.stream.streamId(), fin, payload));
    }

    /** push stream 以 stream type 和 Push ID 开头，写在第一个 frame 之前。 */
    private void pushStreamHeader() {
        if (this.pushId < 0 || this.pushHeaderSent) {
            return;
        }
        this.pushHeaderSent = true;
        byte[] pushId = QuicVarInt.encode(this.pushId);
        byte[] header = new byte[1 + pushId.length];
        header[0] = (byte) Http3StreamType.PUSH;
        System.arraycopy(pushId, 0, header, 1, pushId.length);
        this.outbox.add(new Http3Frame(Http3Frame.RAW, this.stream.streamId(), Http3StreamType.PUSH, header, 0, header.length, false));
    }

    private HttpProtocolStreamException error(String message) {
        return new HttpProtocolStreamException(this.stream != null ? this.stream.streamId() : -1L, Http3ErrorCode.H3_INTERNAL_ERROR, "HTTP/3: " + message);
    }

    /** stream 复位或者消息被拒绝之后，编码器不再发送任何东西。 */
    void abandon() {
        this.failed = true;
        this.outbox.clear();
    }

    @Override
    public void onClose(ProtoContext context) {
        this.outbox.clear();
    }
}
