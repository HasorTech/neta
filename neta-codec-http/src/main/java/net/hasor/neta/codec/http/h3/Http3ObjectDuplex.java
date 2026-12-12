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
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.quic.QuicStopSendingException;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.QuicStreamResetException;
import net.hasor.neta.codec.http.*;

/**
 * HTTP/3 语义层：把 {@code Http3Frame} 和 {@code HttpObject} 在两个方向上对接起来，
 * 并处理 RFC 9114 第 8 节的错误。
 * <p>
 * 管线上的位置，典型用法：
 * <pre>
 * ctx.addLast("h3-frame", new Http3FrameDuplex(true, settings));
 * ctx.addLast("h3-object", new Http3ObjectDuplex(true, settings));
 * </pre>
 * <p>
 * <b>错误处理</b>
 * <ul>
 * <li>stream 错误（{@code HttpProtocolStreamException}）：消息格式错误、请求不完整、被拒绝等。
 *     接收方向上已经交给应用的消息以一个标记为 bad 的 {@code LastHttpContent} 收尾，
 *     QUIC stream 以相同的错误码复位（STOP_SENDING 加 RESET_STREAM），并向下游发出 {@link Http3ResetEvent}。</li>
 *     服务端收到的请求首部超过本端的 SETTINGS_MAX_FIELD_SECTION_SIZE 时，先回一个 431 响应再停止读取（RFC 9114 第 4.2.2 节）。</li>
 * <li>连接错误（{@code HttpProtocolConnectionException}）：交给 {@link Http3ContextImpl#fail}，
 *     连接以对应的应用层错误码关闭。</li>
 * <li>对端复位 stream：接收方向上未完成的消息同样以 bad 的 {@code LastHttpContent} 收尾。</li>
 * <li>应用发出 {@link Http3ResetEvent}：取消这条 stream。</li>
 * </ul>
 * 错误被处理后不会继续传给下游，连接或 stream 层面已经处理完毕。
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 * @see Http3ObjectDecoder
 * @see Http3ObjectEncoder
 */
public class Http3ObjectDuplex implements ProtoDuplex<Http3Frame, HttpObject, HttpObject, Http3Frame> {
    private static final Logger             logger = Logger.getLogger(Http3ObjectDuplex.class);
    private final        boolean            serverMode;
    private final        Http3ObjectDecoder decoder;
    private final        Http3ObjectEncoder encoder;

    /**
     * 创建一个新的 HTTP/3 语义层，使用默认的本地 settings。
     * @param serverMode 当前端点的角色
     */
    public Http3ObjectDuplex(boolean serverMode) {
        this(serverMode, Http3Settings.defaultLocalSettings(serverMode));
    }

    /**
     * 创建一个新的 HTTP/3 语义层，使用指定的本地 limits。
     * @param serverMode 当前端点的角色
     * @param maxTableSize 本地 QPACK 动态表容量
     * @param maxHeaderListSize 本地 field section 大小上限
     */
    public Http3ObjectDuplex(boolean serverMode, int maxTableSize, int maxHeaderListSize) {
        this(serverMode, Http3Settings.defaultLocalSettings(serverMode, maxTableSize, maxHeaderListSize, Http3Settings.DEFAULT_LOCAL_QPACK_BLOCKED_STREAMS));
    }

    /**
     * 创建一个新的 HTTP/3 语义层。
     * @param serverMode 当前端点的角色
     * @param localSettings 本端的 settings
     */
    public Http3ObjectDuplex(boolean serverMode, Http3Settings localSettings) {
        this.serverMode = serverMode;
        Http3Settings settings = localSettings != null ? new Http3Settings(localSettings) : Http3Settings.defaultLocalSettings(serverMode);
        this.decoder = new Http3ObjectDecoder(serverMode, settings);
        this.encoder = new Http3ObjectEncoder(serverMode, settings);
    }

    /** 把发送方向绑定到一个 push stream：写出的第一个字节是 stream type 和 Push ID。 */
    void pushStream(long pushId) {
        this.encoder.pushStream(pushId);
    }

    /** 没有 QUIC 传输时，发送方向使用这个 stream ID。 */
    void useStreamId(long streamId) {
        this.encoder.useStreamId(streamId);
    }

    /** {@link Http3ResetEvent} 的负数错误码到 HTTP/3 错误码的映射。 */
    private static long resolveH3ErrorCode(long code) {
        if (code == Http3ResetEvent.CANCEL) {
            return Http3ErrorCode.H3_REQUEST_CANCELLED;
        } else if (code == Http3ResetEvent.INTERNAL_ERROR) {
            return Http3ErrorCode.H3_INTERNAL_ERROR;
        } else if (code == Http3ResetEvent.REFUSED) {
            return Http3ErrorCode.H3_REQUEST_REJECTED;
        } else if (code < 0) {
            return Http3ErrorCode.H3_INTERNAL_ERROR;
        }
        return code;
    }

    @Override
    public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) throws Throwable {
        this.decoder.onInit(name, rcvSize, context);
        this.encoder.onInit(name, sndSize, context);
    }

    @Override
    public void onActive(ProtoContext context) throws Throwable {
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) throws Throwable {
        if (event.getEventType() == Http3ResetEvent.class) {
            // The application cancels this stream.
            Http3ResetEvent reset = (Http3ResetEvent) event.getData();
            this.cancel(context, resolveH3ErrorCode(reset.errorCode()));
            return false;
        }
        if (event.getData() instanceof Http3PushPromiseEvent && this.serverMode) {
            // The application promises a push on this request stream.
            return this.encoder.onEvent(context, event);
        }
        if (isRcv) {
            return this.decoder.onEvent(context, event);
        }
        return this.encoder.onEvent(context, event);
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean isRcv,             //
            ProtoRcvQueue<Http3Frame> rcvUp, ProtoSndQueue<HttpObject> rcvDown,   //
            ProtoRcvQueue<HttpObject> sndUp, ProtoSndQueue<Http3Frame> sndDown) throws Throwable {
        if (isRcv) {
            return this.decoder.onMessage(context, rcvUp, rcvDown);
        } else {
            return this.encoder.onMessage(context, sndUp, sndDown);
        }
    }

    @Override
    public ProtoStatus onError(ProtoContext context, boolean isRcv, Throwable e, ProtoExceptionHolder eh) throws Throwable {
        if (e instanceof HttpProtocolStreamException streamError) {
            // RFC 9114 Section 4.1.2: a malformed message fails its stream, the connection stays usable.
            this.streamError(context, streamError, isRcv);
            eh.clear();
            return ProtoStatus.Next;
        }
        if (e instanceof HttpProtocolConnectionException connectionError) {
            // RFC 9114 Section 8: a connection error closes the whole connection with its error code.
            this.connection(context).fail(connectionError);
            this.encoder.abandon();
            eh.clear();
            return ProtoStatus.Stop;
        }
        SoChannel<?> channel = context.getChannel();
        if (isRcv && e instanceof QuicStreamResetException reset) {
            // A critical stream that is reset tears the connection down, RFC 9114 Section 6.2.1.
            Http3FrameDecoder frames = context.context(Http3FrameDecoder.class);
            long streamType = frames != null ? frames.streamTypeOf(reset.getStreamId()) : -1L;
            try {
                this.connection(context).streamAbandoned(reset.getStreamId(), streamType);
            } catch (HttpProtocolConnectionException connectionError) {
                this.connection(context).fail(connectionError);
                this.encoder.abandon();
                eh.clear();
                return ProtoStatus.Stop;
            }
            // The peer abandoned its sending direction; the message in progress is incomplete.
            this.decoder.inboundAborted("HTTP/3: the peer reset the stream with error 0x" + Long.toHexString(reset.getErrorCode()));
            this.encoder.abandon();
            eh.clear();
            return ProtoStatus.Next;
        }
        if (!isRcv && e instanceof QuicStopSendingException) {
            // The peer asked this endpoint to stop sending.
            this.encoder.abandon();
            eh.clear();
            return ProtoStatus.Next;
        }
        return ProtoStatus.Next;
    }

    @Override
    public void onClose(ProtoContext context) {
        this.decoder.onClose(context);
        this.encoder.onClose(context);
    }

    // ========================= 错误处理 =========================

    private Http3ContextImpl connection(ProtoContext context) {
        return Http3ContextImpl.resolve(context, this.serverMode, null);
    }

    private void streamError(ProtoContext context, HttpProtocolStreamException error, boolean isRcv) throws Throwable {
        Http3Stream stream = context.context(Http3Stream.class);
        long streamId = stream != null ? stream.streamId() : Math.max(0L, error.getStreamId());
        long errorCode = error.errorCode();
        SoChannel<?> channel = context.getChannel();
        QuicStreamChannel quicStream = channel instanceof QuicStreamChannel ? (QuicStreamChannel) channel : null;

        if (isRcv) {
            this.decoder.inboundAborted("HTTP/3: " + Http3ErrorCode.name(errorCode) + ": " + error.getMessage());
        }
        boolean unprocessedRequest = this.serverMode && stream != null && !stream.headersReceived && !stream.sentHeaders;
        if (quicStream != null && unprocessedRequest && error.getCause() instanceof HttpHeaderTooLargeException) {
            // RFC 9114 Section 4.2.2: a server that receives a header section it will not handle can answer 431.
            this.encoder.send(context, HttpObjectUtils.automaticResponse(HttpVersion.HTTP_3_0, HttpStatus.REQUEST_HEADER_FIELDS_TOO_LARGE));
            quicStream.sendStop(Http3ErrorCode.H3_NO_ERROR);
        } else {
            this.encoder.abandon();
            if (quicStream != null) {
                this.resetStream(context, quicStream, errorCode, true);
            }
        }
        this.fireReset(context, streamId, errorCode);
    }

    /** 应用取消这条 stream：两个方向都终止，已接收的消息以 bad 的 {@code LastHttpContent} 收尾。 */
    private void cancel(ProtoContext context, long errorCode) throws Throwable {
        this.decoder.inboundAborted("HTTP/3: the stream was cancelled");
        this.encoder.abandon();
        SoChannel<?> channel = context.getChannel();
        if (channel instanceof QuicStreamChannel quicStream) {
            this.resetStream(context, quicStream, errorCode, true);
        }
    }

    /**
     * 复位 QUIC stream。RESET_STREAM 的 final size 必须是这条 stream 已经发出的字节数。
     * @param stopSending 是否同时请求对端停止发送
     */
    private void resetStream(ProtoContext context, QuicStreamChannel stream, long errorCode, boolean stopSending) {
        Http3FrameEncoder frameEncoder = context.context(Http3FrameEncoder.class);
        try {
            if (stopSending) {
                stream.sendStop(errorCode);
            }
            stream.sendReset(errorCode, frameEncoder != null ? frameEncoder.writtenBytes() : 0L);
        } catch (RuntimeException failure) {
            // The transport could not accept the reset; end the sending direction cleanly instead.
            logger.warn("channel(" + stream.getChannelId() + ") cannot reset stream " + stream.getStreamId() + " with 0x" + Long.toHexString(errorCode) + ": " + failure.getMessage());
            try {
                if (stream.getSslContext() != null) {
                    stream.shutdownOutput();
                } else {
                    stream.close();
                }
            } catch (Exception ignored) {
                // The stream is already gone.
            }
        }
    }

    private void fireReset(ProtoContext context, long streamId, long errorCode) {
        if (!(context.getChannel() instanceof NetChannel)) {
            return;
        }
        try {
            context.fireEventRcv(Http3ResetEvent.class, new Http3ResetEvent(streamId, errorCode));
        } catch (Throwable e) {
            logger.error("Error occurred while publishing HTTP/3 reset event, stream " + streamId, e);
        }
    }
}
