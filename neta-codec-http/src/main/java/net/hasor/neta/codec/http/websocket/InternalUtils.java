/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import net.hasor.cobble.CollectionUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.SoUtils;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.PartitionKey;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2ErrorCode;
import net.hasor.neta.codec.http.h2.Http2ResetEvent;
import net.hasor.neta.codec.http.h2.Http2StreamCloseEvent;

/**
 * Package-private websocket helpers used only by the local codec implementation.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-04-09
 */
final class InternalUtils {
    private static final Logger logger            = Logger.getLogger(InternalUtils.class);
    private static final String WS_CLOSE_SENT_KEY = "neta.websocket.close.sent";

    private InternalUtils() {
    }

    enum CloseOutputRequest {
        INSTANCE
    }

    static void completeCloseHandshake(ProtoContext context) throws Throwable {
        if (resolveHttpVersion(context).majorVersion() == 2 && resolveHttpScope(context) == HttpScope.STREAM) {
            context.fireEventSnd(CloseOutputRequest.class, CloseOutputRequest.INSTANCE);
        } else if (context.getChannel() instanceof QuicStreamChannel stream) {
            stream.shutdownOutput();
        } else {
            executeCloseAction(context, WebSocketCloseType.TERMINATE);
        }
    }

    private static final class Http2CloseState {
        private final boolean        abort;
        // Borrowed identity follows extension replacements until the frame encoder accepts it.
        private       WebSocketFrame terminalFrame;

        private Http2CloseState(boolean abort) {
            this.abort = abort;
        }
    }

    static void sendCloseReply(ProtoContext context, InternalWebSocketMessage reply, boolean abort) {
        if (!abort && context.getChannel() instanceof QuicStreamChannel stream) {
            // Finish this request stream once the CLOSE reply has reached the QUIC send queue.
            reply.send(context).onFinal(sent -> {
                if (sent.isCancelled() || sent.getCause() != null) {
                    stream.close();
                } else {
                    stream.shutdownOutput();
                }
            });
            return;
        }
        if (resolveHttpVersion(context).majorVersion() != 2 || resolveHttpScope(context) != HttpScope.STREAM) {
            executeCloseAction(context, WebSocketCloseType.SEND_CLOSE_AND_TERMINATE, reply.send(context));
            return;
        }

        context.context(Http2CloseState.class, new Http2CloseState(abort));
        reply.endHttp2Stream = true;
        reply.send(context).onFinal(sent -> {
            if (sent.isCancelled() || sent.getCause() != null) {
                executeCloseAction(context, WebSocketCloseType.TERMINATE);
            }
        });
    }

    static void markTerminalFrame(ProtoContext context, WebSocketFrame frame) {
        Http2CloseState state = context.context(Http2CloseState.class);
        if (state != null) {
            state.terminalFrame = frame;
        }
    }

    static boolean isTerminalFrame(ProtoContext context, WebSocketFrame frame) {
        if (frame.opcode() != WebSocketOpcode.CLOSE) {
            return false;
        }

        Http2CloseState state = context.context(Http2CloseState.class);
        return state != null && state.terminalFrame == frame;
    }

    static void replaceTerminalFrame(ProtoContext context, WebSocketFrame previous, WebSocketFrame next) {
        if (previous.opcode() != WebSocketOpcode.CLOSE) {
            return;
        }

        Http2CloseState state = context.context(Http2CloseState.class);
        if (state != null && state.terminalFrame == previous) {
            state.terminalFrame = next;
        }
    }

    static void finishHttp2Close(ProtoContext context, Http2StreamCloseEvent event) {
        if (event.inbound() || event.streamId() != resolveStreamId(context)) {
            return;
        }

        Http2CloseState state = context.context(Http2CloseState.class);
        context.context(Http2CloseState.class, null);
        if (state != null && state.abort) {
            executeCloseAction(context, WebSocketCloseType.TERMINATE);
        }
    }

    static List<WebSocketExtensionResult> parseExtensions(String extensions) {
        if (StringUtils.isBlank(extensions)) {
            return Collections.emptyList();
        }

        return WebSocketExtensionResult.parse(extensions);
    }

    static List<WebSocketExtensionResult> parseExtensions(List<String> extensions) {
        if (CollectionUtils.isEmpty(extensions)) {
            return Collections.emptyList();
        }

        List<WebSocketExtensionResult> results = new ArrayList<>(extensions.size());
        for (String extension : extensions) {
            if (StringUtils.isBlank(extension)) {
                continue;
            }

            results.addAll(WebSocketExtensionResult.parse(extension));
        }

        return results.isEmpty() ? Collections.emptyList() : results;
    }

    static List<WebSocketExtensionRuntime> resolveRuntimeExtensions(List<WebSocketExtensionResult> extensionResults, WebSocketSettings settings) {
        if (settings == null || CollectionUtils.isEmpty(extensionResults)) {
            return Collections.emptyList();
        }

        List<WebSocketExtensionRuntime> runtimeExtensions = new ArrayList<>(extensionResults.size());
        for (WebSocketExtensionResult result : extensionResults) {
            WebSocketExtensionRuntime runtimeExtension = null;
            for (WebSocketExtension support : settings.extensionSupports()) {
                if (support == null || !StringUtils.equalsIgnoreCase(support.extensionName(), result.name())) {
                    continue;
                }

                WebSocketExtensionResult negotiated = support.parseNegotiatedExtension(result.asHeaderValue());
                if (negotiated == null) {
                    break;
                }

                runtimeExtension = support.createRuntimeExtension(negotiated);
                break;
            }

            if (runtimeExtension != null) {
                runtimeExtensions.add(runtimeExtension);
            }
        }

        return runtimeExtensions.isEmpty() ? Collections.emptyList() : runtimeExtensions;
    }

    static void validateControlPayload(WebSocketOpcode opcode, ByteBuf content, boolean senderIsClient) {
        if (content != null && content.readableBytes() > 125) {
            throw new WebSocketProtocolViolationException(WebSocketCode.PROTOCOL_ERROR, "control frame payload must not exceed 125 bytes.");
        }

        if (opcode == WebSocketOpcode.CLOSE) {
            validateClosePayload(content, senderIsClient);
        }
    }

    private static void validateClosePayload(ByteBuf content, boolean senderIsClient) {
        if (content == null || content.readableBytes() == 0) {
            return;
        }
        if (content.readableBytes() == 1) {
            throw new WebSocketProtocolViolationException(WebSocketCode.PROTOCOL_ERROR, "close frame payload must be either empty or at least 2 bytes.");
        }

        int statusCode = ((content.getByte(0) & 0xFF) << 8) | (content.getByte(1) & 0xFF);
        validateCloseStatusCode(statusCode, senderIsClient);

        int reasonLen = content.readableBytes() - 2;
        if (reasonLen <= 0) {
            return;
        }

        byte[] reasonBytes = new byte[reasonLen];
        content.getBytes(2, reasonBytes, 0, reasonLen);
        decodeUtf8(reasonBytes, "close frame reason must be valid UTF-8.");
    }

    static void validateCloseStatusCode(int statusCode, boolean senderIsClient) {
        if (statusCode < WebSocketCode.NORMAL_CLOSURE || statusCode >= 5000) {
            throw new WebSocketProtocolViolationException(WebSocketCode.PROTOCOL_ERROR, "close frame status code is invalid: " + statusCode);
        }
        if (statusCode == WebSocketCode.NO_STATUS || statusCode == WebSocketCode.ABNORMAL_CLOSURE) {
            throw new WebSocketProtocolViolationException(WebSocketCode.PROTOCOL_ERROR, "close frame status code is invalid: " + statusCode);
        }

        if (statusCode == WebSocketCode.MANDATORY_EXTENSION) {
            if (!senderIsClient) {
                throw new WebSocketProtocolViolationException(WebSocketCode.PROTOCOL_ERROR, "close frame status code is invalid: " + statusCode);
            }
            return;
        }

        if (statusCode == WebSocketCode.RESERVED || statusCode == 1012 || statusCode == 1013 || statusCode == 1014 || statusCode == WebSocketCode.TLS_HANDSHAKE) {
            throw new WebSocketProtocolViolationException(WebSocketCode.PROTOCOL_ERROR, "close frame status code is invalid: " + statusCode);
        }

        if (!(statusCode < 1016 || statusCode >= 3000)) {
            throw new WebSocketProtocolViolationException(WebSocketCode.PROTOCOL_ERROR, "close frame status code is invalid: " + statusCode);
        }
    }

    static String decodeUtf8(byte[] bytes, String errorMessage) {
        CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder();
        decoder.onMalformedInput(CodingErrorAction.REPORT);
        decoder.onUnmappableCharacter(CodingErrorAction.REPORT);

        try {
            return decoder.decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException e) {
            throw new WebSocketProtocolViolationException(WebSocketCode.INVALID_DATA, errorMessage, e);
        }
    }

    static boolean hasCloseSent(ProtoContext context) {
        return context != null && context.getChannel() != null && Boolean.TRUE.equals(context.getChannel().getAttribute(closeSentKey(context)));
    }

    static void markCloseSent(ProtoContext context) {
        setCloseSent(context, true);
    }

    static void clearCloseState(ProtoContext context) {
        setCloseSent(context, false);
        if (context != null) {
            context.context(Http2CloseState.class, null);
        }
    }

    static void executeCloseAction(ProtoContext context, WebSocketCloseType actionType) {
        executeCloseAction(context, actionType, null);
    }

    static void executeCloseAction(ProtoContext context, WebSocketCloseType actionType, Future<?> future) {
        HttpVersion version = resolveHttpVersion(context);
        HttpScope scope = resolveHttpScope(context);
        // HTTP/1 owns a TCP connection. HTTP/3 owns just the current QUIC request channel.
        if ((version.majorVersion() == 1 && scope == HttpScope.CONNECTION) || (context != null && context.getChannel() instanceof QuicStreamChannel)) {
            executeChannelAction(context, actionType, future);
        } else if (version.majorVersion() == 2 && scope == HttpScope.STREAM) {
            executeHttp2StreamAction(context, actionType, future);
        } else {
            unsupportedCloseAction(context, actionType, version, scope);
        }
    }

    static HttpVersion resolveHttpVersion(ProtoContext context) {
        HttpVersion version = context != null ? context.context(HttpVersion.class) : null;
        return version != null ? version : HttpVersion.HTTP_1_1;
    }

    static HttpScope resolveHttpScope(ProtoContext context) {
        HttpScope scope = context != null ? context.context(HttpScope.class) : null;
        return scope != null ? scope : HttpScope.CONNECTION;
    }

    static PartitionKey handshakePartition(ProtoContext context, HttpObject msg) {
        if (msg != null && msg.streamId() > 0 && isHttp2StreamMessage(context, msg)) {
            return PartitionKey.newKey(msg.streamId());
        }

        PartitionKey key = PartitionKey.findKey(context);
        return key != null ? key : PartitionKey.defaultKey();
    }

    private static boolean isHttp2StreamMessage(ProtoContext context, HttpObject msg) {
        if (context.getChannel() instanceof QuicStreamChannel) {
            return false;
        }
        if (resolveHttpScope(context) == HttpScope.STREAM) {
            return true;
        }
        if (msg instanceof HttpRequest) {
            return ((HttpRequest) msg).protocolVersion().majorVersion() == 2;
        }
        if (msg instanceof HttpResponse) {
            return ((HttpResponse) msg).protocolVersion().majorVersion() == 2;
        }

        HttpVersion version = context.context(HttpVersion.class);
        return version != null && version.majorVersion() == 2;
    }

    // Both HTTP/2 and HTTP/3 open a WebSocket tunnel with extended CONNECT.
    static boolean supportsExtendedConnect(HttpVersion version) {
        return version != null && (version.majorVersion() == 2 || version.majorVersion() == 3);
    }

    static boolean isWebSocketConnect(HttpMessageParts request) {
        if (request == null || !supportsExtendedConnect(request.protocolVersion())) {
            return false;
        }
        if (!HttpMethod.CONNECT.equals(request.method())) {
            return false;
        }

        return StringUtils.equalsIgnoreCase(HttpHeaderValues.WEBSOCKET, request.header(HttpHeaderNames.PSEUDO_PROTOCOL));
    }

    static boolean isSuccessfulConnect(HttpMessageParts response) {
        if (response == null || !supportsExtendedConnect(response.protocolVersion()) || response.status() == null) {
            return false;
        }

        int code = response.status().code();
        return code >= 200 && code < 300;
    }

    private static void executeChannelAction(ProtoContext context, WebSocketCloseType actionType, Future<?> future) {
        if (context == null || context.getChannel() == null) {
            return;
        }

        switch (actionType) {
            case SEND_CLOSE_AND_TERMINATE:
                if (future == null) {
                    context.getChannel().close();
                } else {
                    future.onFinal(f -> context.getChannel().close());
                }
                return;
            case TERMINATE:
                context.getChannel().close();
                return;
            default:
                unsupportedCloseAction(context, actionType, resolveHttpVersion(context), resolveHttpScope(context));
        }
    }

    private static void executeHttp2StreamAction(ProtoContext context, WebSocketCloseType actionType, Future<?> future) {
        if (context == null) {
            return;
        }

        long streamId = resolveStreamId(context);
        if (streamId <= 0) {
            unsupportedCloseAction(context, actionType, HttpVersion.HTTP_2_0, HttpScope.STREAM);
            return;
        }

        Runnable closeStream = () -> {
            try {
                Http2ResetEvent resetEvent = new Http2ResetEvent(streamId, Http2ErrorCode.CANCEL).remote(false);
                context.fireEventSnd(Http2ResetEvent.class, resetEvent);
                context.fireEventRcv(Http2ResetEvent.class, new Http2ResetEvent(streamId, Http2ErrorCode.CANCEL).remote(false));
            } catch (Throwable e) {
                throw new IllegalStateException("failed to publish http2 reset event for websocket close. streamId=" + streamId, e);
            }
        };

        switch (actionType) {
            case SEND_CLOSE_AND_TERMINATE:
                if (future == null) {
                    closeStream.run();
                } else {
                    future.onFinal(f -> closeStream.run());
                }
                return;
            case TERMINATE:
                closeStream.run();
                return;
            default:
                unsupportedCloseAction(context, actionType, HttpVersion.HTTP_2_0, HttpScope.STREAM);
        }
    }

    private static void unsupportedCloseAction(ProtoContext context, WebSocketCloseType actionType, HttpVersion version, HttpScope scope) {
        String message = "unsupported websocket close strategy: actionType=" + actionType + ", httpVersion=" + version + ", httpScope=" + scope;
        logger.error(message);
        if (context != null && context.getChannel() != null) {
            context.getChannel().close();
        }

        throw new IllegalStateException(message);
    }

    // The caller passes a new reference. Only a successful offer transfers it to the queue.
    static <T> boolean offerOwned(ProtoSndQueue<T> target, T value) {
        boolean accepted = false;
        try {
            accepted = target.offerMessage(value);
            return accepted;
        } finally {
            if (!accepted) {
                SoUtils.release(value);
            }
        }
    }

    static long resolveStreamId(ProtoContext context) {
        if (context != null && context.getChannel() instanceof QuicStreamChannel stream) {
            return stream.getStreamId();
        }
        PartitionKey partitionKey = context != null ? PartitionKey.findKey(context) : null;
        if (partitionKey == null || PartitionKey.defaultKey().equals(partitionKey)) {
            return 0;
        }

        try {
            return Long.parseLong(partitionKey.getKey());
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    private static void setCloseSent(ProtoContext context, boolean value) {
        if (context == null || context.getChannel() == null) {
            return;
        }

        context.getChannel().setAttribute(closeSentKey(context), value ? Boolean.TRUE : null);
    }

    private static String closeSentKey(ProtoContext context) {
        HttpVersion version = resolveHttpVersion(context);
        HttpScope scope = resolveHttpScope(context);
        if (version.majorVersion() == 2 && scope == HttpScope.STREAM) {
            long streamId = resolveStreamId(context);
            if (streamId > 0) {
                return WS_CLOSE_SENT_KEY + '.' + streamId;
            }
        }
        return WS_CLOSE_SENT_KEY;
    }
}
