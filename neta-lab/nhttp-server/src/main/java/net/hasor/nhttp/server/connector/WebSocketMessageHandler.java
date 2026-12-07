/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.nio.charset.StandardCharsets;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.websocket.PongWebSocketEvent;
import net.hasor.neta.codec.http.websocket.WebSocketCloseEvent;
import net.hasor.neta.codec.http.websocket.WebSocketMessage;
import net.hasor.nhttp.server.WebSocketHandler;
import net.hasor.nhttp.server.WebSocketSession;
import net.hasor.nhttp.server.internal.DefaultWebSocketSession;

/** Dispatches validated, complete messages; control frames belong to the message codec. */
class WebSocketMessageHandler implements ProtoHandler<WebSocketMessage, Object> {
    private static final Logger  logger = Logger.getLogger(WebSocketMessageHandler.class);
    private              boolean closeNotified;

    @Override
    public ProtoStatus onMessage(ProtoContext ctx, ProtoRcvQueue<WebSocketMessage> src, ProtoSndQueue<Object> dst) {
        while (src.hasMore()) {
            WebSocketMessage message = src.takeMessage();
            if (message == null) {
                continue;
            }

            try {
                WebSocketHandler handler = ctx.context(WebSocketHandler.class);
                WebSocketSession session = ctx.context(WebSocketSession.class);
                if (handler == null || session == null || !session.isOpen()) {
                    continue;
                }

                ByteBuf content = message.content();
                switch (message.type()) {
                    case TEXT:
                        handler.onMessage(session, content.getString(0, content.readableBytes(), StandardCharsets.UTF_8));
                        break;
                    case BINARY:
                        byte[] bytes = new byte[content.readableBytes()];
                        content.getBytes(0, bytes);
                        handler.onMessage(session, bytes);
                        break;
                    default:
                        break;
                }
            } catch (Throwable failure) {
                notifyError(ctx, failure);
            } finally {
                message.release();
            }
        }
        return ProtoStatus.Next;
    }

    @Override
    public boolean onEvent(ProtoContext ctx, SoEvent event) {
        if (event.getData() instanceof PongWebSocketEvent) {
            ((PongWebSocketEvent) event.getData()).release();
            return false;
        } else if (event.getData() instanceof WebSocketCloseEvent close) {
            WebSocketSession session = ctx.context(WebSocketSession.class);
            if (session instanceof DefaultWebSocketSession) {
                ((DefaultWebSocketSession) session).markCloseReceived();
            }
            notifyClose(ctx, close.statusCode(), close.reason());
        }
        return true;
    }

    @Override
    public void onClose(ProtoContext ctx) {
        WebSocketSession session = ctx.context(WebSocketSession.class);
        if (session instanceof DefaultWebSocketSession) {
            ((DefaultWebSocketSession) session).markClosed();
        }
        notifyClose(ctx, 1006, "");
    }

    private void notifyClose(ProtoContext ctx, int code, String reason) {
        if (this.closeNotified) {
            return;
        }

        this.closeNotified = true;

        WebSocketHandler handler = ctx.context(WebSocketHandler.class);
        WebSocketSession session = ctx.context(WebSocketSession.class);
        if (handler != null && session != null) {
            try {
                handler.onClose(session, code, StringUtils.defaultString(reason));
            } catch (Throwable failure) {
                notifyError(ctx, failure);
            }
        }
    }

    private void notifyError(ProtoContext ctx, Throwable failure) {

        WebSocketHandler handler = ctx.context(WebSocketHandler.class);
        WebSocketSession session = ctx.context(WebSocketSession.class);
        if (handler != null && session != null) {
            try {
                handler.onError(session, failure);
            } catch (Throwable observerFailure) {
                logger.warn("WebSocketHandler.onError() threw an exception", observerFailure);
            }
        }
    }

    @Override
    public ProtoStatus onError(ProtoContext ctx, Throwable failure, ProtoExceptionHolder holder) {
        notifyError(ctx, failure);
        return ProtoStatus.Next;
    }
}
