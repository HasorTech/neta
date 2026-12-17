/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/** Extracts binary payloads without copying. Empty chunks are consumed and text is rejected. */
public final class WebSocketMessageByteBufDecoder implements ProtoHandler<WebSocketMessage, ByteBuf> {
    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<WebSocketMessage> inbound, ProtoSndQueue<ByteBuf> decoded) {
        while (inbound.hasMore() && decoded.hasSlot()) {
            WebSocketMessage message = inbound.peekMessage();
            if (message.type() != WebSocketOpcode.BINARY) {
                inbound.takeMessage().release();
                throw new WebSocketProtocolViolationException(WebSocketCode.UNSUPPORTED_DATA, "Expected binary WebSocket data");
            }

            // A rejected offer leaves the original message and its content in the source queue.
            if (message.content().readableBytes() > 0 && !InternalUtils.offerOwned(decoded, message.content().retain())) {
                break;
            }
            inbound.takeMessage().release();
        }
        return ProtoStatus.Next;
    }
}
