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

/** Wraps each outgoing buffer in a binary WebSocket message for the current stream. */
public final class WebSocketMessageByteBufEncoder implements ProtoHandler<ByteBuf, WebSocketMessage> {
    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> outbound, ProtoSndQueue<WebSocketMessage> encoded) {
        while (outbound.hasMore() && encoded.hasSlot()) {
            long streamId = InternalUtils.resolveStreamId(context);
            WebSocketMessage message = WebSocketUtils.binaryMessage(outbound.peekMessage().retain());
            message.streamId(streamId);
            if (!InternalUtils.offerOwned(encoded, message)) {
                break;
            }
            outbound.takeMessage().release();
        }
        return ProtoStatus.Next;
    }
}
