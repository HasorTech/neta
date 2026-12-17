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
import net.hasor.neta.channel.ProtoDuplex;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/**
 * Adapts binary WebSocket messages to a byte stream for protocols such as MQTT.
 * Install after {@link WebSocketMessageDuplex} (HttpBoot message mode). Each outbound
 * buffer becomes one binary message. Inbound chunks retain their order, but their
 * boundaries have no significance to the next decoder. Text is unsupported.
 */
public final class WebSocketMessageByteBufDuplex implements ProtoDuplex<WebSocketMessage, ByteBuf, ByteBuf, WebSocketMessage> {
    private final WebSocketMessageByteBufDecoder decoder = new WebSocketMessageByteBufDecoder();
    private final WebSocketMessageByteBufEncoder encoder = new WebSocketMessageByteBufEncoder();

    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean receive, //
            ProtoRcvQueue<WebSocketMessage> inbound, ProtoSndQueue<ByteBuf> decoded, //
            ProtoRcvQueue<ByteBuf> outbound, ProtoSndQueue<WebSocketMessage> encoded) {
        if (receive) {
            return this.decoder.onMessage(context, inbound, decoded);
        } else {
            return this.encoder.onMessage(context, outbound, encoded);
        }
    }
}
