/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.websocket;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/**
 * Duplex wrapper that exposes the websocket message layer after the handshake.
 * <p>
 * It combines {@link WebSocketMessageDecoder} and {@link WebSocketMessageEncoder}
 * so application handlers can work directly with {@link WebSocketMessage} objects.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-03-22
 */
public class WebSocketMessageDuplex implements ProtoDuplex<WebSocketFrame, WebSocketMessage, WebSocketMessage, WebSocketFrame> {
    private final WebSocketMessageDecoder decoder;
    private final WebSocketMessageEncoder encoder;

    /**
     * Create a message duplexer with default inbound and outbound handlers.
     */
    public WebSocketMessageDuplex() {
        this(false, Integer.MAX_VALUE, 0);
    }

    /**
     * Create a message duplexer with inbound fragment aggregation control.
     * @param aggregateFragments whether fragmented inbound messages should be aggregated
     */
    public WebSocketMessageDuplex(boolean aggregateFragments) {
        this(aggregateFragments, Integer.MAX_VALUE, 0);
    }

    /**
     * Create a message duplexer with inbound aggregation and message size limits.
     * @param aggregateFragments whether fragmented inbound messages should be aggregated
     * @param maxMessagePayloadLength maximum allowed payload length per logical inbound message
     */
    public WebSocketMessageDuplex(boolean aggregateFragments, int maxMessagePayloadLength) {
        this(aggregateFragments, maxMessagePayloadLength, 0);
    }

    /**
     * Create a message duplexer with outbound auto-fragmentation settings.
     * @param maxFramePayloadLength maximum payload length per outbound frame
     */
    public WebSocketMessageDuplex(int maxFramePayloadLength) {
        this(false, Integer.MAX_VALUE, maxFramePayloadLength);
    }

    /**
     * Create a message duplexer with inbound and outbound size policies.
     * @param aggregateFragments whether fragmented inbound messages should be aggregated
     * @param maxMessagePayloadLength maximum allowed payload length per logical inbound message
     * @param maxFramePayloadLength maximum payload length per outbound frame
     */
    public WebSocketMessageDuplex(boolean aggregateFragments, int maxMessagePayloadLength, int maxFramePayloadLength) {
        this.decoder = new WebSocketMessageDecoder(aggregateFragments, maxMessagePayloadLength);
        this.encoder = new WebSocketMessageEncoder(maxFramePayloadLength);
    }

    /**
     * Initialize the nested inbound and outbound handlers.
     */
    @Override
    public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) throws Throwable {
        this.decoder.onInit(name, rcvSize, context);
        this.encoder.onInit(name, sndSize, context);
    }

    /**
     * Activate the nested inbound and outbound handlers.
     */
    @Override
    public void onActive(ProtoContext context) throws Throwable {
        this.decoder.onActive(context);
        this.encoder.onActive(context);
    }

    /**
     * Forward events to the handler that owns the current direction.
     */
    @Override
    public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) throws Throwable {
        if (isRcv) {
            return this.decoder.onEvent(context, event);
        } else {
            return this.encoder.onEvent(context, event);
        }
    }

    /**
     * Decode inbound frames and encode outbound messages.
     */
    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean isRcv,                    //
            ProtoRcvQueue<WebSocketFrame> rcvUp, ProtoSndQueue<WebSocketMessage> rcvDown,//
            ProtoRcvQueue<WebSocketMessage> sndUp, ProtoSndQueue<WebSocketFrame> sndDown) throws Throwable {
        if (isRcv) {
            return this.decoder.onMessage(context, rcvUp, rcvDown);
        } else {
            return this.encoder.onMessage(context, sndUp, sndDown);
        }
    }

    /**
     * Forward errors to the handler that owns the current direction.
     */
    @Override
    public ProtoStatus onError(ProtoContext context, boolean isRcv, Throwable e, ProtoExceptionHolder eh) throws Throwable {
        if (isRcv) {
            return this.decoder.onError(context, e, eh);
        } else {
            return this.encoder.onError(context, e, eh);
        }
    }

    /**
     * Close the nested inbound and outbound handlers.
     */
    @Override
    public void onClose(ProtoContext context) {
        this.decoder.onClose(context);
        this.encoder.onClose(context);
    }
}
