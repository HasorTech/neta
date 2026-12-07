/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoDuplex;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.h2.Http2ResetEvent;

/** Optional HTTP object layer for inbound decoding and negotiated outbound response compression. */
public final class HttpBodyCodingDuplex implements ProtoDuplex<HttpObject, HttpObject, HttpObject, HttpObject> {
    private final int maxDecodedBytes;

    public HttpBodyCodingDuplex() {
        this(HttpBodyCodingDecoder.DEFAULT_MAX_DECODED_BYTES);
    }

    public HttpBodyCodingDuplex(int maxDecodedBytes) {
        if (maxDecodedBytes <= 0) {
            throw new IllegalArgumentException("maxDecodedBytes must be positive");
        }

        this.maxDecodedBytes = maxDecodedBytes;
    }

    @Override
    public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) {
        HttpBodyCodingContext codingContext = new HttpBodyCodingContext();
        codingContext.exchange.enabled = true;
        context.context(HttpBodyCodingContext.class, codingContext);
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) {
        HttpBodyCodingContext codingContext = context.context(HttpBodyCodingContext.class);
        if (event.getData() instanceof Http2ResetEvent) {
            codingContext.inbound.event(event);
            codingContext.outbound.event(event);
            return true;
        }
        return (isRcv ? codingContext.inbound : codingContext.outbound).event(event);
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<HttpObject> rcvUp, ProtoSndQueue<HttpObject> rcvDown, ProtoRcvQueue<HttpObject> sndUp, ProtoSndQueue<HttpObject> sndDown) throws Throwable {
        HttpBodyCodingContext codingContext = context.context(HttpBodyCodingContext.class);
        return isRcv ? codingContext.inbound.process(context, rcvUp, rcvDown, this.maxDecodedBytes, null) : codingContext.outbound.process(context, sndUp, sndDown, 0, null);
    }

    @Override
    public void onClose(ProtoContext context) {
        HttpBodyCodingContext codingContext = context.context(HttpBodyCodingContext.class);
        if (codingContext != null) {
            codingContext.inbound.close();
            codingContext.outbound.close();
            codingContext.exchange.close();
        }
    }
}
