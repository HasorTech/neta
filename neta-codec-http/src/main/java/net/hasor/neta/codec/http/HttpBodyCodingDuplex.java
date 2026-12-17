/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;
import java.util.stream.Collectors;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoDuplex;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.h2.Http2ResetEvent;

/** Optional HTTP object layer for inbound decoding and negotiated outbound response compression. */
public final class HttpBodyCodingDuplex implements ProtoDuplex<HttpObject, HttpObject, HttpObject, HttpObject> {
    private final long                maxDecodedBytes;
    private final int                 decodedChunkBytes;
    private final Set<HttpBodyCoding> enabled;
    private final String              acceptEncoding;

    public HttpBodyCodingDuplex() {
        this(HttpBodyCodingDecoder.DEFAULT_MAX_DECODED_BYTES);
    }

    public HttpBodyCodingDuplex(long maxDecodedBytes) {
        this(maxDecodedBytes, HttpBodyCodingDecoder.DEFAULT_DECODED_CHUNK_BYTES);
    }

    public HttpBodyCodingDuplex(long maxDecodedBytes, int decodedChunkBytes, HttpBodyCoding... codings) {
        this.maxDecodedBytes = HttpBodyCodingDecoder.checkMaxDecodedBytes(maxDecodedBytes);
        this.decodedChunkBytes = HttpBodyCodingDecoder.checkDecodedChunkBytes(decodedChunkBytes);

        EnumSet<HttpBodyCoding> enabled = EnumSet.noneOf(HttpBodyCoding.class);
        Collections.addAll(enabled, codings.length == 0 ? HttpBodyCoding.values() : codings);
        this.enabled = Set.copyOf(enabled);
        this.acceptEncoding = enabled.stream().map(HttpBodyCoding::token).collect(Collectors.joining(", "));
    }

    @Override
    public void onInit(String name, int rcvSize, int sndSize, ProtoContext context) {
        var exchange = new HttpBodyCodingContext.Exchange(this.enabled, this.acceptEncoding);
        context.context(HttpBodyCodingContext.class, new HttpBodyCodingContext(exchange, this.maxDecodedBytes, this.decodedChunkBytes));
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
        return isRcv ? codingContext.inbound.process(context, rcvUp, rcvDown, null) : codingContext.outbound.process(context, sndUp, sndDown, null);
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
