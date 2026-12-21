/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.sse;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoDuplex;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/** Decodes received event streams and encodes outgoing events independently. */
public final class SseDuplex implements ProtoDuplex<ByteBuf, SseEvent, SseEvent, ByteBuf> {
    private final SseDecoder decoder;
    private final SseEncoder encoder = new SseEncoder();

    public SseDuplex() {
        this(SseDecoder.DEFAULT_MAX_EVENT_BYTES);
    }

    public SseDuplex(int maxEventBytes) {
        this.decoder = new SseDecoder(maxEventBytes);
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<SseEvent> rcvDown, ProtoRcvQueue<SseEvent> sndUp, ProtoSndQueue<ByteBuf> sndDown) {
        return isRcv ? this.decoder.onMessage(context, rcvUp, rcvDown) : this.encoder.onMessage(context, sndUp, sndDown);
    }
}
