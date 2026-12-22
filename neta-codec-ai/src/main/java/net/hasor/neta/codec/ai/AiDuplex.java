/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoDuplex;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/** Independent receive and send directions for a JSON byte stream. */
public abstract class AiDuplex<T extends AiMessage> implements ProtoDuplex<ByteBuf, T, T, ByteBuf> {
    private final AiDecoder<T> decoder;
    private final AiEncoder<T> encoder;

    protected AiDuplex(AiDecoder<T> decoder, AiEncoder<T> encoder) {
        this.decoder = decoder;
        this.encoder = encoder;
    }

    @Override
    public final boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) {
        return !isRcv || decoder.onEvent(context, event);
    }

    @Override
    public final ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<T> rcvDown, ProtoRcvQueue<T> sndUp, ProtoSndQueue<ByteBuf> sndDown) {
        return isRcv ? decoder.onMessage(context, rcvUp, rcvDown) : encoder.onMessage(context, sndUp, sndDown);
    }
}
