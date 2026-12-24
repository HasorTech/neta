/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.protobuf;
import com.google.protobuf.MessageLite;
import com.google.protobuf.Parser;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoDuplex;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/** A framed Protobuf pipeline with independently typed inbound and outbound messages. */
public final class ProtobufDuplex<I extends MessageLite, O extends MessageLite> implements ProtoDuplex<ByteBuf, I, O, ByteBuf> {
    private final ProtobufDecoder<I> decoder;
    private final ProtobufEncoder<O> encoder = new ProtobufEncoder<>();

    public ProtobufDuplex(Parser<I> parser) {
        this.decoder = new ProtobufDecoder<>(parser);
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<I> rcvDown, ProtoRcvQueue<O> sndUp, ProtoSndQueue<ByteBuf> sndDown) {
        return isRcv ? this.decoder.onMessage(context, rcvUp, rcvDown) : this.encoder.onMessage(context, sndUp, sndDown);
    }
}
