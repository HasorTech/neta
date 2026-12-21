/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.base64;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoDuplex;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/** Independent incremental Base64 streams for the two directions of one connection. */
public final class Base64Duplex implements ProtoDuplex<ByteBuf, ByteBuf, ByteBuf, ByteBuf> {
    private final Base64Decoder decoder;
    private final Base64Encoder encoder;

    public Base64Duplex() {
        this(Base64Mode.STANDARD);
    }

    public Base64Duplex(Base64Mode mode) {
        this.decoder = new Base64Decoder(mode);
        this.encoder = new Base64Encoder(mode);
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) {
        return (isRcv ? this.decoder : this.encoder).onEvent(context, event);
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> rcvDown, ProtoRcvQueue<ByteBuf> sndUp, ProtoSndQueue<ByteBuf> sndDown) {
        return isRcv ? this.decoder.onMessage(context, rcvUp, rcvDown) : this.encoder.onMessage(context, sndUp, sndDown);
    }
}
