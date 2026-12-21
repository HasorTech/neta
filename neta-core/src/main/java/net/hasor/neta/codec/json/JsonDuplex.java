/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.json;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoDuplex;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoEvent;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/** Independent streaming JSON reader and writer for one connection. */
public final class JsonDuplex implements ProtoDuplex<ByteBuf, JsonToken, JsonToken, ByteBuf> {
    private final JsonDecoder decoder;
    private final JsonEncoder encoder;

    public JsonDuplex() {
        this(8192);
    }

    public JsonDuplex(int chunkSize) {
        this(chunkSize, 256, 65536, 1024);
    }

    public JsonDuplex(int chunkSize, int maxDepth, int maxFieldLength, int maxNumberLength) {
        this.decoder = new JsonDecoder(chunkSize, maxDepth, maxFieldLength, maxNumberLength);
        this.encoder = new JsonEncoder(maxDepth);
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) {
        return isRcv ? this.decoder.onEvent(context, event) : this.encoder.onEvent(context, event);
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, boolean isRcv, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<JsonToken> rcvDown, ProtoRcvQueue<JsonToken> sndUp, ProtoSndQueue<ByteBuf> sndDown) {
        return isRcv ? this.decoder.onMessage(context, rcvUp, rcvDown) : this.encoder.onMessage(context, sndUp, sndDown);
    }
}
