/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.agui;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiEncoder;
import net.hasor.neta.codec.ai.AiFraming;
import net.hasor.neta.codec.ai.AiProtobuf;
import net.hasor.neta.codec.ai.protobuf.ProtobufSchema;

/** AgUiMessage encoder, using {@link AiFraming#JSON} by default. */
public final class AgUiEncoder extends AiEncoder<AgUiMessage> {
    public AgUiEncoder() {
        this(AiFraming.JSON);
    }

    public AgUiEncoder(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public AgUiEncoder(AiFraming framing, int maxMessageBytes) {
        super(framing, maxMessageBytes);
    }

    /** Binary AG-UI event stream, including the four-byte length. */
    public ProtoHandler<AgUiMessage, ByteBuf> protobuf() {
        ProtobufSchema.requireRuntime();
        return AiProtobuf.LENGTH_PREFIXED.encoder(AgUiProtobuf::encode, maxMessageBytes());
    }
}
