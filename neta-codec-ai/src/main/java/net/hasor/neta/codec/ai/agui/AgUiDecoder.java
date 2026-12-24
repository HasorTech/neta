/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.agui;
import java.util.Map;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiFraming;
import net.hasor.neta.codec.ai.AiProtobuf;
import net.hasor.neta.codec.ai.protobuf.ProtobufSchema;

/** AgUiMessage decoder, using {@link AiFraming#JSON} by default. */
public final class AgUiDecoder extends AiDecoder<AgUiMessage> {
    public AgUiDecoder() {
        this(AiFraming.JSON);
    }

    public AgUiDecoder(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public AgUiDecoder(AiFraming framing, int maxMessageBytes) {
        super(framing, maxMessageBytes);
    }

    @Override
    protected AgUiMessage message(Map<String, Object> fields) {
        return new AgUiMessage(fields);
    }

    /** Binary AG-UI event stream, including the four-byte length. */
    public ProtoHandler<ByteBuf, AgUiMessage> protobuf() {
        ProtobufSchema.requireRuntime();
        return AiProtobuf.LENGTH_PREFIXED.decoder(AgUiProtobuf::decode, maxMessageBytes());
    }
}
