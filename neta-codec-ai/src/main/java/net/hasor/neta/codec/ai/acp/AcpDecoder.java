/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.acp;
import java.util.Map;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiFraming;

public final class AcpDecoder extends AiDecoder<AcpMessage> {
    public AcpDecoder() {
        this(AiFraming.JSON_LINES);
    }

    public AcpDecoder(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public AcpDecoder(AiFraming framing, int maxMessageBytes) {
        super(framing, maxMessageBytes);
    }

    @Override
    protected AcpMessage message(Map<String, Object> fields) {
        return new AcpMessage(fields);
    }
}
