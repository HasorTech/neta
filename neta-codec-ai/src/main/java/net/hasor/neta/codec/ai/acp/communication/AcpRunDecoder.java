/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.acp.communication;
import java.util.Map;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiFraming;

/** AcpRunMessage decoder, using {@link AiFraming#JSON} by default. */
public final class AcpRunDecoder extends AiDecoder<AcpRunMessage> {
    private final String bodyType;

    public AcpRunDecoder(String bodyType) {
        this(bodyType, AiFraming.JSON, DEFAULT_MAX_BYTES);
    }

    public AcpRunDecoder() {
        this(AiFraming.JSON);
    }

    public AcpRunDecoder(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public AcpRunDecoder(AiFraming framing, int maxMessageBytes) {
        this(null, framing, maxMessageBytes);
    }

    public AcpRunDecoder(String bodyType, AiFraming framing, int maxMessageBytes) {
        super(framing, maxMessageBytes);
        this.bodyType = bodyType;
    }

    @Override
    protected AcpRunMessage message(Map<String, Object> fields) {
        return new AcpRunMessage(bodyType, fields);
    }
}
