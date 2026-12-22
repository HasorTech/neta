/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.acp;
import java.util.Map;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiFraming;

/**
 * One decoder per stream. A valid initialize request or response selects the level for
 * later messages. Use an explicit version when attaching to an initialized stream.
 */
public final class AcpDecoder extends AiDecoder<AcpMessage> {
    private AcpVersion version;

    public AcpDecoder(AcpVersion version) {
        this(version, AiFraming.JSON_LINES, DEFAULT_MAX_BYTES);
    }

    public AcpDecoder() {
        this(AiFraming.JSON_LINES);
    }

    public AcpDecoder(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public AcpDecoder(AiFraming framing, int maxMessageBytes) {
        super(framing, maxMessageBytes);
    }

    public AcpDecoder(AcpVersion version, AiFraming framing, int maxMessageBytes) {
        super(framing, maxMessageBytes);
        this.version = java.util.Objects.requireNonNull(version);
    }

    @Override
    protected AcpMessage message(Map<String, Object> fields) {
        var message = new AcpMessage(version, fields);
        // Commit only after a valid initialize request or reply.
        if ("initialize".equals(message.getMethod()) || message.getResult() instanceof Map<?, ?> result && result.containsKey("protocolVersion")) {
            version = message.getSchema();
        }
        return message;
    }
}
