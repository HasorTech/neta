/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.mcp;
import java.util.Map;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiFraming;

public final class McpDecoder extends AiDecoder<McpMessage> {
    public McpDecoder() {
        this(AiFraming.JSON_LINES);
    }

    public McpDecoder(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public McpDecoder(AiFraming framing, int maxMessageBytes) {
        super(framing, maxMessageBytes);
    }

    @Override
    protected McpMessage message(Map<String, Object> fields) {
        return new McpMessage(fields);
    }
}
