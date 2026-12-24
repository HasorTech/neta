/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.mcp;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiEncoder;
import net.hasor.neta.codec.ai.AiFraming;

/** McpMessage encoder, using {@link AiFraming#JSON_LINES} by default. */
public final class McpEncoder extends AiEncoder<McpMessage> {
    public McpEncoder() {
        this(AiFraming.JSON_LINES);
    }

    public McpEncoder(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public McpEncoder(AiFraming framing, int maxMessageBytes) {
        super(framing, maxMessageBytes);
    }
}
