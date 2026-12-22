/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.mcp;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiDuplex;
import net.hasor.neta.codec.ai.AiFraming;

/** McpMessage duplex, using {@link AiFraming#JSON_LINES} by default. */
public final class McpDuplex extends AiDuplex<McpMessage> {
    public McpDuplex() {
        this(AiFraming.JSON_LINES);
    }

    public McpDuplex(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public McpDuplex(AiFraming framing, int maxMessageBytes) {
        super(new McpDecoder(framing, maxMessageBytes), new McpEncoder(framing, maxMessageBytes));
    }

    public McpDuplex(McpVersion version, AiFraming framing, int maxMessageBytes) {
        super(new McpDecoder(version, framing, maxMessageBytes), new McpEncoder(framing, maxMessageBytes));
    }
}
