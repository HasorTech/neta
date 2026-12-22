/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.mcp;
import java.util.Map;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiFraming;

/**
 * Select the revision per message from request metadata, resultType or a revision-specific
 * method. Unmarked common messages use the original revision unless a version is supplied.
 */
public final class McpDecoder extends AiDecoder<McpMessage> {
    private final McpVersion version;

    public McpDecoder(McpVersion version) {
        this(version, AiFraming.JSON_LINES, DEFAULT_MAX_BYTES);
    }

    public McpDecoder() {
        this(AiFraming.JSON_LINES);
    }

    public McpDecoder(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public McpDecoder(AiFraming framing, int maxMessageBytes) {
        super(framing, maxMessageBytes);
        this.version = null;
    }

    public McpDecoder(McpVersion version, AiFraming framing, int maxMessageBytes) {
        super(framing, maxMessageBytes);
        this.version = java.util.Objects.requireNonNull(version);
    }

    @Override
    protected McpMessage message(Map<String, Object> fields) {
        return new McpMessage(version, fields);
    }
}
