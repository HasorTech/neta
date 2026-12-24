/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.mcp;
import java.util.Map;
import net.hasor.neta.codec.ai.JsonRpcMessage;

/** MCP request, notification, result or protocol error. */
public final class McpMessage extends JsonRpcMessage {
    public McpMessage(Map<String, ?> fields) {
        super(fields);
    }
}
