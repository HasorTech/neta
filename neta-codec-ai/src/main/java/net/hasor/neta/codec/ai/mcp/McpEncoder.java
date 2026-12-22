/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.mcp;
import java.util.LinkedHashMap;
import java.util.Map;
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

    @Override
    protected Map<String, Object> fields(McpMessage message) {
        if (message.getSchema() == McpVersion.V2026_07_28 && message.getResult() instanceof Map<?, ?> result && !result.containsKey("resultType")) {
            // Clients accept older replies without the discriminator. A 2026 server must emit it.
            Map<String, Object> complete = new LinkedHashMap<>();
            result.forEach((key, value) -> complete.put((String) key, value));
            complete.put("resultType", "complete");
            var fields = new LinkedHashMap<>(message.getFields());
            fields.put("result", complete);
            return fields;
        }
        return message.getFields();
    }
}
