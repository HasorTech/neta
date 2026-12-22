/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.acp;
import java.util.List;
import java.util.Map;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.ai.JsonRpcMessage;

/** Agent Client Protocol. Custom methods and update types are preserved. */
public final class AcpMessage extends JsonRpcMessage<AcpVersion> {
    public AcpMessage(Map<String, ?> fields) {
        this(null, fields);
    }

    public AcpMessage(AcpVersion version, Map<String, ?> fields) {
        super(AcpVersion.select(fields, version), fields);
        if (getResult() instanceof Map<?, ?> result && result.containsKey("protocolVersion")) {
            getSchema().validate(getSchema().resultType("initialize"), result);
        }
        validateRequest(getParams() == null ? Map.of() : getParams());
        if (fields.containsKey("id") && (getId() != null || getError() == null)) {
            // JSON Schema accepts 1.0 as an integer. ACP requires an integer token.
            if (getId() instanceof Number && !integer(getId())) {
                throw new BadFrameException("Invalid ACP request id");
            }
            getSchema().validate("RequestId", getId());
        }
        if (getError() != null && !fields.containsKey("id")) {
            throw new BadFrameException("Missing ACP error id");
        }
    }

    public String getSessionId() {
        return getParams() != null && getParams().get("sessionId") instanceof String id ? id : null;
    }

    public static AcpMessage prompt(Object id, String sessionId, String text) {
        var content = Map.of("type", "text", "text", text);
        var params = Map.of("sessionId", sessionId, "prompt", List.of(content));
        return new AcpMessage(Map.of("jsonrpc", "2.0", "id", id, "method", "session/prompt", "params", params));
    }
}
