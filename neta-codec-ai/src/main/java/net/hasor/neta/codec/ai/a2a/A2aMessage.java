/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.a2a;
import java.util.Map;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.ai.JsonRpcMessage;
import net.hasor.neta.codec.ai.JsonRpcSchema;

/** A2A JSON-RPC. The method spelling is preserved across protocol versions. */
public final class A2aMessage extends JsonRpcMessage<JsonRpcSchema> {
    public static final JsonRpcSchema RPC = () -> A2aModels.SCHEMA;

    public A2aMessage(Map<String, ?> fields) {
        super(RPC, fields);
        if (fields.containsKey("params") && getParams() == null) {
            throw new BadFrameException("Missing A2A params");
        }
        validateRequest(getParams() == null ? Map.of() : getParams());
        if (!fields.containsKey("id") || getId() == null && getError() == null) {
            throw new BadFrameException("Missing A2A id");
        }

        if (getResult() instanceof Map<?, ?> result && (result.containsKey("statusUpdate") || result.containsKey("artifactUpdate"))) {
            RPC.validate("StreamResponse", result);
        }
        if (("message/send".equals(getMethod()) || "message/stream".equals(getMethod())) && (getParams() == null || !(getParams().get("message") instanceof Map))) {
            throw new BadFrameException("Missing A2A message");
        }
    }

    public static A2aMessage send(Object id, Map<String, ?> message, boolean streaming) {
        String method = streaming ? "SendStreamingMessage" : "SendMessage";
        return new A2aMessage(Map.of("jsonrpc", "2.0", "id", id, "method", method, "params", Map.of("message", message)));
    }
}
