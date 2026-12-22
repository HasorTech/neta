/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.mcp;
import java.util.Map;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.ai.JsonRpcMessage;

/** MCP request, notification, result or protocol error. */
public final class McpMessage extends JsonRpcMessage<McpVersion> {
    public McpMessage(Map<String, ?> fields) {
        this(null, fields);
    }

    public McpMessage(McpVersion version, Map<String, ?> fields) {
        super(McpVersion.select(fields, version), fields);
        if (fields.containsKey("params") && getParams() == null) {
            throw new BadFrameException("Missing MCP params");
        }
        validateRequest(getFields());
        if (fields.containsKey("id") && !(getId() instanceof String || integer(getId()) || getId() == null && getError() != null)) {
            throw new BadFrameException("MCP requires a string or integer id");
        }
        if (fields.containsKey("result")) {
            getSchema().validate("Result", getResult());
            if (getSchema() == McpVersion.V2026_07_28 && "input_required".equals(((Map<?, ?>) getResult()).get("resultType"))) {
                getSchema().validate("InputRequiredResult", getResult());
            }
        }
    }

    /** Preserve the request revision even if the application omits resultType. */
    public McpMessage reply(Map<String, ?> result) {
        if (getMethod() == null || isNotification()) {
            throw new IllegalStateException("Expected an MCP request");
        }
        return new McpMessage(getSchema(), Map.of("jsonrpc", "2.0", "id", getId(), "result", result));
    }

    @Override
    protected boolean acceptsRevision(McpVersion requestVersion) {
        // A reply without a discriminator can only be interpreted with its request.
        return super.acceptsRevision(requestVersion) || getError() != null || getResult() instanceof Map<?, ?> result && !result.containsKey("resultType");
    }

    @Override
    protected void validateResult(JsonRpcMessage<McpVersion> request) {
        if (request.getSchema() == McpVersion.V2026_07_28 && getResult() instanceof Map<?, ?> fields && "input_required".equals(fields.get("resultType"))) {
            if (!java.util.Set.of("tools/call", "prompts/get", "resources/read").contains(request.getMethod())) {
                throw new BadFrameException("Unexpected input request for " + request.getMethod());
            }
            return;
        }
        if (request.getSchema() == McpVersion.V2025_11_25 && request.getParams() != null && request.getParams().containsKey("task") && getResult() instanceof Map<?, ?> result && result.containsKey("task")) {
            request.getSchema().validate("CreateTaskResult", result);
            return;
        }
        super.validateResult(request);
    }

    public static McpMessage request(Object id, String method, Map<String, ?> params) {
        return new McpMessage(Map.of("jsonrpc", "2.0", "id", id, "method", method, "params", params));
    }

    public static McpMessage notification(String method, Map<String, ?> params) {
        return new McpMessage(Map.of("jsonrpc", "2.0", "method", method, "params", params));
    }

    public static McpMessage result(Object id, Map<String, ?> result) {
        return new McpMessage(Map.of("jsonrpc", "2.0", "id", id, "result", result));
    }
}
