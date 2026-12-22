/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.util.Map;
import net.hasor.neta.codec.BadFrameException;

/** Common JSON-RPC 2.0 envelope. A missing id and an explicit null id are distinct. */
public abstract class JsonRpcMessage<S extends JsonRpcSchema> extends AiMessage {
    private final S schema;

    protected JsonRpcMessage(S schema, Map<String, ?> fields) {
        super(fields);
        this.schema = java.util.Objects.requireNonNull(schema);
        if (!"2.0".equals(get("jsonrpc"))) {
            throw new BadFrameException("Expected JSON-RPC 2.0");
        }
        Object id = getId();
        if (id != null && !(id instanceof String || id instanceof Number)) {
            throw new BadFrameException("Invalid JSON-RPC id");
        }
        boolean method = fields.containsKey("method");
        boolean result = fields.containsKey("result");
        boolean error = fields.containsKey("error");
        if ((method ? 1 : 0) + (result ? 1 : 0) + (error ? 1 : 0) != 1) {
            throw new BadFrameException("Expected exactly one of method, result or error");
        }
        if (method) {
            requireText("method");
            if (get("params") != null) {
                require("params", Map.class);
            }
        } else if (fields.containsKey("params") || !error && !fields.containsKey("id")) {
            throw new BadFrameException("Invalid JSON-RPC response");
        }
        if (error) {
            var failure = require("error", Map.class);
            if (!integer(failure.get("code")) || !(failure.get("message") instanceof String)) {
                throw new BadFrameException("Invalid JSON-RPC error");
            }
        }
    }

    protected final void validateRequest(Object input) {
        if (getMethod() != null && schema.methods().contains(getMethod())) {
            if (isNotification() != (schema.resultType(getMethod()) == null)) {
                throw new BadFrameException("Incorrect id presence for " + getMethod());
            }
            schema.validate(schema.requestType(getMethod()), input);
        }
    }

    public final S getSchema() {
        return schema;
    }

    /** Associate a result with its original request without storing outstanding calls in the codec. */
    public final void validateResponseTo(JsonRpcMessage<S> request) {
        if (!acceptsRevision(request.schema) || request.getMethod() == null || request.isNotification() || getMethod() != null || !sameId(request.getId(), getId())) {
            throw new BadFrameException("JSON-RPC response does not match request");
        }
        if (getError() != null || !request.schema.methods().contains(request.getMethod())) {
            return;
        }
        validateResult(request);
    }

    protected boolean acceptsRevision(S requestSchema) {
        return schema == requestSchema;
    }

    protected void validateResult(JsonRpcMessage<S> request) {
        request.schema.validate(request.schema.resultType(request.getMethod()), getResult());
    }

    private static boolean sameId(Object a, Object b) {
        if (a instanceof Number && b instanceof Number) {
            return new java.math.BigDecimal(a.toString()).compareTo(new java.math.BigDecimal(b.toString())) == 0;
        }
        return java.util.Objects.equals(a, b);
    }

    public final Object getId() {
        return get("id");
    }

    public final String getMethod() {
        return (String) get("method");
    }

    public final boolean isNotification() {
        return getMethod() != null && !getFields().containsKey("id");
    }

    public final Map<?, ?> getParams() {
        return (Map<?, ?>) get("params");
    }

    public final Object getResult() {
        return get("result");
    }

    public final Map<?, ?> getError() {
        return (Map<?, ?>) get("error");
    }
}
