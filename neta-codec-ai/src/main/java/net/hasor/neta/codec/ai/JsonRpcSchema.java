/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.util.List;
import java.util.Map;
import java.util.Set;
import net.hasor.cobble.jsonschema.JsonSchema;

/** The x-rpc entry maps a method to its request and result. Notifications have no result. */
public interface JsonRpcSchema {
    JsonSchema schema();

    @SuppressWarnings("unchecked")
    private Map<String, List<String>> operations() {
        return (Map<String, List<String>>) schema().toMap().get("x-rpc");
    }

    default Set<String> methods() {
        return operations().keySet();
    }

    private List<String> operation(String method) {
        var types = operations().get(method);
        if (types == null) {
            throw new IllegalArgumentException("Unknown method " + method);
        }
        return types;
    }

    default String requestType(String method) {
        return operation(method).get(0);
    }

    default String resultType(String method) {
        return operation(method).get(1);
    }

    default void validate(String type, Object value) {
        AiModel.validate(schema(), type, value);
    }
}
