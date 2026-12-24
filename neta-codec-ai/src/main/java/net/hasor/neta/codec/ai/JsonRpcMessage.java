/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.util.Map;

/** JSON-RPC field accessors. The original values remain available through get(). */
public abstract class JsonRpcMessage extends AiMessage {
    protected JsonRpcMessage(Map<String, ?> fields) {
        super(fields);
    }

    public final Object getId() {
        return get("id");
    }

    public final String getMethod() {
        return get("method") instanceof String value ? value : null;
    }

    public final boolean isNotification() {
        return getMethod() != null && !getFields().containsKey("id");
    }

    public final Map<?, ?> getParams() {
        return get("params") instanceof Map<?, ?> value ? value : null;
    }

    public final Object getResult() {
        return get("result");
    }

    public final Map<?, ?> getError() {
        return get("error") instanceof Map<?, ?> value ? value : null;
    }
}
