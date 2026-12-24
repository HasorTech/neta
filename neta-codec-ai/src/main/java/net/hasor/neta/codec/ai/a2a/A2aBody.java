/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.a2a;
import java.util.Map;
import net.hasor.neta.codec.ai.AiMessage;

/** A2A HTTP+JSON payload without the JSON-RPC envelope, including streamed updates. */
public final class A2aBody extends AiMessage {
    private final String type;

    public A2aBody(Map<String, ?> fields) {
        this(null, fields);
    }

    /** Pass the operation type for HTTP bodies with ambiguous shapes, such as GetTask and CancelTask. */
    public A2aBody(String type, Map<String, ?> fields) {
        super(fields);
        this.type = type;
    }

    public String getType() {
        return type;
    }
}
