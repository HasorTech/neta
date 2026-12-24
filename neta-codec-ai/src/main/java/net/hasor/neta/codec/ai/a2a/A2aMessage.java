/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.a2a;
import java.util.Map;
import net.hasor.neta.codec.ai.JsonRpcMessage;

/** A2A JSON-RPC. The method spelling is preserved across protocol versions. */
public final class A2aMessage extends JsonRpcMessage {
    public A2aMessage(Map<String, ?> fields) {
        super(fields);
    }
}
