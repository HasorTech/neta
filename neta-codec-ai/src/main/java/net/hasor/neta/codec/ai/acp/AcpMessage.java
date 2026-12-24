/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.acp;
import java.util.Map;
import net.hasor.neta.codec.ai.JsonRpcMessage;

/** Agent Client Protocol. Custom methods and update types are preserved. */
public final class AcpMessage extends JsonRpcMessage {
    public AcpMessage(Map<String, ?> fields) {
        super(fields);
    }
}
