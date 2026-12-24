/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.acp.communication;
import java.util.Map;
import net.hasor.neta.codec.ai.AiMessage;

/** Agent Communication Protocol run bodies and streamed events. */
public final class AcpRunMessage extends AiMessage {
    public AcpRunMessage(Map<String, ?> fields) {
        super(fields);
    }

    public String getType() {
        return get("type") instanceof String type ? type : null;
    }
}
