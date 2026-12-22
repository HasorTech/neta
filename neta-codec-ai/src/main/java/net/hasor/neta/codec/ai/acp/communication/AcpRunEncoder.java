/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.acp.communication;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiEncoder;
import net.hasor.neta.codec.ai.AiFraming;

/** AcpRunMessage encoder, using {@link AiFraming#JSON} by default. */
public final class AcpRunEncoder extends AiEncoder<AcpRunMessage> {
    public AcpRunEncoder() {
        this(AiFraming.JSON);
    }

    public AcpRunEncoder(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public AcpRunEncoder(AiFraming framing, int maxMessageBytes) {
        super(framing, maxMessageBytes);
    }
}
