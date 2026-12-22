/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.acp;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiEncoder;
import net.hasor.neta.codec.ai.AiFraming;

/** AcpMessage encoder, using {@link AiFraming#JSON_LINES} by default. */
public final class AcpEncoder extends AiEncoder<AcpMessage> {
    public AcpEncoder() {
        this(AiFraming.JSON_LINES);
    }

    public AcpEncoder(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public AcpEncoder(AiFraming framing, int maxMessageBytes) {
        super(framing, maxMessageBytes);
    }
}
