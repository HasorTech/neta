/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.openresponses;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiDuplex;
import net.hasor.neta.codec.ai.AiFraming;

/** OpenResponsesMessage duplex, using {@link AiFraming#JSON} by default. */
public final class OpenResponsesDuplex extends AiDuplex<OpenResponsesMessage> {
    public OpenResponsesDuplex() {
        this(AiFraming.JSON);
    }

    public OpenResponsesDuplex(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public OpenResponsesDuplex(AiFraming framing, int maxMessageBytes) {
        super(new OpenResponsesDecoder(framing, maxMessageBytes), new OpenResponsesEncoder(framing, maxMessageBytes));
    }
}
