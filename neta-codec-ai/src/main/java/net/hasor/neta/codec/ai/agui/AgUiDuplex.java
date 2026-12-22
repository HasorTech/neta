/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.agui;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiDuplex;
import net.hasor.neta.codec.ai.AiFraming;

/** AgUiMessage duplex, using {@link AiFraming#JSON} by default. */
public final class AgUiDuplex extends AiDuplex<AgUiMessage> {
    public AgUiDuplex() {
        this(AiFraming.JSON);
    }

    public AgUiDuplex(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public AgUiDuplex(AiFraming framing, int maxMessageBytes) {
        super(new AgUiDecoder(framing, maxMessageBytes), new AgUiEncoder(framing, maxMessageBytes));
    }
}
