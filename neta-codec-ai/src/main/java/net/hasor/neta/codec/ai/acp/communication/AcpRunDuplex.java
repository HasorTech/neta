/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.acp.communication;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiDuplex;
import net.hasor.neta.codec.ai.AiFraming;

/** AcpRunMessage duplex, using {@link AiFraming#JSON} by default. */
public final class AcpRunDuplex extends AiDuplex<AcpRunMessage> {
    public AcpRunDuplex() {
        this(AiFraming.JSON);
    }

    public AcpRunDuplex(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public AcpRunDuplex(AiFraming framing, int maxMessageBytes) {
        super(new AcpRunDecoder(framing, maxMessageBytes), new AcpRunEncoder(framing, maxMessageBytes));
    }
}
