/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.acp;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiDuplex;
import net.hasor.neta.codec.ai.AiFraming;

/** AcpMessage duplex, using {@link AiFraming#JSON_LINES} by default. */
public final class AcpDuplex extends AiDuplex<AcpMessage> {
    public AcpDuplex() {
        this(AiFraming.JSON_LINES);
    }

    public AcpDuplex(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public AcpDuplex(AiFraming framing, int maxMessageBytes) {
        super(new AcpDecoder(framing, maxMessageBytes), new AcpEncoder(framing, maxMessageBytes));
    }

    public AcpDuplex(AcpVersion version, AiFraming framing, int maxMessageBytes) {
        super(new AcpDecoder(version, framing, maxMessageBytes), new AcpEncoder(framing, maxMessageBytes));
    }
}
