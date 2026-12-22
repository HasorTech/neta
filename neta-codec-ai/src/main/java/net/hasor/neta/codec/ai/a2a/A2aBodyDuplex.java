/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.a2a;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiDuplex;
import net.hasor.neta.codec.ai.AiFraming;

/** A2aBody duplex, using {@link AiFraming#JSON} by default. */
public final class A2aBodyDuplex extends AiDuplex<A2aBody> {
    public A2aBodyDuplex() {
        this(AiFraming.JSON);
    }

    public A2aBodyDuplex(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public A2aBodyDuplex(AiFraming framing, int maxMessageBytes) {
        super(new A2aBodyDecoder(framing, maxMessageBytes), new A2aBodyEncoder(framing, maxMessageBytes));
    }
}
