/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.a2a;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiDuplex;
import net.hasor.neta.codec.ai.AiFraming;

/** A2aMessage duplex, using {@link AiFraming#JSON} by default. */
public final class A2aDuplex extends AiDuplex<A2aMessage> {
    public A2aDuplex() {
        this(AiFraming.JSON);
    }

    public A2aDuplex(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public A2aDuplex(AiFraming framing, int maxMessageBytes) {
        super(new A2aDecoder(framing, maxMessageBytes), new A2aEncoder(framing, maxMessageBytes));
    }
}
