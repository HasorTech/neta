/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.a2a;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiEncoder;
import net.hasor.neta.codec.ai.AiFraming;

/** A2aMessage encoder, using {@link AiFraming#JSON} by default. */
public final class A2aEncoder extends AiEncoder<A2aMessage> {
    public A2aEncoder() {
        this(AiFraming.JSON);
    }

    public A2aEncoder(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public A2aEncoder(AiFraming framing, int maxMessageBytes) {
        super(framing, maxMessageBytes);
    }
}
