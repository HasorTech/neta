/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.a2a;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiEncoder;
import net.hasor.neta.codec.ai.AiFraming;

/** A2aBody encoder, using {@link AiFraming#JSON} by default. */
public final class A2aBodyEncoder extends AiEncoder<A2aBody> {
    public A2aBodyEncoder() {
        this(AiFraming.JSON);
    }

    public A2aBodyEncoder(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public A2aBodyEncoder(AiFraming framing, int maxMessageBytes) {
        super(framing, maxMessageBytes);
    }
}
