/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.a2a;
import java.util.Map;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiFraming;

/** A2aMessage decoder, using {@link AiFraming#JSON} by default. */
public final class A2aDecoder extends AiDecoder<A2aMessage> {
    public A2aDecoder() {
        this(AiFraming.JSON);
    }

    public A2aDecoder(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public A2aDecoder(AiFraming framing, int maxMessageBytes) {
        super(framing, maxMessageBytes);
    }

    @Override
    protected A2aMessage message(Map<String, Object> fields) {
        return new A2aMessage(fields);
    }
}
