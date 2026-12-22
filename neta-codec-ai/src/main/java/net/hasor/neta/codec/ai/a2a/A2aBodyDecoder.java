/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.a2a;
import java.util.Map;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiFraming;

/** A2aBody decoder, using {@link AiFraming#JSON} by default. */
public final class A2aBodyDecoder extends AiDecoder<A2aBody> {
    private final String bodyType;

    public A2aBodyDecoder(String bodyType) {
        this(bodyType, AiFraming.JSON, DEFAULT_MAX_BYTES);
    }

    public A2aBodyDecoder() {
        this(AiFraming.JSON);
    }

    public A2aBodyDecoder(AiFraming framing) {
        this(framing, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public A2aBodyDecoder(AiFraming framing, int maxMessageBytes) {
        this(null, framing, maxMessageBytes);
    }

    public A2aBodyDecoder(String bodyType, AiFraming framing, int maxMessageBytes) {
        super(framing, maxMessageBytes);
        this.bodyType = bodyType;
    }

    @Override
    protected A2aBody message(Map<String, Object> fields) {
        return new A2aBody(bodyType, fields);
    }
}
