/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http;
import net.hasor.cobble.ExceptionUtils;
import net.hasor.neta.channel.ProtoContext;

/** Models a readiness change for tests with a manually gated handler. */
public final class TestReceiveEvent {
    private static final TestReceiveEvent INSTANCE = new TestReceiveEvent();

    private TestReceiveEvent() {
    }

    public static void publish(ProtoContext context) {
        try {
            context.fireEventRcv(TestReceiveEvent.class, INSTANCE);
        } catch (Throwable failure) {
            throw ExceptionUtils.toRuntime(failure);
        }
    }
}
