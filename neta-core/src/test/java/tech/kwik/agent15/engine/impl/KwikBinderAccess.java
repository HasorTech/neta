/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package tech.kwik.agent15.engine.impl;
import tech.kwik.agent15.BinderCalculator;

/** Binder for the current client handshake, including its selected resumption ticket. */
public final class KwikBinderAccess {
    private KwikBinderAccess() {
    }

    public static BinderCalculator current(TlsClientEngineImpl engine) {
        return engine.state;
    }
}
