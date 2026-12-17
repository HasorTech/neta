/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ssl;
import java.io.IOException;
import javax.net.ssl.SSLException;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class SslEngineInitializationTest {
    @Test
    public void invalidConfigurationKeepsItsCauseAndUsesTerminalTlsFailure() {
        IllegalArgumentException cause = new IllegalArgumentException("invalid DNS configuration");
        SslEngineWrap engine = new SslEngineWrap(1, () -> {
            throw cause;
        });

        assertSame(cause, assertThrows(SSLException.class, engine::beginHandshake).getCause());
        assertNull(engine.unwrap());
    }

    @Test
    public void checkedFactoryFailureUsesTerminalTlsFailure() {
        IOException cause = new IOException("engine factory failed");
        SslEngineWrap engine = new SslEngineWrap(1, () -> {
            throw cause;
        });

        assertSame(cause, assertThrows(SSLException.class, engine::beginHandshake).getCause());
        assertNull(engine.unwrap());
    }

    @Test
    public void tlsFactoryFailureKeepsItsIdentity() {
        SSLException cause = new SSLException("TLS factory failed");
        SslEngineWrap engine = new SslEngineWrap(1, () -> {
            throw cause;
        });
        assertSame(cause, assertThrows(SSLException.class, engine::beginHandshake));
    }
}
