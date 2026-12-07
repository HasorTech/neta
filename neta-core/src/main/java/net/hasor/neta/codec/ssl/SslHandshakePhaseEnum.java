/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl;

/**
 * Phase reported by {@link SslHandshakeEvent} for an initial handshake or renegotiation.
 */
public enum SslHandshakePhaseEnum {
    /** The handshake has started and the TLS context is not ready. */
    START,
    /** The handshake has completed successfully and the TLS context is ready. */
    COMPLETE
}
