/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl;
import java.util.Objects;

/** Engine providers available for TLS and DTLS pipelines. */
public enum SslProvider {
    /** The JDK's JSSE implementation. */
    JSSE,
    /** OpenSSL through the Neta JNI engine. */
    OPEN_SSL,
    /** Prefer OpenSSL when the optional engine can run the configuration. */
    AUTO;

    /** Resolves the engine provider for the given configuration and connection role. */
    public static SslProvider resolve(SslConfig config, boolean clientMode) {
        SslProvider configured = Objects.requireNonNull(config.getProvider(), "SSL engine provider");
        if (configured == AUTO) {
            return OpenSslContext.supports(clientMode, config) ? OPEN_SSL : JSSE;
        }
        return configured;
    }
}
