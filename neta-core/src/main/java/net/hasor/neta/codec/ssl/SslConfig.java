/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl;
/**
 * SSL configuration for SSLEngine-based TLS/DTLS pipelines.
 * <p>
 * Extends {@link SslCertConfig} to inherit shared certificate, protocol, ALPN and cipher settings,
 * and adds provider, client authentication and JSSE endpoint algorithm settings.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2023-09-24
 */
public class SslConfig extends SslCertConfig {
    private SslProvider   provider   = SslProvider.AUTO;
    private SslClientAuth clientAuth = SslClientAuth.NONE;
    private String        endpointAlgorithm;

    /** Returns the configured engine selection policy. */
    public SslProvider getProvider() {
        return this.provider;
    }

    public void setProvider(SslProvider provider) {
        this.provider = provider;
    }

    public SslClientAuth getClientAuth() {
        return this.clientAuth;
    }

    public void setClientAuth(SslClientAuth clientAuth) {
        this.clientAuth = clientAuth;
    }

    /** Returns the JSSE endpoint identification algorithm, or null when not configured. */
    public String getEndpointAlgorithm() {
        return this.endpointAlgorithm;
    }

    /**
     * Enables JSSE endpoint identification, such as HTTPS or LDAPS, for client engines.
     * HTTPS additionally requires a subject alternative name instead of legacy CN fallback.
     */
    public void setEndpointAlgorithm(String algorithm) {
        this.endpointAlgorithm = algorithm;
    }
}
