/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.client.internal;
import java.net.URI;
import java.util.Arrays;
import java.util.Locale;
import java.util.Objects;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.ssl.SslConfig;

/** Identifies a direct HTTP/2 origin and the client options compatible with its connection. */
public final class Http2ConnectionKey {
    private static final SslConfig DEFAULT_TLS_OPTIONS = new SslConfig();

    private final String   scheme;
    private final String   host;
    private final int      port;
    private final boolean  requireHttp2;
    private final int      maxContentLength;
    private final Object[] tlsValues;
    private final Object[] credentials;
    private final Object[] certificates;
    private final Object[] trustManagers;

    private Http2ConnectionKey(URI uri, SslConfig options, boolean requireHttp2, int maxContentLength) {
        this.scheme = StringUtils.lowerCase(uri.getScheme(), Locale.ROOT);
        String host = Objects.requireNonNull(uri.getHost(), "HTTP origin host");
        int zone = host.indexOf('%');
        // DNS names and IPv6 hex digits are case-insensitive. Interface names in scope IDs can be case-sensitive.
        this.host = zone < 0 ? StringUtils.lowerCase(host, Locale.ROOT) : StringUtils.lowerCase(host.substring(0, zone), Locale.ROOT) + host.substring(zone);
        boolean secure = StringUtils.equals("https", this.scheme);
        this.port = uri.getPort() >= 0 ? uri.getPort() : secure ? 443 : 80;
        this.requireHttp2 = requireHttp2;
        this.maxContentLength = maxContentLength;

        if (secure) {
            SslConfig ssl = options == null ? DEFAULT_TLS_OPTIONS : options;
            this.tlsValues = new Object[] { ssl.getProvider(), ssl.getClientAuth(), ssl.getAuthType(), ssl.getJksResource(), ssl.getPemCertChain(), ssl.getPemPrivate(), ssl.getKeyPassword(), copy(ssl.getCiphers()), copy(ssl.getProtocols()) };
            this.credentials = new Object[] { ssl.getSslContext(), ssl.getKeyStore(), ssl.getKeyManagerFactory(), ssl.getTrustManagerFactory(), ssl.getPrivateKeyDirect() };
            this.certificates = copy(ssl.getCertChainDirect());
            this.trustManagers = copy(ssl.getTrustManagers());
        } else {
            this.tlsValues = null;
            this.credentials = null;
            this.certificates = null;
            this.trustManagers = null;
        }
    }

    /** Captures the caller TLS options before creating any default SSLContext for a new dial. */
    public static Http2ConnectionKey of(URI uri, SslConfig options, boolean requireHttp2, int maxContentLength) {
        return new Http2ConnectionKey(uri, options, requireHttp2, maxContentLength);
    }

    /** Copies client credentials and policy. The dial supplies URI identity and ALPN settings. */
    public static SslConfig copyTlsOptions(SslConfig source) {
        SslConfig copy = new SslConfig();
        if (source == null) {
            return copy;
        }

        copy.setAuthType(source.getAuthType());
        copy.setJksResource(source.getJksResource());
        copy.setPemCertChain(source.getPemCertChain());
        copy.setPemPrivate(source.getPemPrivate());
        copy.setKeyPassword(source.getKeyPassword());
        copy.setCertChainDirect(copy(source.getCertChainDirect()));
        copy.setPrivateKeyDirect(source.getPrivateKeyDirect());
        copy.setSslContext(source.getSslContext());
        copy.setKeyStore(source.getKeyStore());
        copy.setKeyManagerFactory(source.getKeyManagerFactory());
        copy.setTrustManagers(copy(source.getTrustManagers()));
        copy.setTrustManagerFactory(source.getTrustManagerFactory());
        copy.setProvider(source.getProvider());
        copy.setClientAuth(source.getClientAuth());
        copy.setCiphers(copy(source.getCiphers()));
        copy.setProtocols(copy(source.getProtocols()));
        return copy;
    }

    boolean sameOrigin(Http2ConnectionKey other) {
        return this.port == other.port && StringUtils.equals(this.scheme, other.scheme) && StringUtils.equals(this.host, other.host);
    }

    @Override
    public boolean equals(Object value) {
        // Compare identity and origin before examining TLS configuration.
        return value instanceof Http2ConnectionKey other && this.sameOrigin(other) &&
                // Connection settings.
                this.requireHttp2 == other.requireHttp2 && this.maxContentLength == other.maxContentLength &&
                // TLS values and credentials.
                Arrays.deepEquals(this.tlsValues, other.tlsValues) && sameIdentities(this.credentials, other.credentials) && sameIdentities(this.certificates, other.certificates) && sameIdentities(this.trustManagers, other.trustManagers);
    }

    @Override
    public int hashCode() {
        // All keys for an origin are compared before accepting new streams. TLS values stay out of the hash.
        return Objects.hash(this.scheme, this.host, this.port);
    }

    private static <T> T[] copy(T[] values) {
        return values == null ? null : values.clone();
    }

    private static boolean sameIdentities(Object[] first, Object[] second) {
        if (first == second) {
            return true;
        }
        if (first == null || second == null || first.length != second.length) {
            return false;
        }
        for (int i = 0; i < first.length; i++) {
            if (first[i] != second[i]) {
                return false;
            }
        }
        return true;
    }
}
