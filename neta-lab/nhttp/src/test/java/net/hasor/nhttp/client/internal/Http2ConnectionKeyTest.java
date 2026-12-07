/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.client.internal;
import java.net.URI;
import javax.net.ssl.SSLContext;
import net.hasor.neta.codec.ssl.SslConfig;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http2ConnectionKeyTest {
    @Test
    public void originNormalizesHostCaseAndDefaultPort() {
        Http2ConnectionKey implicit = key("HTTPS://EXAMPLE.test/one", null, true, 1024);
        Http2ConnectionKey explicit = key("https://example.test:443/two?q=v", new SslConfig(), true, 1024);
        assertEquals(implicit, explicit);
        assertEquals(implicit.hashCode(), explicit.hashCode());
        assertNotEquals(implicit, key("http://example.test:443/one", null, true, 1024));
        assertNotEquals(implicit, key("https://other.test/one", null, true, 1024));
        assertNotEquals(implicit, key("https://example.test:444/one", null, true, 1024));
    }

    @Test
    public void tlsOptionSnapshotSurvivesCallerArrayUpdates() {
        SslConfig source = new SslConfig();
        source.setProtocols(new String[] { "TLSv1.2" });
        source.setCiphers(new String[] { "example-suite" });

        SslConfig dialOptions = Http2ConnectionKey.copyTlsOptions(source);
        Http2ConnectionKey original = key("https://example.test/", dialOptions, true, 1024);
        source.getProtocols()[0] = "TLSv1.3";
        source.getCiphers()[0] = "other-suite";
        assertArrayEquals(new String[] { "TLSv1.2" }, dialOptions.getProtocols());
        assertArrayEquals(new String[] { "example-suite" }, dialOptions.getCiphers());
        assertNotEquals(original, key("https://example.test/", source, true, 1024));

        dialOptions.getProtocols()[0] = "TLSv1.3";
        assertNotEquals(original, key("https://example.test/", dialOptions, true, 1024));
    }

    @Test
    public void credentialsProtocolPolicyAndAggregationLimitConstrainReuse() throws Exception {
        SslConfig source = new SslConfig();
        source.setSslContext(SSLContext.getInstance("TLS"));
        String uri = "https://example.test/";
        Http2ConnectionKey original = key(uri, source, true, 1024);
        assertEquals(original, key(uri, Http2ConnectionKey.copyTlsOptions(source), true, 1024));
        assertNotEquals(original, key(uri, source, false, 1024));
        assertNotEquals(original, key(uri, source, true, 1025));

        source.setSslContext(SSLContext.getInstance("TLS"));
        assertNotEquals(original, key(uri, source, true, 1024));
    }

    private static Http2ConnectionKey key(String uri, SslConfig source, boolean requireHttp2, int maxContentLength) {
        return Http2ConnectionKey.of(URI.create(uri), source, requireHttp2, maxContentLength);
    }
}
