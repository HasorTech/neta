/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.real;
import java.io.InputStream;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;
import net.hasor.neta.codec.ssl.SslCertConfig;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslUtils;

/** Loopback-only certificate trust; independent clients keep hostname verification enabled. */
public final class InteropTls {
    public final SSLContext       serverContext;
    public final SSLContext       clientContext;
    public final X509TrustManager trustManager;

    public static void loadServerIdentity(SslCertConfig config) throws Exception {
        try (InputStream cert = InteropTls.class.getResourceAsStream("/ssl/interop-localhost.crt"); InputStream pem = InteropTls.class.getResourceAsStream("/ssl/interop-localhost.key")) {
            config.setCertChainDirect(SslUtils.toX509Certificates(cert));
            config.setPrivateKeyDirect(SslUtils.toPrivateKey(pem, null));
        }
    }

    public InteropTls() throws Exception {
        var identity = new SslCertConfig();
        loadServerIdentity(identity);
        X509Certificate[] chain = identity.getCertChainDirect();
        PrivateKey key = identity.getPrivateKeyDirect();
        char[] password = "test-only".toCharArray();

        KeyStore keys = KeyStore.getInstance("PKCS12");
        keys.load(null, password);
        keys.setKeyEntry("localhost", key, password, chain);
        KeyManagerFactory keyFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keyFactory.init(keys, password);

        KeyStore trusted = KeyStore.getInstance("PKCS12");
        trusted.load(null, null);
        trusted.setCertificateEntry("localhost", chain[0]);
        TrustManagerFactory trustFactory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trustFactory.init(trusted);

        this.trustManager = (X509TrustManager) trustFactory.getTrustManagers()[0];
        this.serverContext = SSLContext.getInstance("TLS");
        this.serverContext.init(keyFactory.getKeyManagers(), trustFactory.getTrustManagers(), null);

        this.clientContext = SSLContext.getInstance("TLS");
        this.clientContext.init(null, trustFactory.getTrustManagers(), null);
    }

    public SslConfig netaConfig(boolean server, String... protocols) {
        SslConfig config = new SslConfig();
        config.setSslContext(server ? this.serverContext : this.clientContext);
        config.setProtocols(new String[] { "TLSv1.2", "TLSv1.3" });
        config.setAppProtocol(protocols);
        return config;
    }
}
