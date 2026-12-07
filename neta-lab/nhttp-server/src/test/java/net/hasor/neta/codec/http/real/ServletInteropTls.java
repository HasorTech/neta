/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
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
import net.hasor.neta.codec.ssl.SslUtils;

final class ServletInteropTls {
    final SSLContext       server;
    final SSLContext       client;
    final X509TrustManager trustManager;

    private ServletInteropTls(SSLContext server, SSLContext client, X509TrustManager trustManager) {
        this.server = server;
        this.client = client;
        this.trustManager = trustManager;
    }

    static ServletInteropTls create() throws Exception {
        X509Certificate[] chain;
        PrivateKey key;
        try (InputStream cert = ServletInteropTls.class.getResourceAsStream("/ssl/interop-localhost.crt"); InputStream pem = ServletInteropTls.class.getResourceAsStream("/ssl/interop-localhost.key")) {
            chain = SslUtils.toX509Certificates(cert);
            key = SslUtils.toPrivateKey(pem, null);
        }

        char[] password = "test-only".toCharArray();
        KeyStore keys = KeyStore.getInstance("PKCS12");
        keys.load(null, password);
        keys.setKeyEntry("localhost", key, password, chain);
        KeyManagerFactory keyFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keyFactory.init(keys, password);

        KeyStore trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        trust.setCertificateEntry("localhost", chain[0]);
        TrustManagerFactory trustFactory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trustFactory.init(trust);

        SSLContext server = SSLContext.getInstance("TLS");
        server.init(keyFactory.getKeyManagers(), trustFactory.getTrustManagers(), null);
        SSLContext client = SSLContext.getInstance("TLS");
        client.init(null, trustFactory.getTrustManagers(), null);
        return new ServletInteropTls(server, client, (X509TrustManager) trustFactory.getTrustManagers()[0]);
    }
}
