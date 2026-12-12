/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.io.IOException;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.X509KeyManager;
import net.hasor.neta.codec.ssl.SslCertConfig;
import net.hasor.neta.codec.ssl.SslCertHelper;

/** Loads the signing identity or key manager from shared SSL configuration. */
public final class QuicTlsCredentials {
    final X509Certificate[] chain;
    final PrivateKey        key;
    final X509KeyManager    manager;
    final boolean           selectBySni;

    private QuicTlsCredentials(X509Certificate[] chain, PrivateKey key, X509KeyManager manager, boolean selectBySni) {
        this.chain = chain == null ? null : chain.clone();
        this.key = key;
        this.manager = manager;
        this.selectBySni = selectBySni;
    }

    public static QuicTlsCredentials load(SslCertConfig config) throws GeneralSecurityException, IOException {
        if (config == null) {
            return null;
        }
        KeyManagerFactory factory = config.getKeyManagerFactory();
        if (factory != null) {
            try {
                return new QuicTlsCredentials(null, null, x509Manager(factory), false);
            } catch (IllegalStateException uninitialized) {
                // The shared configuration also accepts a factory to initialize from its key store.
            }
        }
        if (usesDirectCredentials(config)) {
            Object[] pair = SslCertHelper.loadCertificateAndKey(config);
            return new QuicTlsCredentials((X509Certificate[]) pair[0], (PrivateKey) pair[1], null, false);
        }
        KeyStore store = SslCertHelper.createKeyStore(config);
        X509KeyManager manager = x509Manager(SslCertHelper.createKeyManagerFactory(config, store));
        boolean selectBySni = factory == null && SslCertHelper.hasMultiplePrivateKeyEntries(store);
        return new QuicTlsCredentials(null, null, manager, selectBySni);
    }

    static boolean usesDirectCredentials(SslCertConfig config) {
        return config.getKeyManagerFactory() == null && config.getKeyStore() == null && (config.getAuthType() == null || config.getCertChainDirect() != null && config.getPrivateKeyDirect() != null);
    }

    static X509KeyManager x509Manager(KeyManagerFactory factory) throws GeneralSecurityException {
        for (KeyManager manager : factory.getKeyManagers()) {
            if (manager instanceof X509KeyManager x509) {
                return x509;
            }
        }
        throw new GeneralSecurityException("QUIC TLS requires an X509KeyManager for certificate credentials");
    }
}
