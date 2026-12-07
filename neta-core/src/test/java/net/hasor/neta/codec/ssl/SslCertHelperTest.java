/*
 * Copyright 2008-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ssl;
import java.security.KeyStore;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.ManagerFactoryParameters;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.TrustManagerFactorySpi;
import javax.net.ssl.X509TrustManager;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class SslCertHelperTest {
    @Test
    public void explicitFactoryHasPriorityAndIsInitializedOnce() throws Exception {
        AtomicInteger initializations = new AtomicInteger();
        TrustManager selected = new TrustManager() { };
        TrustManagerFactory factory = new CountingTrustManagerFactory(initializations, selected);
        SslCertConfig config = new SslCertConfig();
        config.setTrustManagerFactory(factory);
        config.setTrustManagers(new TrustManager[] { new TrustManager() { } });

        assertSame(factory, SslCertHelper.createTrustManagerFactory(config, null));
        assertEquals(1, initializations.get());
        assertSame(selected, factory.getTrustManagers()[0]);
    }

    @Test
    public void configuredManagersAreUsedWhenNoFactoryIsProvided() throws Exception {
        TrustManager selected = new TrustManager() { };
        SslCertConfig config = new SslCertConfig();
        config.setTrustManagers(new TrustManager[] { selected });
        TrustManagerFactory factory = SslCertHelper.createTrustManagerFactory(config, null);

        assertSame(selected, factory.getTrustManagers()[0]);
        assertNotSame(config.getTrustManagers(), factory.getTrustManagers());
    }

    @Test
    public void defaultFactoryUsesTheProvidedTrustStore() throws Exception {
        KeyStore store = KeyStore.getInstance(KeyStore.getDefaultType());
        store.load(null, null);

        TrustManagerFactory factory = SslCertHelper.createTrustManagerFactory(new SslCertConfig(), store);

        assertEquals(TrustManagerFactory.getDefaultAlgorithm(), factory.getAlgorithm());
        X509TrustManager trust = (X509TrustManager) factory.getTrustManagers()[0];
        assertEquals(0, trust.getAcceptedIssuers().length);
    }

    private static final class CountingTrustManagerFactory extends TrustManagerFactory {
        private CountingTrustManagerFactory(AtomicInteger initializations, TrustManager manager) throws Exception {
            super(new TrustManagerFactorySpi() {
                @Override
                protected void engineInit(KeyStore keyStore) {
                    if (initializations.incrementAndGet() > 1) {
                        throw new IllegalStateException("Factory was initialized more than once");
                    }
                }

                @Override
                protected void engineInit(ManagerFactoryParameters parameters) {
                    throw new UnsupportedOperationException();
                }

                @Override
                protected TrustManager[] engineGetTrustManagers() {
                    return new TrustManager[] { manager };
                }
            }, TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm()).getProvider(), "test");
        }
    }
}
