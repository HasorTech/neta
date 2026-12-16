/*
 * Copyright 2008-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ssl;
import java.security.KeyStore;
import java.util.List;
import javax.net.ssl.ManagerFactoryParameters;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class SslCertHelperTest {
    @Test
    public void alpnPrefersOnlyAnAllowedDefault() {
        SslCertConfig config = new SslCertConfig();
        config.setDefaultAppProtocol("h2");
        List<String> offered = List.of("http/1.1", "h2");
        assertEquals("h2", config.negotiateAlpn(null, offered));

        config.setAppProtocol(new String[] { "http/1.1", "h2" });
        assertEquals("h2", config.negotiateAlpn(null, offered));
        assertEquals("http/1.1", config.negotiateAlpn(null, List.of("http/1.1")));

        config.setAppProtocol(new String[] { "http/1.1" });
        assertEquals("http/1.1", config.negotiateAlpn(null, offered));
        assertNull(config.negotiateAlpn(null, List.of("h2")));
        assertNull(config.negotiateAlpn(null, List.of()));
    }

    @Test
    public void explicitFactoryHasPriorityAndIsInitializedOnce() throws Exception {
        TrustManager selected = new TrustManager() {
        };
        CountingTrustManagerFactory factory = new CountingTrustManagerFactory(selected);
        SslCertConfig config = new SslCertConfig();
        config.setTrustManagerFactory(factory);
        config.setTrustManagers(new TrustManager[] { new TrustManager() {
        } });

        assertSame(factory, SslCertHelper.createTrustManagerFactory(config, null));
        assertEquals(1, factory.initializations);
        assertSame(selected, factory.getTrustManagers()[0]);
    }

    @Test
    public void configuredManagersAreUsedWhenNoFactoryIsProvided() throws Exception {
        TrustManager selected = new TrustManager() {
        };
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

    private static final class CountingTrustManagerFactory extends SimpleTrustManagerFactory {
        private final TrustManager manager;
        private       int          initializations;

        private CountingTrustManagerFactory(TrustManager manager) {
            super("test");
            this.manager = manager;
        }

        @Override
        protected void engineInit(KeyStore keyStore) {
            if (++this.initializations > 1) {
                throw new IllegalStateException("Factory was initialized more than once");
            }
        }

        @Override
        protected void engineInit(ManagerFactoryParameters parameters) {
            throw new UnsupportedOperationException();
        }

        @Override
        protected TrustManager[] engineGetTrustManagers() {
            return new TrustManager[] { this.manager };
        }
    }
}
