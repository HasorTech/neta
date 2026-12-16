/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import net.hasor.neta.channel.transport.quic.QuicTicketDecision;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.channel.transport.quic.QuicVersion;
import net.hasor.neta.codec.ssl.SslCertConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static net.hasor.cobble.reflect.FieldUtils.readDeclaredField;
import static org.junit.jupiter.api.Assertions.*;

class QuicResumptionCacheTest {
    private static final byte[] SECRET = new byte[32];

    @Test
    void sevenDayTicketExpiresAtTheExactDeadlineAcrossClockWrap() {
        AtomicLong now = new AtomicLong(Long.MAX_VALUE - TimeUnit.DAYS.toNanos(1));
        try (QuicResumptionCache cache = new QuicResumptionCache(1, now::get)) {
            assertTrue(put(cache, 1, 604800));
            now.addAndGet(TimeUnit.DAYS.toNanos(7) - 1);
            assertEquals(1, cache.size());
            now.incrementAndGet();
            assertEquals(0, cache.size());
        }
    }

    @ParameterizedTest
    @ValueSource(longs = { 999_999_999L, 1_000_000_000L, 2_000_000_000L })
    void ticketPublicationUsesRemainingLifetimeAfterCredentialLookup(long lookupNanos) {
        AtomicLong now = new AtomicLong();
        try (QuicResumptionCache cache = new QuicResumptionCache(1, now::get)) {
            assertTrue(put(cache, 1, 60));
            SslCertConfig delayed = new SslCertConfig() {
                @Override
                public java.security.cert.X509Certificate[] getCertChainDirect() {
                    assertFalse(Thread.holdsLock(cache));
                    now.set(lookupNanos);
                    return null;
                }
            };
            boolean liveAtPublication = lookupNanos < TimeUnit.SECONDS.toNanos(1);
            assertEquals(liveAtPublication, cache.put(QuicVersion.VERSION_1, new byte[] { 2 }, SECRET, 1, 0, delayed, "localhost", 443, "h3", null, null));
            if (liveAtPublication) {
                now.incrementAndGet();
                assertEquals(0, cache.size());
            } else {
                try (var live = cache.take(QuicVersion.VERSION_1, new byte[] { 1 })) {
                    assertNotNull(live);
                }
            }
        }
    }

    @Test
    void closingDuringCredentialLookupPreventsTicketPublication() {
        try (QuicResumptionCache cache = new QuicResumptionCache(1)) {
            SslCertConfig closing = new SslCertConfig() {
                @Override
                public java.security.cert.X509Certificate[] getCertChainDirect() {
                    cache.close();
                    return null;
                }
            };
            assertThrows(IllegalStateException.class, () -> cache.put(QuicVersion.VERSION_1, new byte[] { 1 }, SECRET, 30, 0, closing, "localhost", 443, "h3", null, null));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 65536 })
    void invalidApplicationSnapshotDoesNotEvictAnExistingTicket(int size) {
        try (QuicResumptionCache cache = new QuicResumptionCache(1)) {
            assertTrue(put(cache, 1, 60));
            var state = new byte[size];
            assertThrows(IllegalArgumentException.class, () -> QuicTicketDecision.allow(state));
            assertThrows(IllegalArgumentException.class, () -> cache.put(QuicVersion.VERSION_1, new byte[] { 2 }, SECRET, 60, 0, null, "localhost", 443, "h3", null, null, null, null, null, Optional.of(state)));
            try (var live = cache.take(QuicVersion.VERSION_1, new byte[] { 1 })) {
                assertNotNull(live);
            }
        }
    }

    @Test
    void expiresEvictsAndClearsSecrets() throws Exception {
        AtomicLong now = new AtomicLong();
        QuicResumptionCache cache = new QuicResumptionCache(1, now::get);
        assertTrue(put(cache, 1, 1));
        QuicResumptionCache.Session snapshot = cache.find(QuicVersion.VERSION_1, new byte[] { 1 });
        assertTrue(put(cache, 2, 2));
        assertNull(cache.find(QuicVersion.VERSION_1, new byte[] { 1 }));
        var erased = QuicTicketTestSupport.watchPskErasure(snapshot);
        snapshot.close();
        assertTrue(erased.getAsBoolean());
        assertThrows(IllegalStateException.class, snapshot::psk);
        now.set(TimeUnit.SECONDS.toNanos(2));
        assertNull(cache.find(QuicVersion.VERSION_1, new byte[] { 2 }));
        assertEquals(0, cache.size());
        assertFalse(put(cache, 3, 0));
        assertThrows(IllegalArgumentException.class, () -> put(cache, 4, 604801));
        cache.close();
        assertThrows(IllegalStateException.class, () -> put(cache, 5, 1));
    }

    @Test
    void expiresAndClearsSecretWhileIdle() throws Exception {
        try (QuicResumptionCache cache = new QuicResumptionCache(1)) {
            assertTrue(put(cache, 1, 1));
            var erased = QuicTicketTestSupport.watchTicketErasure(cache, new byte[] { 1 }, null);
            assertNotNull(erased);
            assertFalse(erased.getAsBoolean());

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
            while (!erased.getAsBoolean() && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertTrue(erased.getAsBoolean(), "expired PSK must be cleared without another cache access");
        }
    }

    @Test
    void replacementCannotBeConsumedThroughOldSnapshot() {
        QuicResumptionCache cache = new QuicResumptionCache(2);
        assertTrue(put(cache, 1, 30));
        try (QuicResumptionCache.Session snapshot = cache.find(QuicVersion.VERSION_1, new byte[] { 1 })) {
            assertTrue(put(cache, 1, 30));
            assertNull(cache.takeIfUnchanged(snapshot));
        }
        try (QuicResumptionCache.Session current = cache.find(QuicVersion.VERSION_1, new byte[] { 1 }); QuicResumptionCache.Session taken = cache.takeIfUnchanged(current)) {
            assertNotNull(taken);
            assertNull(cache.takeIfUnchanged(current));
        }
        cache.close();
    }

    @Test
    void consumedSessionExpiresWhileHandshakeContinues() {
        AtomicLong now = new AtomicLong();
        QuicResumptionCache cache = new QuicResumptionCache(1, now::get);
        assertTrue(put(cache, 1, 1));
        try (QuicResumptionCache.Session claimed = cache.take(QuicVersion.VERSION_1, new byte[] { 1 })) {
            assertFalse(claimed.expired(TimeUnit.SECONDS.toNanos(1) - 1));
            assertTrue(claimed.expired(TimeUnit.SECONDS.toNanos(1)));
        }
        cache.close();
    }

    @Test
    void earlyDataTicketAgeUnwrapsAndBoundsClockSkew() {
        AtomicLong now = new AtomicLong();
        long ageAdd = 0xffffffffL;
        try (QuicResumptionCache cache = new QuicResumptionCache(1, now::get)) {
            cache.put(QuicVersion.VERSION_1, new byte[] { 1 }, SECRET, 60, ageAdd, new SslCertConfig(), "example.test", 443, "h3", null, null);
            try (QuicResumptionCache.Session session = cache.take(QuicVersion.VERSION_1, new byte[] { 1 })) {
                now.set(TimeUnit.SECONDS.toNanos(20));
                assertTrue(session.freshForEarlyData(9_999, now.get()));
                assertTrue(session.freshForEarlyData(29_999, now.get()));
                assertFalse(session.freshForEarlyData(9_998, now.get()));
                assertFalse(session.freshForEarlyData(30_000, now.get()));
                assertFalse(session.expired(now.get()));
                assertFalse(session.freshForEarlyData(59_999, TimeUnit.SECONDS.toNanos(60)));
                assertFalse(session.freshForEarlyData(ageAdd, -1));
            }
        }
    }

    @Test
    void clientMatchingUsesConfigurationIdentityAndNegotiatedAlpn() {
        AtomicLong now = new AtomicLong();
        QuicResumptionCache cache = new QuicResumptionCache(4, now::get);
        SslCertConfig ssl = new SslCertConfig();
        cache.put(QuicVersion.VERSION_1, new byte[] { 1 }, SECRET, 30, 0xffffffffL, ssl, "example.test", 443, "h3", null, null);
        assertNull(cache.takeClient(QuicVersion.VERSION_1, new SslCertConfig(), "example.test", 443, new String[] { "h3" }));
        assertNull(cache.takeClient(QuicVersion.VERSION_1, ssl, "example.test", 444, new String[] { "h3" }));
        assertNull(cache.takeClient(QuicVersion.VERSION_1, ssl, "example.test", 443, new String[] { "other" }));
        now.set(TimeUnit.MILLISECONDS.toNanos(2));
        QuicResumptionCache.Session taken = cache.takeClient(QuicVersion.VERSION_1, ssl, "example.test", 443, new String[] { "h3" });
        assertNotNull(taken);
        assertEquals(1, taken.obfuscatedAge(now.get()));
        assertNull(cache.find(QuicVersion.VERSION_1, new byte[] { 1 }));
        taken.close();
    }

    @Test
    void clientKeepsIdenticalTicketBytesForDistinctOrigins() {
        QuicResumptionCache cache = QuicResumptionCache.CLIENT;
        SslCertConfig ssl = new SslCertConfig();
        byte[] identity = "cache-origin-test".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
        byte[] otherSecret = new byte[32];
        otherSecret[0] = 1;
        int version = QuicVersion.VERSION_1;
        cache.put(version, identity, SECRET, 30, 0, ssl, "example.test", 443, "h3", null, null);
        cache.put(version, identity, otherSecret, 30, 0, ssl, "example.test", 444, "h3", null, null);
        try (var first = cache.takeClient(version, ssl, "example.test", 443, new String[] { "h3" }); var second = cache.takeClient(version, ssl, "example.test", 444, new String[] { "h3" })) {
            assertNotNull(first);
            assertNotNull(second);
            assertArrayEquals(SECRET, first.psk());
            assertArrayEquals(otherSecret, second.psk());
        }
    }

    @Test
    void withdrawingTicketKeepsOtherOriginAndAlpn() {
        QuicResumptionCache cache = QuicResumptionCache.CLIENT;
        SslCertConfig ssl = new SslCertConfig();
        byte[] ticket = { 42 };
        int version = QuicVersion.VERSION_1;
        cache.put(version, ticket, SECRET, 60, 0, ssl, "example.test", 443, "h3", null, null);
        cache.put(version, ticket, SECRET, 60, 0, ssl, "example.test", 444, "h3", null, null);
        cache.put(version, ticket, SECRET, 60, 0, ssl, "example.test", 443, "other", null, null);
        cache.discardClientTicket(version, ticket, ssl, "example.test", 443, "h3");
        cache.discardClientTicket(version, ticket, ssl, "example.test", 443, "h3");
        assertNull(cache.takeClient(version, ssl, "example.test", 443, new String[] { "h3" }));
        try (var port = cache.takeClient(version, ssl, "example.test", 444, new String[] { "h3" }); var alpn = cache.takeClient(version, ssl, "example.test", 443, new String[] { "other" })) {
            assertNotNull(port);
            assertNotNull(alpn);
        }
    }

    @Test
    void onlyOneConcurrentTakeSucceeds() throws Exception {
        QuicResumptionCache cache = new QuicResumptionCache(4);
        assertTrue(put(cache, 1, 30));
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger successes = new AtomicInteger();
        Thread[] workers = new Thread[8];
        for (int i = 0; i < workers.length; i++) {
            workers[i] = new Thread(() -> {
                try {
                    start.await();
                    QuicResumptionCache.Session session = cache.take(QuicVersion.VERSION_1, new byte[] { 1 });
                    if (session != null) {
                        successes.incrementAndGet();
                        session.close();
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            });
            workers[i].start();
        }
        start.countDown();
        for (Thread worker : workers) {
            worker.join();
        }
        assertEquals(1, successes.get());
        cache.close();
    }

    @Test
    void closingOrTakingLastEntryCancelsTheCleanupTask() throws Exception {
        QuicResumptionCache cache = new QuicResumptionCache(1);
        assertTrue(put(cache, 1, 600));
        var scheduled = (ScheduledFuture<?>) readDeclaredField(cache, "cleanup", true);
        assertNotNull(scheduled);
        try (QuicResumptionCache.Session ignored = cache.take(QuicVersion.VERSION_1, new byte[] { 1 })) {
            assertTrue(scheduled.isCancelled());
            assertNull(readDeclaredField(cache, "cleanup", true));
        }
        assertTrue(put(cache, 2, 600));
        scheduled = (ScheduledFuture<?>) readDeclaredField(cache, "cleanup", true);
        assertNotNull(scheduled);
        cache.close();
        assertTrue(scheduled.isCancelled());
        assertNull(readDeclaredField(cache, "cleanup", true));
    }

    @Test
    void detectsCredentialConfigurationChangesAndCopiesRequestCriteria() {
        QuicResumptionCache cache = new QuicResumptionCache(1);
        SslCertConfig config = new SslCertConfig();
        config.setKeyPassword("old");
        String[] types = { "RSA" };
        javax.security.auth.x500.X500Principal[] authorities = { new javax.security.auth.x500.X500Principal("CN=CA") };
        cache.put(QuicVersion.VERSION_1, new byte[] { 1 }, SECRET, 30, 0, config, "localhost", 443, "h3", null, null, types, authorities);
        types[0] = "EC";
        authorities[0] = new javax.security.auth.x500.X500Principal("CN=Other");
        try (QuicResumptionCache.Session session = cache.take(QuicVersion.VERSION_1, new byte[] { 1 })) {
            assertTrue(session.credentialsUnchanged());
            assertEquals("RSA", session.clientKeyTypes()[0]);
            assertEquals(new javax.security.auth.x500.X500Principal("CN=CA"), session.clientAuthorities()[0]);
            session.clientKeyTypes()[0] = "EC";
            assertEquals("RSA", session.clientKeyTypes()[0]);
            config.setKeyPassword("new");
            assertFalse(session.credentialsUnchanged());
        }
        cache.close();
    }

    @Test
    void changingClientAuthenticationInvalidatesTicket() {
        net.hasor.neta.codec.ssl.SslConfig config = new net.hasor.neta.codec.ssl.SslConfig();
        QuicResumptionCache cache = new QuicResumptionCache(1);
        cache.put(QuicVersion.VERSION_1, new byte[] { 1 }, SECRET, 30, 0, config, "localhost", 443, "h3", null, null);
        try (QuicResumptionCache.Session session = cache.take(QuicVersion.VERSION_1, new byte[] { 1 })) {
            assertTrue(session.credentialsUnchanged());
            config.setClientAuth(net.hasor.neta.codec.ssl.SslClientAuth.OPTIONAL);
            assertFalse(session.credentialsUnchanged());
        }
        cache.close();
    }

    @Test
    void detectsInPlaceStoreAndCredentialFileChanges(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
        SslCertConfig config = new SslCertConfig();
        java.nio.file.Path file = dir.resolve("identity.pem");
        java.nio.file.Files.writeString(file, "first");
        config.setPemCertChain(file.toUri().toString());
        QuicResumptionCache cache = new QuicResumptionCache(2);
        cache.put(QuicVersion.VERSION_1, new byte[] { 1 }, SECRET, 30, 0, config, "localhost", 443, "h3", null, null);
        try (QuicResumptionCache.Session session = cache.take(QuicVersion.VERSION_1, new byte[] { 1 })) {
            assertTrue(session.credentialsUnchanged());
            java.nio.file.Files.writeString(file, "other");
            assertFalse(session.credentialsUnchanged());
        }
        java.security.KeyStore store = java.security.KeyStore.getInstance("JKS");
        store.load(null, null);
        config.setPemCertChain(null);
        config.setKeyStore(store);
        cache.put(QuicVersion.VERSION_1, new byte[] { 2 }, SECRET, 30, 0, config, "localhost", 443, "h3", null, null);
        try (QuicResumptionCache.Session session = cache.take(QuicVersion.VERSION_1, new byte[] { 2 })) {
            assertTrue(session.credentialsUnchanged());
            store.setCertificateEntry("new", QuicTlsTestSupport.certificate()[0]);
            assertFalse(session.credentialsUnchanged());
        }
        cache.close();
    }

    @Test
    void ignoresMissingCredentialPathsWhenDirectIdentityTakesPrecedence(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
        SslCertConfig config = QuicTlsTestSupport.serverConfig();
        config.setAuthType(net.hasor.neta.codec.ssl.SslAuthKeyType.JKS);
        config.setJksResource(dir.resolve("unused.jks").toUri().toString());
        config.setPemPrivate(dir.resolve("unused.pem").toUri().toString());
        QuicResumptionCache cache = new QuicResumptionCache(1);
        cache.put(QuicVersion.VERSION_1, new byte[] { 1 }, SECRET, 30, 0, config, "localhost", 443, "h3", null, null);
        try (QuicResumptionCache.Session session = cache.take(QuicVersion.VERSION_1, new byte[] { 1 })) {
            assertTrue(session.credentialsUnchanged());
        }
        cache.close();
    }

    @Test
    void inaccessibleCredentialSourceDisablesResumption(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) {
        SslCertConfig config = new SslCertConfig();
        config.setPemPrivate(dir.resolve("missing.pem").toUri().toString());
        QuicResumptionCache cache = new QuicResumptionCache(1);
        cache.put(QuicVersion.VERSION_1, new byte[] { 1 }, SECRET, 30, 0, config, "localhost", 443, "h3", null, null);
        try (QuicResumptionCache.Session session = cache.take(QuicVersion.VERSION_1, new byte[] { 1 })) {
            assertFalse(session.credentialsUnchanged());
        }
        cache.close();
    }

    @Test
    void fingerprintsManagerWithoutReadingPrivateKeys() throws Exception {
        X509KeyManagerWithoutExport manager = new X509KeyManagerWithoutExport();
        javax.net.ssl.KeyManagerFactory factory = new javax.net.ssl.KeyManagerFactory(new javax.net.ssl.KeyManagerFactorySpi() {
            @Override
            protected void engineInit(java.security.KeyStore store, char[] password) {
            }

            @Override
            protected void engineInit(javax.net.ssl.ManagerFactoryParameters parameters) {
            }

            @Override
            protected javax.net.ssl.KeyManager[] engineGetKeyManagers() {
                return new javax.net.ssl.KeyManager[] { new javax.net.ssl.KeyManager() {
                }, manager, new javax.net.ssl.KeyManager() {
                } };
            }
        }, new java.security.Provider("test-provider", "1", "test") {
        }, "test") {
        };
        factory.init((java.security.KeyStore) null, null);
        SslCertConfig config = new SslCertConfig();
        config.setKeyManagerFactory(factory);
        QuicResumptionCache cache = new QuicResumptionCache(1);
        cache.put(QuicVersion.VERSION_1, new byte[] { 1 }, SECRET, 30, 0, config, "localhost", 443, "h3", null, null);
        try (QuicResumptionCache.Session session = cache.take(QuicVersion.VERSION_1, new byte[] { 1 })) {
            assertTrue(session.credentialsUnchanged());
            manager.alias = "new";
            assertFalse(session.credentialsUnchanged());
        }
        cache.close();
    }

    private static final class X509KeyManagerWithoutExport implements javax.net.ssl.X509KeyManager {
        String alias = "token";

        @Override
        public String[] getClientAliases(String type, java.security.Principal[] issuers) {
            return new String[] { alias };
        }

        @Override
        public String chooseClientAlias(String[] types, java.security.Principal[] issuers, java.net.Socket socket) {
            return alias;
        }

        @Override
        public String[] getServerAliases(String type, java.security.Principal[] issuers) {
            return new String[] { alias };
        }

        @Override
        public String chooseServerAlias(String type, java.security.Principal[] issuers, java.net.Socket socket) {
            return alias;
        }

        @Override
        public java.security.cert.X509Certificate[] getCertificateChain(String selected) {
            try {
                return QuicTlsTestSupport.certificate();
            } catch (Exception failure) {
                throw new IllegalStateException(failure);
            }
        }

        @Override
        public java.security.PrivateKey getPrivateKey(String selected) {
            throw new AssertionError("Credential fingerprint must not read or export private keys");
        }
    }

    @Test
    void copiesInputAndSnapshot() {
        QuicResumptionCache cache = new QuicResumptionCache(4);
        byte[] ticket = { 1 };
        byte[] secret = new byte[32];
        secret[0] = 7;
        cache.put(QuicVersion.VERSION_1, ticket, secret, 10, 0, null, null, 0, null, null, null);
        ticket[0] = 2;
        secret[0] = 8;
        try (QuicResumptionCache.Session snapshot = cache.find(QuicVersion.VERSION_1, new byte[] { 1 })) {
            byte[] copy = snapshot.psk();
            assertEquals(7, copy[0]);
            copy[0] = 9;
            assertEquals(7, snapshot.psk()[0]);
        }
        try (QuicResumptionCache.Session taken = cache.take(QuicVersion.VERSION_1, new byte[] { 1 })) {
            assertEquals(7, taken.psk()[0]);
        }
        cache.close();
    }

    private static boolean put(QuicResumptionCache cache, int identity, long lifetime) {
        byte[] secret = new byte[32];
        secret[0] = 5;
        return cache.put(QuicVersion.VERSION_1, new byte[] { (byte) identity }, secret, lifetime, 0, null, null, 0, null, null, null);
    }

}
