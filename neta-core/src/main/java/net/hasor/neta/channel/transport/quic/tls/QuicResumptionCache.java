/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.security.DigestOutputStream;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.util.*;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.X509KeyManager;
import javax.security.auth.x500.X500Principal;
import net.hasor.cobble.ResourcesUtils;
import net.hasor.neta.channel.transport.quic.QuicTicketDecision;
import net.hasor.neta.channel.transport.quic.crypto.QuicCipher;
import net.hasor.neta.codec.ssl.SslAuthKeyType;
import net.hasor.neta.codec.ssl.SslCertConfig;
import net.hasor.neta.codec.ssl.SslCertHelper;
import net.hasor.neta.codec.ssl.SslConfig;

/**
 * Bounded, in-memory storage of TLS 1.3 resumption tickets.
 * Cache entries own their secret arrays and are removed atomically on use.
 */
public final class QuicResumptionCache implements AutoCloseable {
    static final  QuicResumptionCache     CLIENT               = new QuicResumptionCache(256, System::nanoTime, true);
    static final  long                    MAX_LIFETIME_SECONDS = TimeUnit.DAYS.toSeconds(7);
    private final int                     capacity;
    private final boolean                 clientScoped;
    private final LongSupplier            nanoTime;
    private final Map<TicketKey, Session> sessions             = new LinkedHashMap<>();
    private       boolean                 closed;
    private       ScheduledFuture<?>      cleanup;
    private       long                    cleanupGeneration;

    QuicResumptionCache(int capacity) {
        this(capacity, System::nanoTime);
    }

    public QuicResumptionCache(int capacity, LongSupplier nanoTime) {
        this(capacity, nanoTime, false);
    }

    private QuicResumptionCache(int capacity, LongSupplier nanoTime, boolean clientScoped) {
        this.clientScoped = clientScoped;
        if (capacity <= 0) {
            throw new IllegalArgumentException("Ticket cache capacity must be positive");
        }

        this.capacity = capacity;
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
    }

    /**
     * Stores a defensive copy. Lifetime is measured with the cache's monotonic clock.
     * A zero lifetime is an instruction to discard the ticket.
     */
    boolean put(int version, byte[] ticket, byte[] psk, long lifetimeSeconds, long ageAdd, SslCertConfig sslConfig, String peerHost, int peerPort, String alpn, X509Certificate[] peerChain, X509Certificate[] localChain) {
        return put(version, ticket, psk, lifetimeSeconds, ageAdd, sslConfig, peerHost, peerPort, alpn, peerChain, localChain, null, null);
    }

    boolean put(int version, byte[] ticket, byte[] psk, long lifetimeSeconds, long ageAdd, SslCertConfig sslConfig, String peerHost, int peerPort, String alpn, X509Certificate[] peerChain, X509Certificate[] localChain, String[] keyTypes, X500Principal[] issuers) {
        return put(version, ticket, psk, lifetimeSeconds, ageAdd, sslConfig, peerHost, peerPort, alpn, peerChain, localChain, keyTypes, issuers, null);
    }

    boolean put(int version, byte[] ticket, byte[] psk, long lifetimeSeconds, long ageAdd, SslCertConfig sslConfig, String peerHost, int peerPort, String alpn, X509Certificate[] peerChain, X509Certificate[] localChain, String[] keyTypes, X500Principal[] issuers, Map<Integer, Long> earlyDataParameters) {
        return put(version, ticket, psk, lifetimeSeconds, ageAdd, sslConfig, peerHost, peerPort, alpn, peerChain, localChain, keyTypes, issuers, earlyDataParameters, Optional.empty());
    }

    boolean put(int version, byte[] ticket, byte[] psk, long lifetimeSeconds, long ageAdd, SslCertConfig sslConfig, String peerHost, int peerPort, String alpn, X509Certificate[] peerChain, X509Certificate[] localChain, String[] keyTypes, X500Principal[] issuers, Map<Integer, Long> earlyDataParameters, Optional<byte[]> ticketSnapshot) {
        return put(version, ticket, psk, lifetimeSeconds, ageAdd, sslConfig, peerHost, peerPort, alpn, peerChain, localChain, keyTypes, issuers, earlyDataParameters, ticketSnapshot, QuicCipher.TLS_AES_128_GCM_SHA256);
    }

    boolean put(int version, byte[] ticket, byte[] psk, long lifetimeSeconds, long ageAdd, SslCertConfig sslConfig, String peerHost, int peerPort, String alpn, X509Certificate[] peerChain, X509Certificate[] localChain, String[] keyTypes, X500Principal[] issuers, Map<Integer, Long> earlyDataParameters, Optional<byte[]> ticketSnapshot, QuicCipher cipher) {
        return put(version, ticket, psk, lifetimeSeconds, ageAdd, sslConfig, peerHost, this.clientScoped ? clientSni(sslConfig, peerHost) : null, peerPort, alpn, peerChain, localChain, keyTypes, issuers, earlyDataParameters, ticketSnapshot, cipher);
    }

    boolean put(int version, byte[] ticket, byte[] psk, long lifetimeSeconds, long ageAdd, SslCertConfig sslConfig, String peerHost, String sniHost, int peerPort, String alpn, X509Certificate[] peerChain, X509Certificate[] localChain, String[] keyTypes, X500Principal[] issuers, Map<Integer, Long> earlyDataParameters, Optional<byte[]> ticketSnapshot, QuicCipher cipher) {
        synchronized (this) {
            checkOpen();
        }

        if (ticket == null || ticket.length == 0 || ticket.length > 65535 || psk == null || psk.length != 32 || lifetimeSeconds < 0 || lifetimeSeconds > MAX_LIFETIME_SECONDS || ageAdd < 0 || ageAdd > 0xffffffffL || peerPort < 0 || peerPort > 65535) {
            throw new IllegalArgumentException("Invalid resumption ticket");
        }

        long issuedAt = this.nanoTime.getAsLong();
        // Credential providers can perform I/O or call back into the listener during lookup.
        ConfigStamp credentials = lifetimeSeconds == 0 ? null : new ConfigStamp(sslConfig);
        Map<Integer, Long> parameters = earlyDataParameters == null ? null : Map.copyOf(earlyDataParameters);
        if (ticketSnapshot.filter(bytes -> bytes.length == 0 || bytes.length > QuicTicketDecision.MAX_SNAPSHOT_BYTES).isPresent()) {
            throw new IllegalArgumentException("Ticket snapshot must contain 1 to 65535 bytes");
        }
        Optional<byte[]> snapshot = lifetimeSeconds == 0 ? Optional.empty() : ticketSnapshot.map(byte[]::clone);
        synchronized (this) {
            checkOpen();
            long now = this.nanoTime.getAsLong();
            removeExpired(now);
            long elapsed = now - issuedAt;
            if (lifetimeSeconds > 0 && (elapsed < 0 || elapsed >= TimeUnit.SECONDS.toNanos(lifetimeSeconds))) {
                cancelCleanupIfEmpty();
                return false;
            }

            TicketKey key = this.clientScoped ? new TicketKey(version, ticket, sslConfig, peerHost, sniHost, peerPort, alpn) : new TicketKey(version, ticket);
            discard(key);
            if (lifetimeSeconds == 0) {
                scheduleCleanup(now);
                return false;
            }

            while (this.sessions.size() >= this.capacity) {
                Iterator<Session> entries = this.sessions.values().iterator();
                Session oldest = entries.next();
                entries.remove();
                oldest.close();
            }

            Session session = new Session(version, new Object(), credentials, ticket, psk, issuedAt, lifetimeSeconds, ageAdd, sslConfig, peerHost, sniHost, peerPort, alpn, peerChain, localChain, keyTypes, issuers, parameters, snapshot, cipher);
            this.sessions.put(key, session);
            scheduleCleanup(now);
            return true;
        }
    }

    synchronized void discardClientTicket(int version, byte[] ticket, SslCertConfig sslConfig, String peerHost, int peerPort, String alpn) {
        discardClientTicket(version, ticket, sslConfig, peerHost, clientSni(sslConfig, peerHost), peerPort, alpn);
    }

    synchronized void discardClientTicket(int version, byte[] ticket, SslCertConfig sslConfig, String peerHost, String sniHost, int peerPort, String alpn) {
        checkOpen();
        discard(new TicketKey(version, ticket, sslConfig, peerHost, sniHost, peerPort, alpn));
        cancelCleanupIfEmpty();
    }

    private void discard(TicketKey key) {
        Session old = this.sessions.remove(key);
        if (old != null) {
            old.close();
        }
    }

    /**
     * Returns an independent snapshot of a ticket from this QUIC version for binder verification.
     * A caller must close it and can consume the verified entry with {@link #takeIfUnchanged(Session)}.
     */
    synchronized Session find(int version, byte[] ticket) {
        checkOpen();
        if (ticket == null) {
            return null;
        }

        removeExpired(this.nanoTime.getAsLong());
        Session stored = this.sessions.get(new TicketKey(version, ticket));
        cancelCleanupIfEmpty();
        return stored == null ? null : stored.copy();
    }

    /** Atomically transfers a ticket to one caller, which must close it. */
    synchronized Session take(int version, byte[] ticket) {
        checkOpen();
        if (ticket == null) {
            return null;
        }

        removeExpired(this.nanoTime.getAsLong());
        Session taken = this.sessions.remove(new TicketKey(version, ticket));
        cancelCleanupIfEmpty();
        return taken;
    }

    /**
     * Atomically consumes the same cache entry that was inspected for a binder.
     * If a ticket identity was replaced in the meantime, it remains untouched.
     */
    synchronized Session takeIfUnchanged(Session verified) {
        checkOpen();
        if (verified == null) {
            return null;
        }

        TicketKey key = new TicketKey(verified.version, verified.ticket());
        removeExpired(this.nanoTime.getAsLong());
        Session stored = this.sessions.get(key);
        if (stored == null || stored.generation != verified.generation) {
            cancelCleanupIfEmpty();
            return null;
        }

        Session taken = this.sessions.remove(key);
        cancelCleanupIfEmpty();
        return taken;
    }

    boolean freshForEarlyData(Session session, long obfuscatedAge) {
        return session.freshForEarlyData(obfuscatedAge, this.nanoTime.getAsLong());
    }

    /** A ticket consumed on the first ClientHello retains its original deadline across HRR. */
    synchronized boolean canResumeClaimed(Session session) {
        return !this.closed && !session.expired(this.nanoTime.getAsLong());
    }

    /**
     * Takes the newest compatible ticket. The SSL configuration is compared by identity.
     * The caller must independently check the current trust and authentication policy.
     */
    synchronized Session takeClient(int version, SslCertConfig sslConfig, String peerHost, int peerPort, String[] offeredAlpn) {
        return takeClient(version, sslConfig, peerHost, clientSni(sslConfig, peerHost), peerPort, offeredAlpn);
    }

    synchronized Session takeClient(int version, SslCertConfig sslConfig, String peerHost, String sniHost, int peerPort, String[] offeredAlpn) {
        checkOpen();
        removeExpired(this.nanoTime.getAsLong());
        TicketKey selected = null;
        for (Map.Entry<TicketKey, Session> entry : this.sessions.entrySet()) {
            Session session = entry.getValue();
            if (session.version == version && session.sslConfig == sslConfig && Objects.equals(session.peerHost, peerHost) && (!this.clientScoped || Objects.equals(session.sniHost, sniHost)) && session.peerPort == peerPort && contains(offeredAlpn, session.alpn)) {
                selected = entry.getKey();
            }
        }

        Session taken = selected == null ? null : this.sessions.remove(selected);
        cancelCleanupIfEmpty();
        return taken;
    }

    /** Returns owned ticket snapshots for one client endpoint. The caller closes each snapshot. */
    synchronized List<Session> clientTicketSnapshots(SslCertConfig sslConfig, int peerPort) {
        checkOpen();
        removeExpired(this.nanoTime.getAsLong());
        cancelCleanupIfEmpty();
        var snapshots = new ArrayList<Session>();
        for (Session session : this.sessions.values()) {
            if (session.sslConfig == sslConfig && session.peerPort == peerPort) {
                snapshots.add(session.copy());
            }
        }
        return snapshots;
    }

    synchronized BooleanSupplier ticketErasureStatus(int version, byte[] ticket, SslCertConfig sslConfig, String peerHost, int peerPort, String alpn) {
        TicketKey key = this.clientScoped ? new TicketKey(version, ticket, sslConfig, peerHost, clientSni(sslConfig, peerHost), peerPort, alpn) : new TicketKey(version, ticket);
        Session session = this.sessions.get(key);
        return session == null ? null : session::isPskErased;
    }

    synchronized BooleanSupplier cleanupCancellationStatus() {
        return this.cleanup == null ? null : this.cleanup::isCancelled;
    }

    public synchronized int size() {
        checkOpen();
        removeExpired(this.nanoTime.getAsLong());
        cancelCleanupIfEmpty();
        return this.sessions.size();
    }

    @Override
    public synchronized void close() {
        for (Session session : this.sessions.values()) {
            session.close();
        }

        this.sessions.clear();
        this.closed = true;
        this.cleanupGeneration++;
        if (this.cleanup != null) {
            this.cleanup.cancel(false);
            this.cleanup = null;
        }
    }

    private void checkOpen() {
        if (this.closed) {
            throw new IllegalStateException("Resumption cache is closed");
        }
    }

    private void cancelCleanupIfEmpty() {
        if (this.sessions.isEmpty() && this.cleanup != null) {
            this.cleanupGeneration++;
            this.cleanup.cancel(false);
            this.cleanup = null;
        }
    }

    private void scheduleCleanup(long now) {
        this.cleanupGeneration++;
        if (this.cleanup != null) {
            this.cleanup.cancel(false);
            this.cleanup = null;
        }

        long earliest = Long.MAX_VALUE;
        for (Session session : this.sessions.values()) {
            long elapsed = now - session.issuedAtNanos;
            long remaining = elapsed < 0 ? 0 : session.lifetimeNanos - elapsed;
            earliest = Math.min(earliest, Math.max(0, remaining));
        }

        if (earliest != Long.MAX_VALUE) {
            long generation = this.cleanupGeneration;
            this.cleanup = CleanupExecutor.TIMER.schedule(() -> expireScheduled(generation), earliest, TimeUnit.NANOSECONDS);
        }
    }

    private synchronized void expireScheduled(long generation) {
        if (this.closed || generation != this.cleanupGeneration) {
            return;
        }

        this.cleanup = null;
        long now = this.nanoTime.getAsLong();
        removeExpired(now);
        scheduleCleanup(now);
    }

    /** One daemon for all caches; its worker exits after being idle. */
    private static final class CleanupExecutor {
        static final ScheduledThreadPoolExecutor TIMER = create();

        private static ScheduledThreadPoolExecutor create() {
            ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(1, runnable -> {
                Thread worker = new Thread(runnable, "Neta-QUIC-ticket-expiry");
                worker.setDaemon(true);
                return worker;
            });

            timer.setRemoveOnCancelPolicy(true);
            timer.setKeepAliveTime(30, TimeUnit.SECONDS);
            timer.allowCoreThreadTimeOut(true);
            return timer;
        }
    }

    private void removeExpired(long now) {
        Iterator<Session> entries = this.sessions.values().iterator();
        while (entries.hasNext()) {
            Session session = entries.next();
            if (session.expired(now)) {
                entries.remove();
                session.close();
            }
        }
    }

    private static boolean contains(String[] values, String value) {
        if (values == null) {
            return value == null;
        }

        for (String candidate : values) {
            if (Objects.equals(candidate, value)) {
                return true;
            }
        }
        return false;
    }

    private static String clientSni(SslCertConfig config, String peerHost) {
        return config == null ? null : SslCertHelper.resolveClientSni(config, peerHost);
    }

    private static final class TicketKey {
        private final int           version;
        private final byte[]        bytes;
        private final int           hash;
        private final SslCertConfig config;
        private final String        host;
        private final String        sniHost;
        private final int           port;
        private final String        alpn;

        TicketKey(int version, byte[] bytes) {
            this(version, bytes, null, null, null, -1, null);
        }

        TicketKey(int version, byte[] bytes, SslCertConfig config, String host, String sniHost, int port, String alpn) {
            this.config = config;
            this.host = host;
            this.sniHost = sniHost;
            this.port = port;
            this.alpn = alpn;
            this.version = version;
            this.bytes = bytes.clone();
            this.hash = Objects.hash(version, Arrays.hashCode(this.bytes), System.identityHashCode(config), host, sniHost, port, alpn);
        }

        @Override
        public int hashCode() {
            return this.hash;
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof TicketKey key && this.version == key.version && this.config == key.config && this.port == key.port && Objects.equals(this.host, key.host) && Objects.equals(this.sniHost, key.sniHost) && Objects.equals(this.alpn, key.alpn) && MessageDigest.isEqual(this.bytes, key.bytes);
        }
    }

    /** Captures shared credential configuration at ticket issuance without retaining the password. */
    private static final class ConfigStamp {
        private final Object            privateKey;
        private final Object            keyStore;
        private final Object            keyManagerFactory;
        private final Object            authType;
        private final Object            clientAuth;
        private final X509Certificate[] chain;
        private final String            jksResource;
        private final String            pemChain;
        private final String            pemPrivate;
        private final byte[]            passwordHash;
        private final byte[]            materialHash;

        ConfigStamp(SslCertConfig config) {
            this.privateKey = config == null ? null : config.getPrivateKeyDirect();
            this.keyStore = config == null ? null : config.getKeyStore();
            this.keyManagerFactory = config == null ? null : config.getKeyManagerFactory();
            this.authType = config == null ? null : config.getAuthType();
            this.clientAuth = config instanceof SslConfig ssl ? ssl.getClientAuth() : null;
            X509Certificate[] certificates = config == null ? null : config.getCertChainDirect();
            this.chain = certificates == null ? null : certificates.clone();
            this.jksResource = config == null ? null : config.getJksResource();
            this.pemChain = config == null ? null : config.getPemCertChain();
            this.pemPrivate = config == null ? null : config.getPemPrivate();
            this.passwordHash = hashPassword(config == null ? null : config.getKeyPassword());
            this.materialHash = materialHash(config);
        }

        boolean matches(SslCertConfig config) {
            if (config == null) {
                return this.privateKey == null && this.keyStore == null && this.keyManagerFactory == null && this.authType == null && this.chain == null && this.jksResource == null && this.pemChain == null && this.pemPrivate == null && this.passwordHash == null && this.materialHash != null;
            }
            return this.privateKey == config.getPrivateKeyDirect() && this.keyStore == config.getKeyStore() && this.keyManagerFactory == config.getKeyManagerFactory() && this.authType == config.getAuthType() && Objects.equals(this.clientAuth, config instanceof SslConfig ssl ? ssl.getClientAuth() : null) && Arrays.equals(this.chain, config.getCertChainDirect()) && Objects.equals(this.jksResource, config.getJksResource()) && Objects.equals(this.pemChain, config.getPemCertChain()) && Objects.equals(this.pemPrivate, config.getPemPrivate()) && Arrays.equals(this.passwordHash,
                    hashPassword(config.getKeyPassword())) && this.materialHash != null && MessageDigest.isEqual(this.materialHash, materialHash(config));
        }

        private static byte[] materialHash(SslCertConfig config) {
            try {
                MessageDigest hash = MessageDigest.getInstance("SHA-256");
                DataOutputStream output = new DataOutputStream(new DigestOutputStream(OutputStream.nullOutputStream(), hash));
                if (config != null) {
                    fingerprintCredentialSource(output, config);
                }
                output.flush();
                return hash.digest();
            } catch (GeneralSecurityException | IOException | RuntimeException unavailable) {
                // A changing or inaccessible credential source cannot safely support resumption.
                return null;
            }
        }

        private static void fingerprintCredentialSource(DataOutputStream output, SslCertConfig config) throws GeneralSecurityException, IOException {
            KeyManagerFactory factory = config.getKeyManagerFactory();
            if (factory != null) {
                try {
                    fingerprintFactory(output, factory);
                    return;
                } catch (IllegalStateException uninitialized) {
                    // Shared SSL configuration initializes this factory from the configured store.
                }
            }

            if (QuicTlsCredentials.usesDirectCredentials(config)) {
                if (config.getCertChainDirect() == null) {
                    fingerprintResource(output, config.getPemCertChain());
                }
                if (config.getPrivateKeyDirect() == null) {
                    fingerprintResource(output, config.getPemPrivate());
                }
            } else if (config.getAuthType() == SslAuthKeyType.JKS) {
                fingerprintResource(output, config.getJksResource());
            } else if (config.getAuthType() == SslAuthKeyType.PEM) {
                fingerprintResource(output, config.getPemCertChain());
                fingerprintResource(output, config.getPemPrivate());
            } else {
                fingerprintStore(output, config.getKeyStore());
            }
        }

        private static void fingerprintStore(DataOutputStream output, KeyStore store) throws GeneralSecurityException, IOException {
            output.writeBoolean(store != null);
            if (store == null) {
                return;
            }

            TreeSet<String> aliases = new TreeSet<>();
            Enumeration<String> names = store.aliases();
            while (names.hasMoreElements()) {
                aliases.add(names.nextElement());
            }

            output.writeInt(aliases.size());
            for (String alias : aliases) {
                output.writeUTF(alias);
                boolean keyEntry = store.isKeyEntry(alias);
                output.writeBoolean(keyEntry);
                writeCertificates(output, store.getCertificateChain(alias));
                if (!keyEntry) {
                    Certificate certificate = store.getCertificate(alias);
                    writeCertificates(output, certificate == null ? null : new Certificate[] { certificate });
                }
            }
        }

        private static void fingerprintFactory(DataOutputStream output, KeyManagerFactory factory) throws GeneralSecurityException, IOException {
            output.writeBoolean(true);
            X509KeyManager x509 = QuicTlsCredentials.x509Manager(factory);
            for (String type : new String[] { "RSA", "EC" }) {
                TreeSet<String> aliases = new TreeSet<>();
                String[] client = x509.getClientAliases(type, null);
                String[] server = x509.getServerAliases(type, null);
                if (client != null) {
                    aliases.addAll(Arrays.asList(client));
                }

                if (server != null) {
                    aliases.addAll(Arrays.asList(server));
                }

                output.writeInt(aliases.size());
                for (String alias : aliases) {
                    output.writeUTF(alias);
                    writeCertificates(output, x509.getCertificateChain(alias));
                }
            }
        }

        private static void writeCertificates(DataOutputStream output, java.security.cert.Certificate[] certificates) throws GeneralSecurityException, IOException {
            output.writeInt(certificates == null ? -1 : certificates.length);
            if (certificates != null) {
                for (java.security.cert.Certificate certificate : certificates) {
                    byte[] encoded = certificate.getEncoded();
                    output.writeInt(encoded.length);
                    output.write(encoded);
                }
            }
        }

        private static void fingerprintResource(DataOutputStream output, String resource) throws IOException {
            output.writeBoolean(resource != null);
            if (resource == null) {
                return;
            }

            byte[] buffer = new byte[8192];
            try (InputStream input = ResourcesUtils.getResourceAsStream(resource)) {
                int count;
                long total = 0;
                while ((count = input.read(buffer)) != -1) {
                    total += count;
                    if (total > 16L * 1024 * 1024) {
                        throw new IOException("Credential resource exceeds fingerprint limit");
                    }
                    output.write(buffer, 0, count);
                }
                output.writeLong(total);
            } finally {
                Arrays.fill(buffer, (byte) 0);
            }
        }

        private static byte[] hashPassword(String password) {
            if (password == null) {
                return null;
            }

            try {
                MessageDigest digest = MessageDigest.getInstance("SHA-256");
                byte[] bytes = password.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                try {
                    return digest.digest(bytes);
                } finally {
                    Arrays.fill(bytes, (byte) 0);
                }
            } catch (java.security.NoSuchAlgorithmException impossible) {
                throw new IllegalStateException("SHA-256 is unavailable", impossible);
            }
        }
    }

    static final class Session implements AutoCloseable {
        private final int                version;
        private final Object             generation;
        private final ConfigStamp        credentials;
        private final byte[]             ticket;
        private final byte[]             psk;
        private final long               issuedAtNanos;
        private final long               lifetimeNanos;
        private final long               ageAdd;
        final         SslCertConfig      sslConfig;
        final         String             peerHost;
        private final String             sniHost;
        final         int                peerPort;
        final         String             alpn;
        private final X509Certificate[]  peerChain;
        private final X509Certificate[]  localChain;
        private final String[]           keyTypes;
        private final X500Principal[]    issuers;
        final         Map<Integer, Long> earlyDataParameters;
        private final Optional<byte[]>   ticketSnapshot;
        final         QuicCipher         cipher;
        private       boolean            closed;

        private Session(int version, Object generation, ConfigStamp credentials, byte[] ticket, byte[] psk, long issuedAtNanos, long lifetimeSeconds, long ageAdd, SslCertConfig sslConfig, String peerHost, String sniHost, int peerPort, String alpn, X509Certificate[] peerChain, X509Certificate[] localChain, String[] keyTypes, X500Principal[] issuers, Map<Integer, Long> earlyDataParameters, Optional<byte[]> ticketSnapshot, QuicCipher cipher) {
            this.version = version;
            this.generation = generation;
            this.credentials = credentials;
            this.ticket = ticket.clone();
            this.psk = psk.clone();
            this.issuedAtNanos = issuedAtNanos;
            this.lifetimeNanos = TimeUnit.SECONDS.toNanos(lifetimeSeconds);
            this.ageAdd = ageAdd;
            this.sslConfig = sslConfig;
            this.peerHost = peerHost;
            this.sniHost = sniHost;
            this.peerPort = peerPort;
            this.alpn = alpn;
            this.peerChain = peerChain == null ? new X509Certificate[0] : peerChain.clone();
            this.localChain = localChain == null ? new X509Certificate[0] : localChain.clone();
            this.keyTypes = keyTypes == null ? null : keyTypes.clone();
            this.issuers = issuers == null ? null : issuers.clone();
            this.earlyDataParameters = earlyDataParameters;
            this.ticketSnapshot = ticketSnapshot;
            this.cipher = cipher;
        }

        Optional<byte[]> ticketSnapshot() {
            return this.ticketSnapshot.map(byte[]::clone);
        }

        synchronized byte[] ticket() {
            checkOpen();
            return this.ticket.clone();
        }

        synchronized boolean matchesPsk(byte[] expected) {
            return !this.closed && java.security.MessageDigest.isEqual(this.psk, expected);
        }

        synchronized boolean isPskErased() {
            if (!this.closed) {
                return false;
            }
            for (byte value : this.psk) {
                if (value != 0) {
                    return false;
                }
            }
            return true;
        }

        synchronized byte[] psk() {
            checkOpen();
            return this.psk.clone();
        }

        boolean credentialsUnchanged() {
            return this.credentials.matches(this.sslConfig);
        }

        X509Certificate[] peerChain() {
            return this.peerChain.clone();
        }

        X509Certificate[] localChain() {
            return this.localChain.clone();
        }

        String[] clientKeyTypes() {
            return this.keyTypes == null ? null : this.keyTypes.clone();
        }

        X500Principal[] clientAuthorities() {
            return this.issuers == null ? null : this.issuers.clone();
        }

        long obfuscatedAge(long nowNanos) {
            long elapsed = nowNanos - this.issuedAtNanos;
            long millis = elapsed <= 0 ? 0 : TimeUnit.NANOSECONDS.toMillis(elapsed);
            return (millis + this.ageAdd) & 0xffffffffL;
        }

        // RFC 8446 sections 4.2.10 and 8.3. Subtract age_add in the wire's
        // unsigned 32-bit domain before comparing the two elapsed durations.
        boolean freshForEarlyData(long obfuscatedAge, long nowNanos) {
            if (expired(nowNanos)) {
                return false;
            }
            long reportedMillis = (obfuscatedAge - this.ageAdd) & 0xffffffffL;
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(nowNanos - this.issuedAtNanos);
            return Math.abs(reportedMillis - elapsedMillis) <= 10_000;
        }

        boolean expired(long nowNanos) {
            long elapsed = nowNanos - this.issuedAtNanos;
            return elapsed < 0 || elapsed >= this.lifetimeNanos;
        }

        private synchronized Session copy() {
            checkOpen();
            return new Session(this.version, this.generation, this.credentials, this.ticket, this.psk, this.issuedAtNanos, TimeUnit.NANOSECONDS.toSeconds(this.lifetimeNanos), this.ageAdd, this.sslConfig, this.peerHost, this.sniHost, this.peerPort, this.alpn, this.peerChain, this.localChain, this.keyTypes, this.issuers, this.earlyDataParameters, this.ticketSnapshot, this.cipher);
        }

        private void checkOpen() {
            if (this.closed) {
                throw new IllegalStateException("Resumption session is closed");
            }
        }

        @Override
        public synchronized void close() {
            Arrays.fill(this.psk, (byte) 0);
            this.closed = true;
        }
    }
}
