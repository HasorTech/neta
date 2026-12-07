/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import net.hasor.neta.codec.ssl.SslCertConfig;

/** Client-side cache of authenticated NEW_TOKEN frames (RFC 9000 §8.1.3). */
final class QuicAddressTokenCache {
    static final         QuicAddressTokenCache CLIENT           = new QuicAddressTokenCache(System::nanoTime);
    private static final int                   CAPACITY         = 256;
    private static final int                   MAX_TOKEN_LENGTH = 512;
    private static final long                  RETENTION        = TimeUnit.MINUTES.toNanos(10);
    private final        LongSupplier          clock;
    private final        Map<TokenKey, Entry>  tokens           = new LinkedHashMap<>();

    QuicAddressTokenCache(LongSupplier clock) {
        this.clock = clock;
    }

    synchronized void remember(SslCertConfig config, String sni, InetSocketAddress server, int version, byte[] frame, int offset, int length) {
        if (length <= 0 || length > MAX_TOKEN_LENGTH) {
            return;
        }
        long now = this.clock.getAsLong();
        removeExpired(now);
        TokenKey key = new TokenKey(config, sni, server, version, ByteBuffer.wrap(Arrays.copyOfRange(frame, offset, offset + length)));
        if (this.tokens.containsKey(key)) {
            return;
        }
        if (this.tokens.size() == CAPACITY) {
            this.tokens.remove(this.tokens.keySet().iterator().next());
        }
        this.tokens.put(key, new Entry(now));
    }

    synchronized byte[] take(SslCertConfig config, String sni, InetSocketAddress server, int version) {
        removeExpired(this.clock.getAsLong());
        Map.Entry<TokenKey, Entry> newest = null;
        for (var entry : this.tokens.entrySet()) {
            if (!entry.getValue().used && entry.getKey().matches(config, sni, server, version)) {
                newest = entry;
            }
        }
        if (newest == null) {
            return new byte[0];
        }

        // Retain the used entry until it expires so retransmitted frames cannot restore it.
        newest.getValue().used = true;
        return newest.getKey().token.array().clone();
    }

    private void removeExpired(long now) {
        this.tokens.values().removeIf(entry -> now - entry.receivedAt >= RETENTION);
    }

    private static final class Entry {
        final long receivedAt;
        boolean used;

        Entry(long receivedAt) {
            this.receivedAt = receivedAt;
        }
    }

    private static final class TokenKey {
        final SslCertConfig     config;
        final String            sni;
        final InetSocketAddress server;
        final String            serverName;
        final int               version;
        final ByteBuffer        token;

        TokenKey(SslCertConfig config, String sni, InetSocketAddress server, int version, ByteBuffer token) {
            this.config = config;
            this.sni = sni;
            this.server = server;
            this.serverName = server.getHostString();
            this.version = version;
            this.token = token;
        }

        boolean matches(SslCertConfig config, String sni, InetSocketAddress server, int version) {
            return this.config == config && this.version == version && Objects.equals(this.sni, sni) && this.server.equals(server) && this.serverName.equals(server.getHostString());
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof TokenKey key && matches(key.config, key.sni, key.server, key.version) && this.token.equals(key.token);
        }

        @Override
        public int hashCode() {
            return Objects.hash(System.identityHashCode(this.config), this.sni, this.server, this.serverName, this.version, this.token);
        }
    }
}
