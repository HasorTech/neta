/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Map;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/** Listener-local index of tokens for peer CIDs actually used at each address (RFC 9000 §10.3.1). */
final class QuicResetRoutes<T> {
    private final Map<SocketAddress, Map<ByteBuffer, Map<T, Integer>>> addresses = new HashMap<>();
    private       Mac                                                  mac;

    QuicResetRoutes() {
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        try {
            this.mac = Mac.getInstance("HmacSHA256");
            this.mac.init(new SecretKeySpec(key, "HmacSHA256"));
        } catch (GeneralSecurityException failure) {
            throw new IllegalStateException("Unable to initialize QUIC reset token lookup", failure);
        } finally {
            Arrays.fill(key, (byte) 0);
        }
    }

    synchronized boolean isClosed() {
        return this.mac == null;
    }

    synchronized void close() {
        this.addresses.clear();
        this.mac = null;
    }

    synchronized void register(SocketAddress address, byte[] token, T owner) {
        if (this.mac == null) {
            return;
        }
        Map<ByteBuffer, Map<T, Integer>> tokens = this.addresses.computeIfAbsent(address, ignored -> new HashMap<>());
        Map<T, Integer> owners = tokens.computeIfAbsent(digest(token, 0), ignored -> new IdentityHashMap<>(1));
        owners.merge(owner, 1, Integer::sum);
    }

    synchronized void remove(SocketAddress address, byte[] token, T owner) {
        if (this.mac == null) {
            return;
        }
        Map<ByteBuffer, Map<T, Integer>> tokens = this.addresses.get(address);
        if (tokens == null) {
            return;
        }
        ByteBuffer key = digest(token, 0);
        Map<T, Integer> owners = tokens.get(key);
        if (owners == null) {
            return;
        }
        owners.computeIfPresent(owner, (ignored, count) -> count == 1 ? null : count - 1);
        if (owners.isEmpty()) {
            tokens.remove(key);
        }
        if (tokens.isEmpty()) {
            this.addresses.remove(address);
        }
    }

    synchronized T lookup(SocketAddress address, byte[] datagram) {
        Map<ByteBuffer, Map<T, Integer>> tokens = this.addresses.get(address);
        if (tokens == null || datagram.length < 21) {
            return null;
        }
        Map<T, Integer> owners = tokens.get(digest(datagram, datagram.length - 16));
        // Multiple live connections claiming the same token at one address cannot be distinguished.
        return owners != null && owners.size() == 1 ? owners.keySet().iterator().next() : null;
    }

    private ByteBuffer digest(byte[] bytes, int offset) {
        this.mac.update(bytes, offset, 16);
        return ByteBuffer.wrap(this.mac.doFinal());
    }
}
