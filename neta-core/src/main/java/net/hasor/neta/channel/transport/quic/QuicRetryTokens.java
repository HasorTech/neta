/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/** Listener-local authenticated address tokens with distinct Retry and NEW_TOKEN formats. */
final class QuicRetryTokens {
    private static final byte         TYPE             = 0x52;
    private static final byte         ADDRESS_TYPE     = 0x4e;
    private static final long         ADDRESS_LIFETIME = TimeUnit.MINUTES.toNanos(10);
    private static final byte         FORMAT           = 1;
    private static final long         LIFETIME         = TimeUnit.SECONDS.toNanos(60);
    private final        SecureRandom random           = new SecureRandom();
    private final        byte[]       key              = new byte[16];
    private final        LongSupplier clock;
    private              boolean      closed;

    QuicRetryTokens() {
        this(System::nanoTime);
    }

    QuicRetryTokens(LongSupplier clock) {
        this.clock = clock;
        try {
            this.random.nextBytes(this.key);
        } catch (RuntimeException | Error failure) {
            Arrays.fill(this.key, (byte) 0);
            throw failure;
        }
    }

    private static boolean isRetryToken(byte[] token) {
        return token != null && token.length >= 2 && token[0] == TYPE && token[1] == FORMAT;
    }

    synchronized byte[] issue(SocketAddress address, int version, byte[] originalCid, byte[] retryCid, byte[] clientCid) throws GeneralSecurityException {
        checkOpen();
        checkCid(originalCid);
        byte[] binding = binding(address, version, retryCid, clientCid);
        byte[] body = ByteBuffer.allocate(9 + originalCid.length + binding.length).putLong(this.clock.getAsLong()).put((byte) originalCid.length).put(originalCid).put(binding).array();
        return seal(TYPE, body);
    }

    synchronized Validation validate(byte[] token, SocketAddress address, int version, byte[] retryCid, byte[] clientCid) throws GeneralSecurityException {
        checkOpen();
        if (!isRetryToken(token) || token.length < 54 || token.length > 126) {
            return Validation.UNKNOWN;
        }
        try {
            byte[] nonce = new byte[12];
            System.arraycopy(token, 2, nonce, 0, 12);
            Cipher cipher = cipher(Cipher.DECRYPT_MODE, nonce);
            // Authenticate the issuer before deciding whether address/CID/age makes its token invalid.
            cipher.updateAAD(new byte[] { TYPE, FORMAT });
            ByteBuffer body = ByteBuffer.wrap(cipher.doFinal(token, 14, token.length - 14));

            long age = this.clock.getAsLong() - body.getLong();
            int length = body.get() & 0xff;
            boolean expired = age < 0 || age > LIFETIME;
            if (expired || length > body.remaining() || length > 20) {
                return Validation.INVALID;
            }

            byte[] original = new byte[length];
            body.get(original);
            byte[] actualBinding = new byte[body.remaining()];
            body.get(actualBinding);
            if (!Arrays.equals(actualBinding, binding(address, version, retryCid, clientCid))) {
                return Validation.INVALID;
            }

            return new Validation(true, original);
        } catch (AEADBadTagException invalid) {
            return Validation.UNKNOWN;
        }
    }

    static boolean isAddressToken(byte[] token) {
        return token.length >= 2 && token[0] == ADDRESS_TYPE && token[1] == FORMAT;
    }

    synchronized byte[] issueAddressToken(SocketAddress address, int version) throws GeneralSecurityException {
        checkOpen();
        byte[] ip = ipAddress(address);
        byte[] body = ByteBuffer.allocate(12 + ip.length).putLong(this.clock.getAsLong()).putInt(version).put(ip).array();
        return seal(ADDRESS_TYPE, body);
    }

    private byte[] seal(byte type, byte[] body) throws GeneralSecurityException {
        byte[] nonce = new byte[12];
        this.random.nextBytes(nonce);
        Cipher cipher = cipher(Cipher.ENCRYPT_MODE, nonce);
        cipher.updateAAD(new byte[] { type, FORMAT });
        byte[] encrypted = cipher.doFinal(body);
        return ByteBuffer.allocate(14 + encrypted.length).put(type).put(FORMAT).put(nonce).put(encrypted).array();
    }

    synchronized boolean validatesAddressToken(byte[] token, SocketAddress address, int version) throws GeneralSecurityException {
        checkOpen();
        byte[] ip = ipAddress(address);
        if (!isAddressToken(token) || token.length != 42 + ip.length) {
            return false;
        }
        try {
            Cipher cipher = cipher(Cipher.DECRYPT_MODE, Arrays.copyOfRange(token, 2, 14));
            cipher.updateAAD(new byte[] { ADDRESS_TYPE, FORMAT });
            ByteBuffer body = ByteBuffer.wrap(cipher.doFinal(token, 14, token.length - 14));
            long age = this.clock.getAsLong() - body.getLong();
            return age >= 0 && age < ADDRESS_LIFETIME && body.getInt() == version && body.equals(ByteBuffer.wrap(ip));
        } catch (AEADBadTagException invalid) {
            return false;
        }
    }

    private Cipher cipher(int mode, byte[] nonce) throws GeneralSecurityException {
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(mode, new SecretKeySpec(this.key, "AES"), new GCMParameterSpec(128, nonce));
        return cipher;
    }

    synchronized boolean isKeyErased() {
        return Arrays.equals(this.key, new byte[this.key.length]);
    }

    synchronized void close() {
        if (!this.closed) {
            this.closed = true;
            Arrays.fill(this.key, (byte) 0);
        }
    }

    private void checkOpen() {
        if (this.closed) {
            throw new IllegalStateException("QUIC Retry token key is closed");
        }
    }

    private static byte[] binding(SocketAddress address, int version, byte[] retryCid, byte[] clientCid) {
        checkCid(retryCid);
        checkCid(clientCid);
        byte[] ip = ipAddress(address);
        int port = ((InetSocketAddress) address).getPort();
        return ByteBuffer.allocate(11 + ip.length + retryCid.length + clientCid.length).put(TYPE).put(FORMAT).putInt(version).put((byte) ip.length).put(ip).putShort((short) port).put((byte) retryCid.length).put(retryCid).put((byte) clientCid.length).put(clientCid).array();
    }

    private static byte[] ipAddress(SocketAddress address) {
        if (!(address instanceof InetSocketAddress inet) || inet.isUnresolved()) {
            throw new IllegalArgumentException("Resolved UDP address required");
        }
        return inet.getAddress().getAddress();
    }

    private static void checkCid(byte[] cid) {
        if (cid == null || cid.length > 20) {
            throw new IllegalArgumentException("Invalid connection ID");
        }
    }

    static final class Validation {
        private static final Validation UNKNOWN = new Validation(false, null);
        private static final Validation INVALID = new Validation(true, null);
        final                boolean    recognized;
        final                byte[]     originalCid;

        private Validation(boolean recognized, byte[] originalCid) {
            this.recognized = recognized;
            this.originalCid = originalCid;
        }
    }
}
