/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Predicate;
import javax.crypto.Cipher;
import javax.crypto.spec.SecretKeySpec;

/** A listener-local permutation of the issuance counter (RFC 9000 §§5.1, 10.3.2). */
final class QuicConnectionIdIssuer {
    private final byte[]                key        = new byte[16];
    private final byte[]                next;
    private final int                   length;
    private       long                  generation = 1;
    // A live route can outlast its turn in the permutation. Keep its old token until reissuance.
    private final Map<ByteBuffer, Long> deferred   = new HashMap<>();
    private final SecureRandom          random;
    private       boolean               exhausted;
    private       boolean               closed;

    QuicConnectionIdIssuer(int length, SecureRandom random) {
        this(length, random, null);
    }

    QuicConnectionIdIssuer(int length, SecureRandom random, byte[] initialCounter) {
        int counterLength = Math.min(length, 16);
        if (initialCounter != null && initialCounter.length != counterLength) {
            throw new IllegalArgumentException("Wrong QUIC connection ID counter size");
        }
        this.length = length;
        this.next = initialCounter == null ? new byte[counterLength] : initialCounter.clone();
        this.random = random;
        random.nextBytes(this.key);
    }

    synchronized byte[] issue(Predicate<byte[]> occupied) {
        if (this.closed) {
            throw new IllegalStateException("QUIC connection ID issuer closed");
        }
        var waiting = this.deferred.keySet().iterator();
        while (waiting.hasNext()) {
            byte[] cid = waiting.next().array();
            if (!occupied.test(cid)) {
                waiting.remove();
                return cid;
            }
        }
        for (int attempt = 0; attempt < 32; attempt++) {
            if (this.exhausted) {
                if (this.length >= 16 || this.generation == Long.MAX_VALUE) {
                    throw new IllegalStateException("QUIC connection ID space unavailable");
                }
                this.generation++;
                this.exhausted = false;
            }
            byte[] block = transform(Cipher.ENCRYPT_MODE, this.next);
            byte[] cid = block;
            if (this.length > block.length) {
                cid = new byte[this.length];
                this.random.nextBytes(cid);
                System.arraycopy(block, 0, cid, 0, block.length);
            }
            increment();
            if (!occupied.test(cid)) {
                return cid;
            }
            if (this.length < 16) {
                this.deferred.putIfAbsent(ByteBuffer.wrap(cid), this.generation - 1);
            }
        }
        return null;
    }

    synchronized byte[] advanceToLastCounter() {
        if (this.closed) {
            throw new IllegalStateException("QUIC connection ID issuer closed");
        }
        Arrays.fill(this.next, (byte) 0xff);
        return transform(Cipher.ENCRYPT_MODE, this.next);
    }

    private void increment() {
        for (int i = this.next.length - 1; i >= 0; i--) {
            if (++this.next[i] != 0) {
                return;
            }
        }
        this.exhausted = true;
    }

    synchronized long tokenGeneration(byte[] cid) {
        if (this.closed) {
            throw new IllegalStateException("QUIC connection ID issuer closed");
        }
        Long pending = this.deferred.isEmpty() ? null : this.deferred.get(ByteBuffer.wrap(cid));
        if (pending != null) {
            return pending;
        }
        boolean issued = this.exhausted || Arrays.compareUnsigned(transform(Cipher.DECRYPT_MODE, cid), this.next) < 0;
        return issued ? this.generation : this.generation - 1;
    }

    private byte[] transform(int mode, byte[] block) {
        try {
            Cipher aes = Cipher.getInstance("AES/ECB/NoPadding");
            SecretKeySpec secret = new SecretKeySpec(this.key, "AES");
            if (this.length >= 16) {
                aes.init(mode, secret);
                return aes.doFinal(block, 0, 16);
            }
            aes.init(Cipher.ENCRYPT_MODE, secret);
            return ff1(aes, mode == Cipher.ENCRYPT_MODE, block);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("QUIC connection ID permutation unavailable", e);
        }
    }

    // NIST SP 800-38G FF1, radix 256 and empty tweak. For lengths 3..15, P and Q
    // occupy one AES block each and the round mask needs at most 12 bytes of R.
    private static byte[] ff1(Cipher aes, boolean encrypt, byte[] input) throws GeneralSecurityException {
        int u = input.length / 2;
        int v = input.length - u;
        int d = 4 * ((v + 3) / 4) + 4;
        byte[] p = { 1, 2, 1, 0, 1, 0, 10, (byte) u, 0, 0, 0, (byte) input.length, 0, 0, 0, 0 };
        byte[] encryptedP = aes.doFinal(p);
        byte[] left = Arrays.copyOf(input, u);
        byte[] right = Arrays.copyOfRange(input, u, input.length);
        byte[] q = new byte[16];
        byte[] mask = new byte[16];
        for (int step = 0; step < 10; step++) {
            int round = encrypt ? step : 9 - step;
            byte[] digits = encrypt ? right : left;
            byte[] target = encrypt ? left : right;
            System.arraycopy(encryptedP, 0, q, 0, q.length);
            q[15 - v] ^= (byte) round;
            for (int i = 0; i < digits.length; i++) {
                q[16 - digits.length + i] ^= digits[i];
            }
            aes.doFinal(q, 0, q.length, mask, 0);
            int carry = 0;
            for (int i = target.length - 1; i >= 0; i--) {
                int digit = mask[d - target.length + i] & 0xff;
                int sum = (target[i] & 0xff) + (encrypt ? digit : -digit) + carry;
                target[i] = (byte) sum;
                carry = sum >> 8;
            }
            byte[] swap = left;
            left = right;
            right = swap;
        }
        byte[] result = Arrays.copyOf(left, input.length);
        System.arraycopy(right, 0, result, u, v);
        return result;
    }

    synchronized void close() {
        this.closed = true;
        this.deferred.clear();
        Arrays.fill(this.next, (byte) 0);
        Arrays.fill(this.key, (byte) 0);
    }
}
