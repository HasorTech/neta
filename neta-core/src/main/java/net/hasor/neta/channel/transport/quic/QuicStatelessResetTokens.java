/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.function.Predicate;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/** Owns the listener's CID issuance namespace, reset key and per-CID token generations. */
final class QuicStatelessResetTokens {
    private final byte[]                 resetTokenKey = new byte[32];
    private final byte[][]               shortCidTokens;
    private final QuicConnectionIdIssuer cidIssuer;
    private final int                    cidLength;
    private final SecureRandom           random;
    private       boolean                resetTokenKeyClosed;

    QuicStatelessResetTokens(boolean encrypted, int cidLength, SecureRandom random) {
        this.cidLength = cidLength;
        this.random = random;
        this.shortCidTokens = encrypted && (cidLength == 1 || cidLength == 2) ? new byte[1 << (8 * cidLength)][] : null;
        this.cidIssuer = encrypted && cidLength >= 3 ? new QuicConnectionIdIssuer(cidLength, random) : null;
        random.nextBytes(this.resetTokenKey);
    }

    byte[] allocateCid(byte[] candidate, Predicate<byte[]> occupied) {
        return this.cidIssuer == null ? candidate : this.cidIssuer.issue(occupied);
    }

    byte[] advanceToLastConnectionId() {
        return this.cidIssuer.advanceToLastCounter();
    }

    boolean isClosed() {
        synchronized (this.resetTokenKey) {
            return this.resetTokenKeyClosed;
        }
    }

    boolean isKeyErased() {
        synchronized (this.resetTokenKey) {
            return Arrays.equals(this.resetTokenKey, new byte[this.resetTokenKey.length]);
        }
    }

    private int shortCidIndex(byte[] cid) {
        if (this.shortCidTokens == null || cid.length != this.cidLength) {
            return -1;
        } else {
            return cid.length == 1 ? cid[0] & 0xff : (cid[0] & 0xff) << 8 | (cid[1] & 0xff);
        }
    }

    boolean renewShortCid(byte[] cid) {
        int index = shortCidIndex(cid);
        if (index < 0) {
            return true;
        }

        synchronized (this.resetTokenKey) {
            if (this.resetTokenKeyClosed) {
                return false;
            }

            byte[] token = this.shortCidTokens[index];
            if (token == null) {
                token = new byte[16];
                this.shortCidTokens[index] = token;
            }

            this.random.nextBytes(token);
            return true;
        }
    }

    /**
     * Returns the current 16-byte Stateless Reset Token for this CID (RFC 9000 §10.3.2).
     */
    byte[] compute(byte[] cid) {
        synchronized (this.resetTokenKey) {
            if (this.resetTokenKeyClosed) {
                throw new ClosedException();
            }

            int index = shortCidIndex(cid);
            if (index >= 0 && this.shortCidTokens[index] != null) {
                return this.shortCidTokens[index].clone();
            }

            try {
                Mac mac = Mac.getInstance("HmacSHA256");
                mac.init(new SecretKeySpec(this.resetTokenKey, "HmacSHA256"));
                if (this.cidIssuer != null && cid.length == this.cidLength) {
                    // A response for a not-yet-issued prefix cannot disclose its future token.
                    long generation = this.cidIssuer.tokenGeneration(cid);
                    byte[] epochKey = mac.doFinal(ByteBuffer.allocate(Long.BYTES).putLong(generation).array());
                    try {
                        mac.init(new SecretKeySpec(epochKey, "HmacSHA256"));
                    } finally {
                        Arrays.fill(epochKey, (byte) 0);
                    }
                }

                byte[] hmac = mac.doFinal(cid);
                try {
                    return Arrays.copyOf(hmac, 16);
                } finally {
                    Arrays.fill(hmac, (byte) 0);
                }
            } catch (GeneralSecurityException e) {
                throw new IllegalStateException("Unable to derive a QUIC stateless reset token", e);
            }
        }
    }

    void close() {
        synchronized (this.resetTokenKey) {
            this.resetTokenKeyClosed = true;
            if (this.cidIssuer != null) {
                this.cidIssuer.close();
            }

            if (this.shortCidTokens != null) {
                for (byte[] token : this.shortCidTokens) {
                    if (token != null) {
                        Arrays.fill(token, (byte) 0);
                    }
                }
                Arrays.fill(this.shortCidTokens, null);
            }
            Arrays.fill(this.resetTokenKey, (byte) 0);
        }
    }

    static final class ClosedException extends IllegalStateException {
        private ClosedException() {
            super("QUIC stateless reset key is closed");
        }
    }
}
