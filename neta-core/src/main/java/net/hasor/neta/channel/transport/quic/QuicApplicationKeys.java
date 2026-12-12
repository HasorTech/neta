/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import net.hasor.cobble.ArrayUtils;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;
import net.hasor.neta.channel.transport.quic.frame.codec.QuicAckFrames;

/** Connection-owned application protection state; guarded by the handshake monitor. */
final class QuicApplicationKeys {
    static final  long                                                    CONFIDENTIALITY_LIMIT = 1L << 23;
    static final  long                                                    INTEGRITY_LIMIT       = 1L << 52;
    private final QuicVersion                                             version;
    private final LongSupplier                                            clock;
    private final QuicAeadUsage                                           usage;
    private final byte[]                                                  readHp;
    private final byte[]                                                  writeHp;
    private final Material                                                dummy;
    private       net.hasor.neta.channel.transport.quic.crypto.QuicCipher cipher                = net.hasor.neta.channel.transport.quic.crypto.QuicCipher.TLS_AES_128_GCM_SHA256;
    private       Material                                                read;
    private       Material                                                next;
    private       Material                                                previous;
    private       Material                                                write;
    private       long                                                    readGeneration;
    private       long                                                    writeGeneration;
    private       long                                                    firstRead             = Long.MAX_VALUE;
    private       long                                                    largestRead           = -1;
    private       long                                                    previousLargest       = -1;
    private       long                                                    firstWrite            = Long.MAX_VALUE;
    private       long                                                    oldKeysSince;
    private       long                                                    oldKeysLifetime;
    private       long                                                    writeAcknowledgedAt;
    private       long                                                    encrypted;
    private       boolean                                                 writeAcknowledged;
    private       boolean                                                 readAcknowledged;
    private       boolean                                                 confirmed;
    private       boolean                                                 destroyed;

    QuicApplicationKeys(QuicVersion version, byte[] readSecret, byte[] writeSecret, LongSupplier clock, QuicAeadUsage usage) throws Exception {
        this(version, readSecret, writeSecret, clock, usage, net.hasor.neta.channel.transport.quic.crypto.QuicCipher.TLS_AES_128_GCM_SHA256);
    }

    QuicApplicationKeys(QuicVersion version, byte[] readSecret, byte[] writeSecret, LongSupplier clock, QuicAeadUsage usage, net.hasor.neta.channel.transport.quic.crypto.QuicCipher cipher) throws Exception {
        this.version = version;
        this.cipher = cipher;
        this.clock = clock;
        this.usage = usage;
        Material newRead = null;
        Material newNext = null;
        Material newWrite = null;
        Material newDummy = null;
        byte[] newReadHp = null;
        byte[] newWriteHp = null;
        byte[] random = null;
        boolean installed = false;
        try {
            newRead = material(readSecret);
            newNext = advance(newRead);
            newWrite = material(writeSecret);
            newReadHp = QuicCrypto.tlsExpandLabel(readSecret, version.getKeyLabelPrefix() + " hp", new byte[0], this.cipher.hpLength);
            newWriteHp = QuicCrypto.tlsExpandLabel(writeSecret, version.getKeyLabelPrefix() + " hp", new byte[0], this.cipher.hpLength);

            random = new byte[32];
            new SecureRandom().nextBytes(random);
            newDummy = material(random);

            this.read = newRead;
            this.next = newNext;
            this.write = newWrite;
            this.readHp = newReadHp;
            this.writeHp = newWriteHp;
            this.dummy = newDummy;
            installed = true;
        } finally {
            if (random != null) {
                Arrays.fill(random, (byte) 0);
            }
            if (!installed) {
                destroy(newRead);
                destroy(newNext);
                destroy(newWrite);
                destroy(newDummy);
                erase(newReadHp);
                erase(newWriteHp);
            }
        }
    }

    void confirmHandshake() {
        this.confirmed = true;
    }

    private Material material(byte[] secret) throws Exception {
        String label = this.version.getKeyLabelPrefix();
        byte[] ownedSecret = null;
        byte[] key = null;
        byte[] iv = null;
        boolean installed = false;
        try {
            ownedSecret = secret.clone();
            key = QuicCrypto.tlsExpandLabel(secret, label + " key", new byte[0], this.cipher.keyLength);
            iv = QuicCrypto.tlsExpandLabel(secret, label + " iv", new byte[0], this.cipher.ivLength);
            Material result = new Material(ownedSecret, key, iv);
            installed = true;
            return result;
        } finally {
            if (!installed) {
                erase(ownedSecret);
                erase(key);
                erase(iv);
            }
        }
    }

    private static void destroy(Material material) {
        if (material != null) {
            material.destroy();
        }
    }

    private static void erase(byte[] bytes) {
        if (bytes != null) {
            Arrays.fill(bytes, (byte) 0);
        }
    }

    private Material advance(Material current) throws Exception {
        byte[] secret = QuicCrypto.tlsExpandLabel(current.secret, this.version.getKeyLabelPrefix() + " ku", new byte[0], 32);
        try {
            return material(secret);
        } finally {
            Arrays.fill(secret, (byte) 0);
        }
    }

    private static long retention(long ptoMillis) {
        return TimeUnit.MILLISECONDS.toNanos(Math.min(Long.MAX_VALUE / 3_000_000, Math.max(1, ptoMillis))) * 3;
    }

    private void expire() {
        if (this.previous != null && this.clock.getAsLong() - this.oldKeysSince >= this.oldKeysLifetime) {
            this.previous.destroy();
            this.previous = null;
        }
    }

    long expiryDelayMillis() {
        expire();
        return this.previous == null ? Long.MAX_VALUE : Math.max(1, TimeUnit.NANOSECONDS.toMillis(this.oldKeysLifetime - (this.clock.getAsLong() - this.oldKeysSince)));
    }

    private void checkActive() throws QuicException {
        this.usage.check();
        if (this.destroyed) {
            throw new QuicException(QuicErrorCode.AEAD_LIMIT_REACHED, "Packet protection is no longer usable");
        }
    }

    void reserveLastEncryptionForClose() {
        this.encrypted = Math.max(this.encrypted, CONFIDENTIALITY_LIMIT - 1);
    }

    long getReadGeneration() {
        return this.readGeneration;
    }

    long getWriteGeneration() {
        return this.writeGeneration;
    }

    boolean requestUpdate(long ptoMillis) throws Exception {
        checkActive();
        if (!this.confirmed || !this.writeAcknowledged || this.writeGeneration != this.readGeneration) {
            return false;
        }
        if (this.writeGeneration != 0 && this.clock.getAsLong() - this.writeAcknowledgedAt < retention(ptoMillis)) {
            return false;
        }

        advanceWrite();
        return true;
    }

    private void advanceWrite() throws Exception {
        Material updated = advance(this.write);
        this.write.destroy();
        this.write = updated;
        this.writeGeneration++;
        this.encrypted = 0;
        this.firstWrite = Long.MAX_VALUE;
        this.writeAcknowledged = false;
    }

    byte[] encrypt(byte[] cid, long pn, byte[] payload, long ptoMillis) throws Exception {
        return encrypt(cid, pn, QuicPacket.packetNumberLength(pn), payload, ptoMillis);
    }

    byte[] encrypt(byte[] cid, long pn, int pnLength, byte[] payload, long ptoMillis) throws Exception {
        checkActive();
        expire();
        boolean close = payload.length > 0 && QuicFrameType.isConnectionClose(payload[0]);
        if (this.encrypted >= CONFIDENTIALITY_LIMIT - 1 && !close && !requestUpdate(ptoMillis)) {
            throw new QuicException(QuicErrorCode.AEAD_LIMIT_REACHED, "Application encryption limit reached before update confirmation");
        }
        if (this.encrypted >= CONFIDENTIALITY_LIMIT) {
            throw new QuicException(QuicErrorCode.AEAD_LIMIT_REACHED, "Application encryption limit exhausted");
        }

        byte[] result = QuicPacket.buildShortHeaderPacket(cid, pn, pnLength, payload, this.write.key, this.write.iv, this.writeHp, this.cipher, (int) (this.writeGeneration & 1));
        this.encrypted++;
        return result;
    }

    void sent(long pn, byte[] ackFrame) {
        this.firstWrite = Math.min(this.firstWrite, pn);
        if (!this.readAcknowledged && ArrayUtils.isNotEmpty(ackFrame) && ackFrame[0] == QuicFrameType.ACK) {
            List<long[]> ranges = QuicAckFrames.decodeRanges(ackFrame, 1);
            for (long[] range : ranges) {
                if (range[0] <= this.largestRead && range[1] >= this.firstRead) {
                    this.readAcknowledged = true;
                    break;
                }
            }
        }
    }

    boolean acknowledged(long largestNewlyAcknowledged) {
        if (!this.writeAcknowledged && largestNewlyAcknowledged >= this.firstWrite) {
            this.writeAcknowledged = true;
            this.writeAcknowledgedAt = this.clock.getAsLong();
            return true;
        }
        return false;
    }

    QuicPacket.ParsedPacket decrypt(byte[] wire, int offset, int length, int cidLength, long largestPn, long ptoMillis) throws Exception {
        checkActive();
        expire();
        QuicPacket.ParsedPacket packet = QuicPacket.unprotectShortHeader(wire, offset, length, cidLength, this.readHp, this.cipher, largestPn);
        if (packet == null) {
            return null;
        }

        int phase = (packet.headerBytes[0] >>> 2) & 1;
        boolean current = phase == (this.readGeneration & 1);
        Material old = this.previous == null ? this.dummy : this.previous;
        Material primary = current ? this.read : this.next;
        Material secondary = current ? this.dummy : old;

        // Both phase choices perform the same number of AEAD attempts; unauthenticated
        // phase bits never trigger HKDF or reveal whether an old key is retained.
        byte[] plaintext = QuicPacket.decryptShortPayload(packet, primary.key, primary.iv, this.cipher);
        byte[] older = QuicPacket.decryptShortPayload(packet, secondary.key, secondary.iv, this.cipher);
        if (plaintext == null && (current || this.previous == null || older == null)) {
            this.usage.failed();
            return null;
        }

        if ((packet.headerBytes[0] & 0x18) != 0) {
            throw new QuicException(QuicErrorCode.PROTOCOL_VIOLATION, "Authenticated short header has reserved bits set");
        }

        if (!current && plaintext == null) {
            if (packet.packetNumber >= this.firstRead) {
                throw new QuicException(QuicErrorCode.KEY_UPDATE_ERROR, "Old keys used for a newer packet number");
            }

            this.previousLargest = Math.max(this.previousLargest, packet.packetNumber);
            packet.payload = older;
            return packet;
        }

        if (current) {
            if (packet.packetNumber <= this.previousLargest) {
                throw new QuicException(QuicErrorCode.KEY_UPDATE_ERROR, "New keys used before an old-key packet number");
            }
        } else {
            boolean peerInitiated = this.writeGeneration == this.readGeneration;
            if (!this.confirmed || packet.packetNumber <= this.largestRead || peerInitiated && this.readGeneration > 0 && !this.readAcknowledged) {
                throw new QuicException(QuicErrorCode.KEY_UPDATE_ERROR, "Unconfirmed or out-of-order key update");
            }

            Material following = advance(this.next);
            if (this.previous != null) {
                this.previous.destroy();
            }
            this.previous = this.read;
            this.read = this.next;
            this.next = following;
            this.previousLargest = this.largestRead;
            this.readGeneration++;
            this.firstRead = Long.MAX_VALUE;
            this.readAcknowledged = false;
            this.oldKeysSince = this.clock.getAsLong();
            this.oldKeysLifetime = retention(ptoMillis);
            if (this.writeGeneration < this.readGeneration) {
                advanceWrite();
            }
        }

        this.firstRead = Math.min(this.firstRead, packet.packetNumber);
        this.largestRead = Math.max(this.largestRead, packet.packetNumber);
        packet.payload = plaintext;
        return packet;
    }

    void destroy() {
        this.destroyed = true;
        this.read.destroy();
        this.next.destroy();
        this.write.destroy();
        this.dummy.destroy();
        if (this.previous != null) {
            this.previous.destroy();
        }
        this.previous = null;
        Arrays.fill(this.readHp, (byte) 0);
        Arrays.fill(this.writeHp, (byte) 0);
    }

    boolean isKeyMaterialErased() {
        return this.destroyed && this.previous == null && this.read.isErased() && this.next.isErased() && this.write.isErased() && this.dummy.isErased() && isZero(this.readHp) && isZero(this.writeHp);
    }

    private static boolean isZero(byte[] bytes) {
        for (byte value : bytes) {
            if (value != 0) {
                return false;
            }
        }
        return true;
    }

    private record Material(byte[] secret, byte[] key, byte[] iv) {

        private boolean isErased() {
            return isZero(this.secret) && isZero(this.key) && isZero(this.iv);
        }

        private void destroy() {
            Arrays.fill(this.secret, (byte) 0);
            Arrays.fill(this.key, (byte) 0);
            Arrays.fill(this.iv, (byte) 0);
        }
    }
}
