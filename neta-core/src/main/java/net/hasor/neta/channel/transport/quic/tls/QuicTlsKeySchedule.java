/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.tls;

import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Objects;
import java.util.function.BooleanSupplier;
import net.hasor.neta.channel.transport.quic.QuicVersion;
import net.hasor.neta.channel.transport.quic.crypto.QuicCipher;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;

/** Derives and owns TLS 1.3 traffic, master, and resumption secrets in QUIC. */
final class QuicTlsKeySchedule {
    private byte[]   resumptionMasterSecret;
    private byte[]   masterSecret;
    private byte[]   clientHandshakeTrafficSecret;
    private byte[]   serverHandshakeTrafficSecret;
    private byte[]   clientAppTrafficSecret;
    private byte[]   serverAppTrafficSecret;
    private byte[][] clientHandshakeKeys;
    private byte[][] serverHandshakeKeys;

    // RFC 8446 §7.1 uses Hash.length zero bytes as the input when there is no PSK.
    static byte[] deriveEarlySecret(boolean resumed, byte[] psk) throws Exception {
        byte[] zeroKey = new byte[32];
        return QuicCrypto.hkdfExtract(zeroKey, resumed ? psk : zeroKey);
    }

    void deriveHandshakeSecrets(byte[] earlySecret, byte[] sharedSecret, MessageDigest transcript, QuicVersion version, QuicCipher cipher) throws Exception {
        byte[] zeroKey = new byte[32];
        byte[] derivedSecret = null;
        byte[] handshakeSecret = null;
        byte[] derivedFromHandshake = null;
        byte[] clientSecret = null;
        byte[] serverSecret = null;
        byte[] master = null;
        byte[][] clientKeys = null;
        byte[][] serverKeys = null;
        boolean installed = false;
        try {
            byte[] emptyHash = QuicCrypto.sha256(new byte[0]);
            derivedSecret = QuicCrypto.deriveSecret(earlySecret, "derived", emptyHash);
            handshakeSecret = QuicCrypto.hkdfExtract(derivedSecret, sharedSecret);
            byte[] chShHash = ((MessageDigest) transcript.clone()).digest();
            clientSecret = QuicCrypto.deriveSecret(handshakeSecret, "c hs traffic", chShHash);
            serverSecret = QuicCrypto.deriveSecret(handshakeSecret, "s hs traffic", chShHash);
            clientKeys = QuicCrypto.derivePacketKeys(clientSecret, version, cipher);
            serverKeys = QuicCrypto.derivePacketKeys(serverSecret, version, cipher);
            derivedFromHandshake = QuicCrypto.deriveSecret(handshakeSecret, "derived", emptyHash);
            master = QuicCrypto.hkdfExtract(derivedFromHandshake, zeroKey);

            this.clientHandshakeTrafficSecret = clientSecret;
            this.serverHandshakeTrafficSecret = serverSecret;
            this.clientHandshakeKeys = clientKeys;
            this.serverHandshakeKeys = serverKeys;
            this.masterSecret = master;
            installed = true;
        } finally {
            eraseSecret(derivedSecret);
            eraseSecret(handshakeSecret);
            eraseSecret(derivedFromHandshake);
            if (!installed) {
                eraseSecret(clientSecret);
                eraseSecret(serverSecret);
                eraseSecret(master);
                eraseKeys(clientKeys);
                eraseKeys(serverKeys);
            }
        }
    }

    byte[] finishedVerifyData(boolean client, byte[] transcript) throws Exception {
        byte[] trafficSecret = client ? this.clientHandshakeTrafficSecret : this.serverHandshakeTrafficSecret;
        return QuicCrypto.finishedVerifyData(trafficSecret, transcript);
    }

    byte[] clientAppTrafficSecret() {
        return this.clientAppTrafficSecret;
    }

    byte[] serverAppTrafficSecret() {
        return this.serverAppTrafficSecret;
    }

    byte[][] clientHandshakeKeys() {
        return this.clientHandshakeKeys;
    }

    byte[][] serverHandshakeKeys() {
        return this.serverHandshakeKeys;
    }

    boolean hasResumptionSecret() {
        return this.resumptionMasterSecret != null;
    }

    void discardHandshakeKeys() {
        eraseKeys(this.clientHandshakeKeys);
        eraseKeys(this.serverHandshakeKeys);
        this.clientHandshakeKeys = null;
        this.serverHandshakeKeys = null;
        eraseSecret(this.clientHandshakeTrafficSecret);
        eraseSecret(this.serverHandshakeTrafficSecret);
        this.clientHandshakeTrafficSecret = null;
        this.serverHandshakeTrafficSecret = null;
    }

    void discardApplicationKeys() {
        eraseSecret(this.masterSecret);
        this.masterSecret = null;
        eraseSecret(this.clientAppTrafficSecret);
        eraseSecret(this.serverAppTrafficSecret);
        this.clientAppTrafficSecret = null;
        this.serverAppTrafficSecret = null;
    }

    void destroyResumptionSecret() {
        if (this.resumptionMasterSecret != null) {
            Arrays.fill(this.resumptionMasterSecret, (byte) 0);
            this.resumptionMasterSecret = null;
        }
    }

    boolean matchesMasterSecret(byte[] expected) {
        return MessageDigest.isEqual(this.masterSecret, expected);
    }

    boolean hasHandshakeSecrets() {
        return this.clientHandshakeTrafficSecret != null || this.serverHandshakeTrafficSecret != null || this.clientHandshakeKeys != null || this.serverHandshakeKeys != null || this.masterSecret != null;
    }

    BooleanSupplier masterRetentionStatus() {
        byte[] secret = Objects.requireNonNull(this.masterSecret);
        return () -> this.masterSecret == secret;
    }

    BooleanSupplier masterErasureStatus() {
        byte[] secret = Objects.requireNonNull(this.masterSecret);
        byte[] zeros = new byte[secret.length];
        return () -> this.masterSecret == null && Arrays.equals(secret, zeros);
    }

    void deriveResumptionMaster(MessageDigest transcript) throws Exception {
        try {
            byte[] finishedHash = ((MessageDigest) transcript.clone()).digest();
            this.resumptionMasterSecret = QuicResumptionSecrets.resumptionMaster(this.masterSecret, finishedHash);
        } finally {
            eraseSecret(this.masterSecret);
            this.masterSecret = null;
        }
    }

    byte[] deriveTicketPsk(byte[] ticketNonce) throws Exception {
        if (this.resumptionMasterSecret == null) {
            throw new IllegalStateException("TLS handshake has not produced a resumption secret");
        }
        return QuicResumptionSecrets.ticketPsk(this.resumptionMasterSecret, ticketNonce);
    }

    void deriveApplicationSecrets(MessageDigest transcript) throws Exception {
        byte[] clientSecret = null;
        byte[] serverSecret = null;
        boolean installed = false;
        try {
            byte[] serverFinishedHash = ((MessageDigest) transcript.clone()).digest();
            clientSecret = QuicCrypto.deriveSecret(this.masterSecret, "c ap traffic", serverFinishedHash);
            serverSecret = QuicCrypto.deriveSecret(this.masterSecret, "s ap traffic", serverFinishedHash);
            this.clientAppTrafficSecret = clientSecret;
            this.serverAppTrafficSecret = serverSecret;
            installed = true;
        } finally {
            if (!installed) {
                eraseSecret(clientSecret);
                eraseSecret(serverSecret);
            }
        }
    }

    static void eraseKeys(byte[][] keys) {
        if (keys != null) {
            for (byte[] key : keys) {
                if (key != null) {
                    Arrays.fill(key, (byte) 0);
                }
            }
        }
    }

    static void eraseSecret(byte[] secret) {
        if (secret != null) {
            Arrays.fill(secret, (byte) 0);
        }
    }
}
