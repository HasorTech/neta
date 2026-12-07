/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.security.*;
import java.security.interfaces.ECPublicKey;
import java.security.spec.*;
import java.util.Arrays;
import java.util.BitSet;
import javax.crypto.KeyAgreement;
import net.hasor.neta.channel.transport.quic.crypto.QuicCrypto;

/** Owns the TLS key shares and ephemeral private keys. The TLS engine drives negotiation and the transcript. */
final class QuicTlsKeyExchange {
    static final int GROUP_X25519    = 0x001d;
    static final int GROUP_SECP256R1 = 0x0017;

    private int     group = GROUP_SECP256R1;
    private byte[]  peerKeyShareX25519;
    private byte[]  peerKeyShareP256;
    private byte[]  x25519EphemeralPrivKey;
    private byte[]  x25519EphemeralPubKey;
    private KeyPair p256EphemeralKeyPair;

    int group() {
        return this.group;
    }

    void selectGroup(int group) {
        this.group = group;
    }

    boolean hasPeerShare() {
        return this.peerKeyShareX25519 != null || this.peerKeyShareP256 != null;
    }

    boolean hasPeerX25519Share() {
        return this.peerKeyShareX25519 != null;
    }

    boolean hasX25519Scalar() {
        return this.x25519EphemeralPrivKey != null;
    }

    void ownX25519Scalar(byte[] scalar) {
        this.x25519EphemeralPrivKey = scalar;
    }

    void generateX25519(byte[] scalar) throws GeneralSecurityException {
        ownX25519Scalar(scalar);
        this.x25519EphemeralPubKey = QuicCrypto.x25519KeyGen(scalar);
        this.group = GROUP_X25519;
    }

    void generateP256(SecureRandom random) throws GeneralSecurityException {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        ECGenParameterSpec parameters = new ECGenParameterSpec("secp256r1");
        if (random == null) {
            generator.initialize(parameters);
        } else {
            generator.initialize(parameters, random);
        }
        this.p256EphemeralKeyPair = generator.generateKeyPair();
        this.group = GROUP_SECP256R1;
    }

    byte[] publicKey() {
        return this.group == GROUP_X25519 ? this.x25519EphemeralPubKey : encodeP256PublicKey((ECPublicKey) this.p256EphemeralKeyPair.getPublic());
    }

    void discardX25519Scalar() {
        if (this.x25519EphemeralPrivKey != null) {
            Arrays.fill(this.x25519EphemeralPrivKey, (byte) 0);
            this.x25519EphemeralPrivKey = null;
        }
    }

    void discardPrivateKeys() {
        discardX25519Scalar();
        this.p256EphemeralKeyPair = null;
    }

    boolean readClientShares(byte[] hello, int pos, int end, ByteBuffer groupsOffered) throws QuicTlsAlertException {
        if (end - pos < 2 || (((hello[pos] & 0xFF) << 8) | (hello[pos + 1] & 0xFF)) != end - pos - 2) {
            throw new QuicTlsAlertException(50, "Invalid ClientHello key_share vector length");
        }
        pos += 2;
        BitSet seenGroups = new BitSet();
        boolean found = false;
        while (pos < end) {
            if (end - pos < 4) {
                throw new QuicTlsAlertException(50, "Truncated ClientHello key share");
            }
            int group = ((hello[pos] & 0xFF) << 8) | (hello[pos + 1] & 0xFF);
            int length = ((hello[pos + 2] & 0xFF) << 8) | (hello[pos + 3] & 0xFF);
            pos += 4;
            if (length == 0 || length > end - pos) {
                throw new QuicTlsAlertException(50, "Invalid ClientHello key share length");
            }
            if (seenGroups.get(group)) {
                throw new QuicTlsAlertException(47, "Repeated ClientHello key share group");
            }
            // Key shares are an ordered, possibly non-contiguous subset of supported_groups.
            int offered;
            do {
                if (!groupsOffered.hasRemaining()) {
                    throw new QuicTlsAlertException(47, "Key share group missing or out of order in supported_groups");
                }
                offered = Short.toUnsignedInt(groupsOffered.getShort());
            } while (offered != group);
            seenGroups.set(group);
            if (readPeerKeyShare(hello, pos, length, group)) {
                found = true;
            }
            pos += length;
        }
        return found;
    }

    void readServerShare(byte[] hello, int pos, int length) throws QuicTlsAlertException {
        if (length < 4) {
            throw new QuicTlsAlertException(50, "Truncated ServerHello key_share");
        }
        int group = ((hello[pos] & 0xFF) << 8) | (hello[pos + 1] & 0xFF);
        int keyLength = ((hello[pos + 2] & 0xFF) << 8) | (hello[pos + 3] & 0xFF);
        if (keyLength != length - 4 || keyLength == 0) {
            throw new QuicTlsAlertException(50, "Invalid ServerHello key_share length");
        }
        if (group != this.group || !readPeerKeyShare(hello, pos + 4, keyLength, group)) {
            throw new QuicTlsAlertException(47, "Server selected an unoffered key share group");
        }
    }

    private boolean readPeerKeyShare(byte[] hello, int pos, int length, int group) throws QuicTlsAlertException {
        switch (group) {
            case GROUP_X25519:
                if (length != 32) {
                    throw new QuicTlsAlertException(47, "Invalid X25519 key share length");
                }
                this.peerKeyShareX25519 = Arrays.copyOfRange(hello, pos, pos + length);
                return true;
            case GROUP_SECP256R1:
                if (length != 65) {
                    throw new QuicTlsAlertException(47, "Invalid P-256 key share length");
                }
                this.peerKeyShareP256 = Arrays.copyOfRange(hello, pos, pos + length);
                return true;
            default:
                return false;
        }
    }

    byte[] sharedSecret() throws Exception {
        try {
            if (this.group == GROUP_X25519) {
                return QuicCrypto.x25519SharedSecret(this.x25519EphemeralPrivKey, this.peerKeyShareX25519);
            }
            return computeP256SharedSecret();
        } catch (InvalidKeyException | InvalidKeySpecException e) {
            QuicTlsAlertException alert = new QuicTlsAlertException(47, "Invalid peer key share");
            alert.initCause(e);
            throw alert;
        }
    }

    private byte[] computeP256SharedSecret() throws Exception {
        byte[] clientPubKeyBytes = this.peerKeyShareP256;
        // Parse the client's uncompressed P-256 point, formatted as 0x04 || x(32) || y(32).
        if (clientPubKeyBytes[0] != 0x04 || clientPubKeyBytes.length != 65) {
            throw new QuicTlsAlertException(47, "Invalid P-256 uncompressed point");
        }

        BigInteger x = new BigInteger(1, Arrays.copyOfRange(clientPubKeyBytes, 1, 33));
        BigInteger y = new BigInteger(1, Arrays.copyOfRange(clientPubKeyBytes, 33, 65));
        ECPoint point = new ECPoint(x, y);

        // Extract elliptic-curve parameters from the local key pair.
        ECPublicKey serverPub = (ECPublicKey) p256EphemeralKeyPair.getPublic();
        ECParameterSpec params = serverPub.getParams();

        ECPublicKeySpec peerPubSpec = new ECPublicKeySpec(point, params);
        KeyFactory kf = KeyFactory.getInstance("EC");
        PublicKey peerPubKey = kf.generatePublic(peerPubSpec);

        // Perform ECDH key agreement.
        KeyAgreement ka = KeyAgreement.getInstance("ECDH");
        ka.init(this.p256EphemeralKeyPair.getPrivate());
        ka.doPhase(peerPubKey, true);
        byte[] secret = ka.generateSecret();

        // Pad the result to 32 bytes; the standard P-256 shared secret length is 32 bytes.
        if (secret.length < 32) {
            try {
                byte[] padded = new byte[32];
                System.arraycopy(secret, 0, padded, 32 - secret.length, secret.length);
                return padded;
            } finally {
                Arrays.fill(secret, (byte) 0);
            }
        } else if (secret.length > 32) {
            try {
                return Arrays.copyOfRange(secret, secret.length - 32, secret.length);
            } finally {
                Arrays.fill(secret, (byte) 0);
            }
        }
        return secret;
    }

    /**
     * Encodes an EC public key as an uncompressed P-256 point, i.e. 0x04 || x || y, totaling 65 bytes.
     */
    private static byte[] encodeP256PublicKey(ECPublicKey pubKey) {
        ECPoint w = pubKey.getW();
        byte[] x = toFixedLengthUnsigned(w.getAffineX(), 32);
        byte[] y = toFixedLengthUnsigned(w.getAffineY(), 32);

        byte[] result = new byte[65];
        result[0] = 0x04;
        System.arraycopy(x, 0, result, 1, 32);
        System.arraycopy(y, 0, result, 33, 32);
        return result;
    }

    private static byte[] toFixedLengthUnsigned(BigInteger value, int length) {
        byte[] bytes = value.toByteArray();
        if (bytes.length == length) {
            return bytes;
        } else if (bytes.length > length) {
            // Remove the leading 0.
            return Arrays.copyOfRange(bytes, bytes.length - length, bytes.length);
        } else {
            // Pad with 0 at the front.
            byte[] padded = new byte[length];
            System.arraycopy(bytes, 0, padded, length - bytes.length, bytes.length);
            return padded;
        }
    }
}
