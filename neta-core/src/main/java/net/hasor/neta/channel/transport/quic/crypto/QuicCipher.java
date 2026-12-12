package net.hasor.neta.channel.transport.quic.crypto;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.security.GeneralSecurityException;
import java.util.Arrays;
import javax.crypto.Cipher;
import javax.crypto.spec.ChaCha20ParameterSpec;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/**
 * RFC 8446 Section 6: the AEAD algorithms this QUIC stack implements, together with their
 * RFC 9001 packet protection key material lengths.
 * <p>
 * {@link #TLS_AES_128_GCM_SHA256} is the baseline; {@link #TLS_CHACHA20_POLY1305_SHA256} shares
 * the SHA-256 key schedule, so only the AEAD, the key lengths and the header-protection mask
 * differ. AES-256-GCM (SHA-384 transcript) is not implemented.
 */
public enum QuicCipher {
    /** 0x1301, key 16, iv 12, hp 16, AES-based header protection. */
    TLS_AES_128_GCM_SHA256(0x1301, 16, 12, 16, false),
    /** 0x1303, key 32, iv 12, hp 32, ChaCha20 header protection mask. */
    TLS_CHACHA20_POLY1305_SHA256(0x1303, 32, 12, 32, true);

    /** Wire cipher suite identifier. */
    public final int     suite;
    /** Packet protection key length in bytes. */
    public final int     keyLength;
    /** Packet protection IV length in bytes. */
    public final int     ivLength;
    /** Header protection key length in bytes. */
    public final int     hpLength;
    /** {@code true} when the header protection mask comes from the ChaCha20 block function. */
    public final boolean chacha20Hp;

    QuicCipher(int suite, int keyLength, int ivLength, int hpLength, boolean chacha20Hp) {
        this.suite = suite;
        this.keyLength = keyLength;
        this.ivLength = ivLength;
        this.hpLength = hpLength;
        this.chacha20Hp = chacha20Hp;
    }

    /** Resolves a wire cipher suite identifier, or {@code null} when it is not implemented. */
    public static QuicCipher fromSuite(int suite) {
        for (QuicCipher cipher : values()) {
            if (cipher.suite == suite) {
                return cipher;
            }
        }
        return null;
    }

    /** AEAD seal: encrypt {@code plaintext} with the 16-byte Poly1305 tag appended. */
    public byte[] aeadEncrypt(byte[] key, byte[] nonce, byte[] plaintext, byte[] aad) throws GeneralSecurityException {
        return aead(Cipher.ENCRYPT_MODE, key, nonce, plaintext, aad);
    }

    /** AEAD open: decrypt and verify the tag. */
    public byte[] aeadDecrypt(byte[] key, byte[] nonce, byte[] ciphertext, byte[] aad) throws GeneralSecurityException {
        return aead(Cipher.DECRYPT_MODE, key, nonce, ciphertext, aad);
    }

    private byte[] aead(int mode, byte[] key, byte[] nonce, byte[] input, byte[] aad) throws GeneralSecurityException {
        Cipher cipher;
        if (this == TLS_CHACHA20_POLY1305_SHA256) {
            cipher = Cipher.getInstance("ChaCha20-Poly1305");
            cipher.init(mode, new SecretKeySpec(key, "ChaCha20"), new IvParameterSpec(nonce));
        } else {
            cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(mode, new SecretKeySpec(key, "AES"), new javax.crypto.spec.GCMParameterSpec(128, nonce));
        }
        if (aad != null && aad.length > 0) {
            cipher.updateAAD(aad);
        }
        return cipher.doFinal(input);
    }

    /**
     * RFC 9001 Section 5.4.1/5.4.4: the 5-byte header protection mask over the 16-byte sample.
     * AES suites use AES-ECB; ChaCha20 suites use the ChaCha20 block with the sample split into
     * a 12-byte nonce and a little-endian 4-byte counter.
     */
    public byte[] headerProtectionMask(byte[] hpKey, byte[] sample) throws GeneralSecurityException {
        if (!this.chacha20Hp) {
            Cipher cipher = Cipher.getInstance("AES/ECB/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(hpKey, "AES"));
            return cipher.doFinal(sample, 0, 16);
        }
        // The sample starts with the little-endian block counter, followed by the nonce.
        int counter = ByteBuffer.wrap(sample).order(ByteOrder.LITTLE_ENDIAN).getInt();
        byte[] nonce = Arrays.copyOfRange(sample, Integer.BYTES, 16);
        Cipher cipher = Cipher.getInstance("ChaCha20");
        cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(hpKey, "ChaCha20"), new ChaCha20ParameterSpec(nonce, counter));
        return cipher.doFinal(new byte[5]);
    }
}
