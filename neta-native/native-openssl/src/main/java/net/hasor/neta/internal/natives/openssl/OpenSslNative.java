/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.internal.natives.openssl;
import java.nio.ByteBuffer;
import javax.net.ssl.SSLException;

final class OpenSslNative {
    static final int FEED_CIPHERTEXT  = 0;
    static final int DRAIN_CIPHERTEXT = 1;
    static final int READ_PLAINTEXT   = 2;
    static final int WRITE_PLAINTEXT  = 3;

    private OpenSslNative() {
    }

    static native String runtimeVersion(int expectedAbi);

    static native String cipherName(String standardName);

    static native long create(OpenSslEngine owner, boolean client, boolean datagram, int versions, int clientAuth, String legacyCiphers, String tls13Ciphers, String sni, byte[] alpn) throws SSLException;

    static native void release(long handle);

    static native void setIdentity(long handle, byte[][] certificates, byte[] privateKey) throws SSLException;

    static native int handshake(long handle) throws SSLException;

    static native void renegotiate(long handle) throws SSLException;

    static native void updateKeys(long handle) throws SSLException;

    static native int shutdown(long handle) throws SSLException;

    static native int state(long handle);

    static native int pendingOutput(long handle);

    static native int transfer(long handle, int operation, ByteBuffer buffer, int offset, int length) throws SSLException;

    static native long timeoutNanos(long handle);

    static native void handleTimeout(long handle) throws SSLException;

    static native String sessionValue(long handle, int field);

    static native byte[] applicationProtocol(long handle);

    static native byte[][] peerCertificates(long handle) throws SSLException;
}
