/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.internal.natives.openssl;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.List;
import javax.net.ssl.*;
import net.hasor.cobble.JsseUtils;
import net.hasor.cobble.StringUtils;

/** Parameters and credentials consumed by the OpenSSL engine. */
public final class OpenSslSettings {
    static final  String           TLS_12  = "TLSv1.2";
    static final  String           TLS_13  = "TLSv1.3";
    static final  String           DTLS_12 = "DTLSv1.2";
    private final boolean          client;
    private final String           host;
    private final int              port;
    private final boolean          datagram;
    private final int              versions;
    private final String[]         protocols;
    private final int              auth;
    private final String[]         ciphers;
    private final String           legacyCiphers;
    private final String           tls13Ciphers;
    private final String           sni;
    private final byte[]           alpn;
    private final X509TrustManager trust;
    private final X509KeyManager   keys;
    private final String           initialAlias;

    static boolean supports(String[] protocols, String[] ciphers) {
        int versions = 3;
        if (protocols != null) {
            versions = 0;
            for (String protocol : protocols) {
                int flag = protocolFlag(protocol);
                if (flag == 0) {
                    return false;
                }
                versions |= flag;
            }
        }
        if (versions == 0 || versions > 4) {
            return false;
        }

        if (ciphers == null) {
            return true;
        }
        int cipherVersions = 0;
        for (String cipher : ciphers) {
            String name = OpenSslNative.cipherName(cipher);
            if (name == null) {
                return false;
            }
            cipherVersions |= name.startsWith("TLS_") ? 2 : 5;
        }
        return (cipherVersions & versions) == versions;
    }

    private static int protocolFlag(String protocol) {
        if (StringUtils.equalsIgnoreCase(TLS_12, protocol)) {
            return 1;
        }
        if (StringUtils.equalsIgnoreCase(TLS_13, protocol)) {
            return 2;
        }
        if (StringUtils.equalsIgnoreCase(DTLS_12, protocol)) {
            return 4;
        }
        return 0;
    }

    public OpenSslSettings(boolean client, String host, int port, SSLParameters parameters, String[] defaultCipherSuites, X509KeyManager keys, X509TrustManager trust) throws SSLException {
        this.client = client;
        this.host = host;
        this.port = port;
        var serverNames = parameters.getServerNames();
        this.sni = client && serverNames != null && !serverNames.isEmpty() ? ((SNIHostName) serverNames.get(0)).getAsciiName() : null;
        String[] enabled = parameters.getProtocols();
        this.protocols = enabled == null ? new String[] { TLS_13, TLS_12 } : enabled;
        int versionBits = 0;
        for (String protocol : this.protocols) {
            int flag = protocolFlag(protocol);
            if (flag == 0) {
                throw new SSLException("Unsupported OpenSSL protocol: " + protocol);
            }
            versionBits |= flag;
        }
        if (versionBits == 0 || (versionBits > 4)) {
            throw new SSLException("Choose TLS protocols or DTLS 1.2");
        }
        this.datagram = versionBits == 4;
        this.versions = versionBits;

        this.auth = client ? 0 : parameters.getNeedClientAuth() ? 2 : parameters.getWantClientAuth() ? 1 : 0;
        String[] suites = parameters.getCipherSuites();
        this.ciphers = suites == null ? defaultCipherSuites.clone() : suites;
        List<String> legacy = new ArrayList<>();
        List<String> tls13 = new ArrayList<>();
        if (suites != null) {
            for (String cipher : suites) {
                String name = OpenSslNative.cipherName(cipher);
                if (name == null) {
                    throw new SSLException("Unsupported OpenSSL cipher suite: " + cipher);
                }
                if (name.startsWith("TLS_")) {
                    tls13.add(name);
                } else {
                    legacy.add(name);
                }
            }
            if ((this.datagram || (this.versions & 1) != 0) && legacy.isEmpty()) {
                throw new SSLException("No configured OpenSSL cipher suite for TLS or DTLS 1.2");
            }
            if ((this.versions & 2) != 0 && tls13.isEmpty()) {
                throw new SSLException("No configured OpenSSL cipher suite for TLS 1.3");
            }
        }
        this.legacyCiphers = legacy.isEmpty() ? null : String.join(":", legacy);
        this.tls13Ciphers = tls13.isEmpty() ? null : String.join(":", tls13);
        this.alpn = client ? encodeAlpn(parameters.getApplicationProtocols()) : null;

        this.keys = keys;
        this.initialAlias = selectAlias(this.keys, client);
        if (!client && this.initialAlias == null) {
            throw new SSLException("No OpenSSL server certificate and private key");
        }
        if ((client || this.auth != 0) && trust == null) {
            throw new SSLException("No X.509 trust manager for OpenSSL peer authentication");
        }
        this.trust = trust;
    }

    private static String selectAlias(X509KeyManager manager, boolean client) {
        if (manager == null) {
            return null;
        }
        String[] keyTypes = { "EC", "RSA", "EdDSA" };
        if (client) {
            return manager.chooseClientAlias(keyTypes, null, null);
        }
        for (String type : keyTypes) {
            String alias = manager.chooseServerAlias(type, null, null);
            if (alias != null) {
                return alias;
            }
        }
        return null;
    }

    private static byte[] encodeAlpn(String[] protocols) throws SSLException {
        if (protocols == null || protocols.length == 0) {
            return null;
        }
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        for (String protocol : protocols) {
            byte[] bytes = protocol.getBytes(StandardCharsets.UTF_8);
            if (bytes.length == 0 || bytes.length > 255 || wire.size() + bytes.length + 1 > 65535) {
                throw new SSLException("Invalid OpenSSL ALPN protocol list");
            }
            wire.write(bytes.length);
            wire.writeBytes(bytes);
        }
        return wire.toByteArray();
    }

    X509Certificate[] installIdentity(long handle) throws SSLException {
        return this.installIdentity(handle, this.initialAlias);
    }

    X509Certificate[] selectServerIdentity(long handle, String name) throws SSLException {
        if (this.keys == null) {
            return null;
        }
        for (String type : new String[] { "EC", "RSA", "EdDSA" }) {
            String[] aliases = this.keys.getServerAliases(type, null);
            if (aliases == null) {
                continue;
            }
            for (String alias : aliases) {
                X509Certificate[] chain = this.keys.getCertificateChain(alias);
                if (chain == null || chain.length == 0) {
                    continue;
                }
                try {
                    if (JsseUtils.matchesCertificateIdentity(chain[0], name)) {
                        return this.installIdentity(handle, alias);
                    }
                } catch (GeneralSecurityException | IOException failure) {
                    throw new SSLException("Inspect OpenSSL server certificate identities", failure);
                }
            }
        }
        return null;
    }

    private X509Certificate[] installIdentity(long handle, String alias) throws SSLException {
        if (alias == null) {
            return null;
        }
        X509Certificate[] certificates = this.keys.getCertificateChain(alias);
        PrivateKey key = this.keys.getPrivateKey(alias);
        if (certificates == null || certificates.length == 0 || key == null) {
            throw new SSLException("OpenSSL key manager returned incomplete key material for " + alias);
        }
        byte[] encodedKey = key.getEncoded();
        if (encodedKey == null) {
            throw new SSLException("OpenSSL requires an exportable PKCS#8 private key");
        }
        try {
            byte[][] chain = new byte[certificates.length][];
            for (int i = 0; i < chain.length; i++) {
                chain[i] = certificates[i].getEncoded();
            }
            OpenSslNative.setIdentity(handle, chain, encodedKey);
            return certificates;
        } catch (GeneralSecurityException failure) {
            throw new SSLException("Encode OpenSSL local certificate chain", failure);
        } finally {
            java.util.Arrays.fill(encodedKey, (byte) 0);
        }
    }

    boolean isClient() {
        return this.client;
    }

    String peerHost() {
        return this.host;
    }

    int peerPort() {
        return this.port;
    }

    boolean isDatagram() {
        return this.datagram;
    }

    int versions() {
        return this.versions;
    }

    String[] protocols() {
        return this.protocols.clone();
    }

    int clientAuth() {
        return this.auth;
    }

    String[] ciphers() {
        return this.ciphers.clone();
    }

    String legacyCiphers() {
        return this.legacyCiphers;
    }

    String tls13Ciphers() {
        return this.tls13Ciphers;
    }

    String sni() {
        return this.sni;
    }

    byte[] alpn() {
        return this.alpn;
    }

    X509TrustManager trustManager() {
        return this.trust;
    }

}
