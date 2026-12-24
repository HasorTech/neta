/*
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.ssl;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.util.List;
import javax.net.ssl.*;
import net.hasor.cobble.ArrayUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.SoChannel;
import net.hasor.neta.internal.natives.NativeLibraryResources;
import net.hasor.neta.internal.natives.openssl.OpenSslSettings;

/** Per-channel TLS or DTLS context backed by OpenSSL. */
public final class OpenSslContext extends SslContextBasic {
    public OpenSslContext(SoChannel<?> channel, String stackName, ProtoContext context, SslConfig config, boolean clientMode) throws Exception {
        super(channel, stackName, config, context, clientMode);
    }

    @Override
    protected SSLEngine newEngine() throws IOException {
        var provider = NativeLibraryResources.openSsl();
        provider.requireAvailable();

        SoChannel<?> channel = this.getChannel();
        SslConfig config = this.sslConfig;
        if (config.getSslContext() != null) {
            throw new SSLException("A Java SSLContext cannot supply an OpenSSL engine");
        }
        boolean client = channel.isClient();
        if (!supportsEndpointAlgorithm(client, config)) {
            throw new SSLException("Unsupported OpenSSL endpoint algorithm: " + config.getEndpointAlgorithm());
        }

        InetSocketAddress remote = channel.getRemoteAddr() instanceof InetSocketAddress address ? address : null;
        String host = SslCertHelper.resolvePeerHost(config, remote == null ? null : remote.getHostString());
        int port = remote == null ? -1 : remote.getPort();
        SSLParameters parameters = connectionParameters(config, client, host);
        try {
            KeyStore trustStore = config.getKeyStore();
            KeyStore identityStore = identityStore(config, trustStore);
            var keys = keyManager(config, identityStore);
            if (trustStore == null && config.getAuthType() == SslAuthKeyType.JKS) {
                trustStore = identityStore;
            }
            var trust = trustManager(config, trustStore);
            var settings = new OpenSslSettings(client, host, port, parameters, SslUtils.DEFAULT_CIPHER_SUITES, keys, trust);
            return provider.createEngine(settings, protocols -> config.negotiateAlpn(channel, protocols), config::getEndpointAlgorithm, config::expectedServerName);
        } catch (GeneralSecurityException failure) {
            throw new SSLException("Configure OpenSSL certificates and trust", failure);
        }
    }

    static boolean supports(boolean client, SslConfig config) {
        if (config.getSslContext() != null || config.getKeyManagerFactory() != null || !supportsEndpointAlgorithm(client, config) || usesJsseIdentityTrust(client, config)) {
            return false;
        }
        PrivateKey key = config.getPrivateKeyDirect();
        if (key != null && !StringUtils.equalsIgnoreCase("PKCS#8", key.getFormat())) {
            return false;
        }
        return NativeLibraryResources.openSsl().supports(config.getProtocols(), config.getCiphers());
    }

    private static boolean supportsEndpointAlgorithm(boolean client, SslConfig config) {
        String algorithm = config.getEndpointAlgorithm();
        return !client || StringUtils.isEmpty(algorithm) || StringUtils.equalsIgnoreCase("HTTPS", algorithm);
    }

    private static boolean usesJsseIdentityTrust(boolean client, SslConfig config) {
        boolean verifiesPeer = client || config.getClientAuth() == SslClientAuth.REQUIRE || config.getClientAuth() == SslClientAuth.OPTIONAL;
        boolean hasTrustSource = config.getKeyStore() != null || config.getTrustManagerFactory() != null || ArrayUtils.isNotEmpty(config.getTrustManagers());
        boolean hasSeparateIdentity = config.getAuthType() == SslAuthKeyType.PEM || (config.getAuthType() == null && config.getCertChainDirect() != null && config.getPrivateKeyDirect() != null);

        // JSSE can derive trust from an implicit PEM or raw identity store.
        return verifiesPeer && !hasTrustSource && hasSeparateIdentity;
    }

    private static SSLParameters connectionParameters(SslConfig config, boolean client, String host) throws SSLException {
        var parameters = new SSLParameters(config.getCiphers(), config.getProtocols());
        if (client) {
            String sni = SslCertHelper.resolveClientSni(config, host);
            if (sni != null) {
                parameters.setServerNames(List.of(new SNIHostName(sni)));
            }
            if (config.getAppProtocol() != null) {
                try {
                    parameters.setApplicationProtocols(config.getAppProtocol());
                } catch (IllegalArgumentException failure) {
                    throw new SSLException("Invalid OpenSSL ALPN protocol list", failure);
                }
            }
        } else if (config.getClientAuth() == SslClientAuth.REQUIRE) {
            parameters.setNeedClientAuth(true);
        } else if (config.getClientAuth() == SslClientAuth.OPTIONAL) {
            parameters.setWantClientAuth(true);
        }
        return parameters;
    }

    private static KeyStore identityStore(SslConfig config, KeyStore trustStore) throws GeneralSecurityException {
        boolean separateIdentity = config.getAuthType() != null || (config.getCertChainDirect() != null && config.getPrivateKeyDirect() != null);
        if (separateIdentity) {
            String type = trustStore == null ? KeyStore.getDefaultType() : trustStore.getType();
            return KeyStore.getInstance(type);
        }
        return trustStore;
    }

    private static X509KeyManager keyManager(SslConfig config, KeyStore identityStore) throws IOException, GeneralSecurityException {
        for (var candidate : SslCertHelper.createKeyManagerFactory(config, identityStore).getKeyManagers()) {
            if (candidate instanceof X509KeyManager manager) {
                return manager;
            }
        }
        return null;
    }

    private static X509TrustManager trustManager(SslConfig config, KeyStore trustStore) throws IOException, GeneralSecurityException {
        for (var candidate : SslCertHelper.createTrustManagerFactory(config, trustStore).getTrustManagers()) {
            if (candidate instanceof X509TrustManager manager) {
                return manager;
            }
        }
        return null;
    }
}
