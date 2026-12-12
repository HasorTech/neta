/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic.tls;
import java.io.IOException;
import java.security.GeneralSecurityException;
import java.security.PrivateKey;
import java.security.cert.CertificateException;
import java.security.cert.CertificateParsingException;
import java.security.cert.X509Certificate;
import java.security.interfaces.ECPublicKey;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509KeyManager;
import javax.net.ssl.X509TrustManager;
import javax.security.auth.x500.X500Principal;
import net.hasor.cobble.JsseUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.ssl.SslCertConfig;
import net.hasor.neta.codec.ssl.SslClientAuth;
import net.hasor.neta.codec.ssl.SslConfig;
import static net.hasor.neta.channel.transport.quic.tls.QuicTlsCertificate.*;

/** Owns local credential selection and peer certificate authentication for a TLS session. */
final class QuicTlsIdentity {
    private static final String SERVER_AUTH_PURPOSE = "1.3.6.1.5.5.7.3.1";
    private static final String CLIENT_AUTH_PURPOSE = "1.3.6.1.5.5.7.3.2";

    private final SslCertConfig     sslCertConfig;
    private final String            peerHost;
    private final X509KeyManager    serverKeyManager;
    private final boolean           selectBySni;
    private final X509TrustManager  peerTrustManager;
    private final SslClientAuth     clientAuth;
    private       PrivateKey        privateKey;
    private       X509Certificate[] certChain;
    private       X509Certificate[] peerCertChain;
    private       X509Certificate[] localCertChain;
    private       String[]          clientSelectionTypes;
    private       X500Principal[]   clientSelectionAuthorities;
    private       X500Principal[]   serverSelectionAuthorities;

    QuicTlsIdentity(SslCertConfig config, QuicTlsCredentials credentials, boolean clientMode, String peerHost) throws GeneralSecurityException {
        this.sslCertConfig = config;
        this.peerHost = peerHost;
        this.serverKeyManager = credentials == null ? null : credentials.manager;
        this.selectBySni = credentials != null && credentials.selectBySni;
        this.certChain = credentials == null ? config.getCertChainDirect() : credentials.chain;
        this.privateKey = credentials == null ? config.getPrivateKeyDirect() : credentials.key;
        this.clientAuth = !clientMode && config instanceof SslConfig ssl && ssl.getClientAuth() != null ? ssl.getClientAuth() : SslClientAuth.NONE;
        this.peerTrustManager = clientMode || requestsClientCertificate() ? resolveTrustManager(config) : null;
    }

    boolean requestsClientCertificate() {
        return this.clientAuth != SslClientAuth.NONE;
    }

    boolean requiresClientCertificate() {
        return this.clientAuth == SslClientAuth.REQUIRE;
    }

    X509Certificate[] acceptedIssuers() {
        return this.peerTrustManager.getAcceptedIssuers();
    }

    PrivateKey signingKey() {
        return this.privateKey;
    }

    int selectRequiredServerCredential(String serverName, BitSet offeredSignatures, BitSet certificateSignatures) throws GeneralSecurityException, QuicTlsAlertException {
        if (this.serverKeyManager != null) {
            if (!selectServerCredential(serverName, offeredSignatures, certificateSignatures)) {
                throw new QuicTlsAlertException(40, "Key manager could not select a server credential for the offered signature schemes");
            }
        } else if (this.certChain != null && QuicCertificateSignatures.rank(this.certChain, certificateSignatures) == 0) {
            throw new QuicTlsAlertException(40, "No acceptable certificate chain signature");
        }
        int signatureScheme = credentialSignatureScheme(this.certChain, SERVER_AUTH_PURPOSE);
        if ((this.privateKey == null || signatureScheme < 0 || !offeredSignatures.get(signatureScheme))) {
            throw new QuicTlsAlertException(40, "No offered signature scheme matches the server credential");
        }

        return signatureScheme;
    }

    void authenticateClient() throws CertificateException {
        X509Certificate leaf = this.peerCertChain[0];
        leaf.checkValidity();
        boolean[] usage = leaf.getKeyUsage();
        if (usage != null && (usage.length == 0 || !usage[0])) {
            throw new CertificateException("Client certificate does not permit digital signatures");
        }
        this.peerTrustManager.checkClientTrusted(this.peerCertChain.clone(), leaf.getPublicKey().getAlgorithm());
    }

    X509Certificate[] peerCertChain() {
        return this.peerCertChain;
    }

    void setPeerCertChain(X509Certificate[] peerCertChain) {
        this.peerCertChain = peerCertChain;
    }

    X509Certificate[] localCertChain() {
        return this.localCertChain;
    }

    void setLocalCertChain(X509Certificate[] localCertChain) {
        this.localCertChain = localCertChain;
    }

    String[] clientSelectionTypes() {
        return this.clientSelectionTypes;
    }

    void setClientSelectionTypes(String[] clientSelectionTypes) {
        this.clientSelectionTypes = clientSelectionTypes;
    }

    X500Principal[] clientSelectionAuthorities() {
        return this.clientSelectionAuthorities;
    }

    void setClientSelectionAuthorities(X500Principal[] clientSelectionAuthorities) {
        this.clientSelectionAuthorities = clientSelectionAuthorities;
    }

    void setServerSelectionAuthorities(X500Principal[] serverSelectionAuthorities) {
        this.serverSelectionAuthorities = serverSelectionAuthorities;
    }

    private static X509TrustManager resolveTrustManager(SslCertConfig config) throws GeneralSecurityException {
        TrustManagerFactory factory = config.getTrustManagerFactory();
        TrustManager[] managers = config.getTrustManagers();
        if (factory != null) {
            synchronized (factory) {
                try {
                    managers = factory.getTrustManagers();
                } catch (IllegalStateException uninitialized) {
                    factory.init(config.getKeyStore());
                    managers = factory.getTrustManagers();
                }
            }
        } else if (managers == null) {
            factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            factory.init(config.getKeyStore());
            managers = factory.getTrustManagers();
        }
        for (TrustManager manager : managers) {
            if (manager instanceof X509TrustManager x509) {
                return x509;
            }
        }
        throw new CertificateException("QUIC requires an X509TrustManager for server authentication");
    }

    void authenticateServer() throws Exception {
        X509Certificate leaf = this.peerCertChain[0];
        leaf.checkValidity();
        boolean[] usage = leaf.getKeyUsage();
        if (usage != null && (usage.length == 0 || !usage[0])) {
            throw new CertificateException("QUIC TLS certificate does not permit digital signatures");
        }

        // TLS 1.3 uses signature authentication, not the TLS 1.2 RSA key-exchange usage.
        this.peerTrustManager.checkServerTrusted(this.peerCertChain.clone(), "UNKNOWN");
        if (StringUtils.isEmpty(this.peerHost) || !JsseUtils.matchesCertificateIdentity(leaf, this.peerHost)) {
            throw new CertificateException("QUIC server certificate does not match peer identity: " + this.peerHost);
        }
    }

    private boolean serverCredentialStillConfigured(X509Certificate[] previous, String serverName, BitSet offeredSignatures, BitSet certificateSignatures) throws GeneralSecurityException {
        if (this.serverKeyManager == null) {
            return this.privateKey != null && Arrays.equals(previous, this.certChain) && matchesPrivateKey(this.privateKey, previous[0].getPublicKey());
        }
        if (offeredSignatures.isEmpty()) {
            if (this.selectBySni && serverName != null) {
                // A PSK-only ClientHello can omit signature_algorithms. Look up the name using the
                // signing schemes supported by this server before falling back to the default alias.
                BitSet serverSchemes = new BitSet();
                serverSchemes.set(SIG_ECDSA_SECP256R1_SHA256);
                serverSchemes.set(SIG_RSA_PSS_RSAE_SHA256);
                if (rankServerCredential(serverName, serverSchemes, certificateSignatures) > 0) {
                    return Arrays.equals(previous, this.certChain) && matchesPrivateKey(this.privateKey, previous[0].getPublicKey());
                }
            }
            String keyType = previous[0].getPublicKey() instanceof ECPublicKey ? "EC" : "RSA";
            String alias = this.serverKeyManager.chooseServerAlias(keyType, serverSelectionIssuers(), null);
            if (alias == null || !Arrays.equals(previous, this.serverKeyManager.getCertificateChain(alias))) {
                return false;
            }
            PrivateKey key = this.serverKeyManager.getPrivateKey(alias);
            return key != null && matchesPrivateKey(key, previous[0].getPublicKey());
        }
        return selectServerCredential(serverName, offeredSignatures, certificateSignatures) && Arrays.equals(previous, this.certChain) && matchesPrivateKey(this.privateKey, previous[0].getPublicKey());
    }

    byte[] buildCertificate() throws Exception {
        X509Certificate[] sentChain = this.certChain.clone();
        byte[] message = QuicTlsCertificate.encodeChain(sentChain);
        this.localCertChain = sentChain;
        return message;
    }

    boolean matchesServerCertificateName(String serverName) {
        return this.selectBySni && serverName != null && this.certChain != null && this.certChain.length > 0 && matchesServerName(this.certChain[0], serverName);
    }

    X509Certificate[] getLocalCertChain() {
        return this.localCertChain == null ? new X509Certificate[0] : this.localCertChain.clone();
    }

    private X500Principal[] serverSelectionIssuers() {
        return this.serverSelectionAuthorities == null ? null : this.serverSelectionAuthorities.clone();
    }

    private boolean selectServerCredential(String serverName, BitSet offered, BitSet certificateSignatures) throws GeneralSecurityException {
        // Prefer a compatible certificate for the requested name, then use the key manager's default selection.
        if (this.selectBySni && serverName != null && rankServerCredential(serverName, offered, certificateSignatures) > 0) {
            return true;
        }
        return rankServerCredential(null, offered, certificateSignatures) > 0;
    }

    private int rankServerCredential(String serverName, BitSet offered, BitSet certificateSignatures) throws GeneralSecurityException {
        int rank = rankServerAliases(serverName, offered, certificateSignatures, SIG_ECDSA_SECP256R1_SHA256, "EC", 0);
        if (rank < QuicCertificateSignatures.PREFERRED) {
            rank = rankServerAliases(serverName, offered, certificateSignatures, SIG_RSA_PSS_RSAE_SHA256, "RSA", rank);
        }
        return rank;
    }

    private int rankServerAliases(String serverName, BitSet offered, BitSet certificateSignatures, int scheme, String keyType, int best) throws GeneralSecurityException {
        if (!offered.get(scheme)) {
            return best;
        }
        String preferred = this.serverKeyManager.chooseServerAlias(keyType, serverSelectionIssuers(), null);
        if (preferred == null) {
            return best;
        }
        best = considerServerAlias(preferred, serverName, certificateSignatures, scheme, best);
        if (best < QuicCertificateSignatures.PREFERRED) {
            String[] aliases = this.serverKeyManager.getServerAliases(keyType, serverSelectionIssuers());
            if (aliases != null) {
                for (String alias : aliases) {
                    if (!preferred.equals(alias)) {
                        best = considerServerAlias(alias, serverName, certificateSignatures, scheme, best);
                        if (best == QuicCertificateSignatures.PREFERRED) {
                            break;
                        }
                    }
                }
            }
        }
        return best;
    }

    private int considerServerAlias(String alias, String serverName, BitSet certificateSignatures, int scheme, int best) throws GeneralSecurityException {
        X509Certificate[] chain = this.serverKeyManager.getCertificateChain(alias);
        if (credentialSignatureScheme(chain, SERVER_AUTH_PURPOSE) != scheme) {
            return best;
        }
        int rank = QuicCertificateSignatures.rank(chain, certificateSignatures);
        if (rank > best && (serverName == null || matchesServerName(chain[0], serverName))) {
            PrivateKey key = this.serverKeyManager.getPrivateKey(alias);
            if (key != null) {
                this.certChain = chain.clone();
                this.privateKey = key;
                return rank;
            }
        }
        return best;
    }

    private boolean matchesServerName(X509Certificate certificate, String serverName) {
        try {
            return JsseUtils.matchesCertificateIdentity(certificate, serverName);
        } catch (IOException | CertificateParsingException invalidName) {
            return false;
        }
    }

    boolean hasOriginalClientIdentity(X509Certificate[] original, String[] types, X500Principal[] authorities) throws Exception {
        if (original.length == 0) {
            return true;
        }
        QuicTlsCredentials credentials = QuicTlsCredentials.load(this.sslCertConfig);
        if (credentials.manager == null) {
            return credentials.key != null && credentials.chain != null && credentials.chain.length > 0 && original[0].equals(credentials.chain[0]) && matchesPrivateKey(credentials.key, original[0].getPublicKey());
        }
        if (types == null) {
            return false;
        }
        String alias = credentials.manager.chooseClientAlias(types, authorities, null);
        if (alias == null) {
            return false;
        }
        X509Certificate[] chain = credentials.manager.getCertificateChain(alias);
        return chain != null && Arrays.equals(original, chain) && matchesPrivateKey(credentials.manager.getPrivateKey(alias), original[0].getPublicKey());
    }

    int selectClientCredential(ClientCertificateRequest request) throws Exception {
        QuicTlsCredentials keys = QuicTlsCredentials.load(this.sslCertConfig);
        if (keys.manager == null) {
            return useClientCredential(keys.chain, keys.key, request);
        }
        List<String> types = new ArrayList<>(2);
        if (request.signatures.get(SIG_ECDSA_SECP256R1_SHA256)) {
            types.add("EC");
        }
        if (request.signatures.get(SIG_RSA_PSS_RSAE_SHA256)) {
            types.add("RSA");
        }
        this.clientSelectionTypes = types.toArray(new String[0]);
        this.clientSelectionAuthorities = request.authorities == null ? null : request.authorities.clone();
        String alias = keys.manager.chooseClientAlias(this.clientSelectionTypes.clone(), this.clientSelectionAuthorities == null ? null : this.clientSelectionAuthorities.clone(), null);
        if (alias == null) {
            return -1;
        }
        int scheme = useClientCredential(keys.manager.getCertificateChain(alias), keys.manager.getPrivateKey(alias), request);
        if (scheme >= 0) {
            return scheme;
        }
        for (String type : types) {
            String[] alternatives = keys.manager.getClientAliases(type, request.authorities);
            if (alternatives != null) {
                for (String candidate : alternatives) {
                    if (!alias.equals(candidate)) {
                        scheme = useClientCredential(keys.manager.getCertificateChain(candidate), keys.manager.getPrivateKey(candidate), request);
                        if (scheme >= 0) {
                            return scheme;
                        }
                    }
                }
            }
        }
        return -1;
    }

    private int useClientCredential(X509Certificate[] chain, PrivateKey key, ClientCertificateRequest request) throws GeneralSecurityException {
        int scheme = credentialSignatureScheme(chain, CLIENT_AUTH_PURPOSE);
        if (key == null || scheme < 0 || !request.signatures.get(scheme) || !request.accepts(chain)) {
            return -1;
        }
        this.certChain = chain;
        this.privateKey = key;
        return scheme;
    }

    boolean serverSessionMatches(X509Certificate[] previousServer, String serverName, BitSet offeredSignatures, BitSet certificateSignatures) throws GeneralSecurityException {
        if (previousServer.length == 0 || !serverCredentialStillConfigured(previousServer, serverName, offeredSignatures, certificateSignatures)) {
            return false;
        }
        try {
            previousServer[0].checkValidity();
        } catch (CertificateException invalidIdentity) {
            return false;
        }
        return true;
    }

    boolean previousClientMatches(X509Certificate[] previousClient) {
        if (previousClient.length == 0) {
            return this.clientAuth != SslClientAuth.REQUIRE;
        }
        if (this.peerTrustManager == null) {
            return false;
        }
        try {
            previousClient[0].checkValidity();
            this.peerTrustManager.checkClientTrusted(previousClient, previousClient[0].getPublicKey().getAlgorithm());
            return true;
        } catch (CertificateException invalidIdentity) {
            return false;
        }
    }
}
