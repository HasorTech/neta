/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.Signature;
import java.security.cert.X509Certificate;
import java.security.spec.MGF1ParameterSpec;
import java.security.spec.PSSParameterSpec;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import tech.kwik.agent15.ProtectionKeysType;
import tech.kwik.agent15.TlsConstants.HandshakeType;
import tech.kwik.agent15.TlsConstants.SignatureScheme;
import tech.kwik.agent15.TlsProtocolException;
import tech.kwik.agent15.engine.ServerMessageSender;
import tech.kwik.agent15.engine.TlsServerEngine;
import tech.kwik.agent15.engine.TlsStatusEventHandler;
import tech.kwik.agent15.extension.SignatureAlgorithmsExtension;
import tech.kwik.agent15.handshake.*;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.impl.KwikConnectionTestAccess;
import tech.kwik.core.impl.QuicConnectionImpl;
import static org.junit.jupiter.api.Assertions.*;

/** Agent15's server normally omits CertificateRequest. Request and verify an optional, pinned client identity. */
public final class KwikOptionalClientIdentity {
    private final X509Certificate           expectedLeaf;
    private final CertificateRequestMessage request;
    private       ClientHello               firstHello;
    private       ClientHello               latestHello;
    private       HelloRetryRequest         retry;
    private       boolean                   requestedCertificate;
    private       boolean                   sawCertificate;
    private       boolean                   verifiedSignature;
    private final CompletableFuture<Void>   finished = new CompletableFuture<>();

    public KwikOptionalClientIdentity(X509Certificate expectedLeaf) {
        this(expectedLeaf, new CertificateRequestMessage(new SignatureAlgorithmsExtension(SignatureScheme.rsa_pss_rsae_sha256, SignatureScheme.ecdsa_secp256r1_sha256, SignatureScheme.rsa_pkcs1_sha256)));
    }

    public KwikOptionalClientIdentity(X509Certificate expectedLeaf, CertificateRequestMessage request) {
        this.expectedLeaf = expectedLeaf;
        this.request = request;
    }

    public void awaitFinished() throws Exception {
        finished.get(4, TimeUnit.SECONDS);
    }

    public TlsServerEngine install(KwikClientAuthServerEngine engine, ServerMessageSender sender, TlsStatusEventHandler handler) {
        var connection = (QuicConnectionImpl) handler;
        engine.setServerMessageSender(new KwikServerMessages(sender) {
            @Override
            public void send(HelloRetryRequest message) throws IOException {
                retry = message;
                super.send(message);
            }

            @Override
            public void send(ServerHello message) throws IOException {
                engine.startTranscript(firstHello, retry, latestHello, message);
                super.send(message);
            }

            @Override
            public void send(EncryptedExtensions message) throws IOException {
                if (engine.transcript() != null) {
                    engine.transcript().record(message);
                }
                super.send(message);
            }

            @Override
            public void send(CertificateVerifyMessage message) throws IOException {
                engine.transcript().recordServer(message);
                super.send(message);
            }

            @Override
            public void send(FinishedMessage message) throws IOException {
                if (engine.transcript() != null) {
                    engine.transcript().recordServer(message);
                }
                super.send(message);
            }

            @Override
            public void send(CertificateMessage certificate) throws IOException {
                var stream = KwikConnectionTestAccess.cryptoStream(connection, EncryptionLevel.Handshake);
                requestedCertificate = true;
                stream.write(request, false);
                engine.transcript().record(request);
                engine.transcript().recordServer(certificate);
                super.send(certificate);
            }
        });
        return new KwikServerTlsEngine(engine) {
            @Override
            public void received(ClientHello hello, ProtectionKeysType level) throws TlsProtocolException, IOException {
                assertTrue(hello.getExtensions().stream().noneMatch(extension -> extension.getType() == 49), "QUIC client must omit post_handshake_auth");
                if (firstHello == null) {
                    firstHello = hello;
                    KwikHandshakeCryptoReceiver.installForOptionalClientCertificate(connection, this, expectedLeaf);
                }
                latestHello = hello;
                super.received(hello, level);
            }

            @Override
            public void received(CertificateMessage certificate, ProtectionKeysType level) {
                assertEquals(ProtectionKeysType.Handshake, level);
                assertFalse(sawCertificate);
                assertEquals(expectedLeaf == null ? List.of() : List.of(expectedLeaf), certificate.getCertificateChain());
                sawCertificate = true;
                engine.transcript().recordClient(certificate);
            }

            @Override
            public void received(CertificateVerifyMessage verify, ProtectionKeysType level) throws TlsProtocolException {
                assertEquals(ProtectionKeysType.Handshake, level);
                var transcript = engine.transcript();
                assertTrue(sawCertificate);
                assertFalse(verifiedSignature);
                try {
                    verifySignature(verify, transcript.getClientHash(HandshakeType.certificate));
                } catch (GeneralSecurityException failure) {
                    throw new TlsProtocolException("Cannot verify client CertificateVerify", failure);
                }
                verifiedSignature = true;
                transcript.recordClient(verify);
            }

            @Override
            public void received(FinishedMessage message, ProtectionKeysType level) throws TlsProtocolException, IOException {
                if (!requestedCertificate) {
                    super.received(message, level);
                    return;
                }
                assertTrue(sawCertificate);
                assertEquals(expectedLeaf != null, verifiedSignature);
                engine.expectClientFinished(expectedLeaf == null ? HandshakeType.certificate : HandshakeType.certificate_verify);
                engine.transcript().recordClient(message);
                super.received(message, level);
                finished.complete(null);
            }
        };
    }

    private void verifySignature(CertificateVerifyMessage verify, byte[] transcript) throws GeneralSecurityException {
        assertNotNull(expectedLeaf);
        boolean rsa = expectedLeaf.getPublicKey().getAlgorithm().equals("RSA");
        assertEquals(rsa ? SignatureScheme.rsa_pss_rsae_sha256 : SignatureScheme.ecdsa_secp256r1_sha256, verify.getSignatureScheme());
        var signature = Signature.getInstance(rsa ? "RSASSA-PSS" : "SHA256withECDSA");
        if (rsa) {
            signature.setParameter(new PSSParameterSpec("SHA-256", "MGF1", MGF1ParameterSpec.SHA256, 32, 1));
        }
        signature.initVerify(expectedLeaf.getPublicKey());
        byte[] spaces = new byte[64];
        Arrays.fill(spaces, (byte) 0x20);
        signature.update(spaces);
        signature.update("TLS 1.3, client CertificateVerify".getBytes(StandardCharsets.US_ASCII));
        signature.update((byte) 0);
        signature.update(transcript);
        assertTrue(signature.verify(verify.getSignature()), "client CertificateVerify signature");
    }
}
