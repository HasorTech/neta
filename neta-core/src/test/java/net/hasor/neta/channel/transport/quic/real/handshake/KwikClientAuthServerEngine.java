/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.util.List;
import tech.kwik.agent15.TlsConstants.HandshakeType;
import tech.kwik.agent15.TlsConstants.SignatureScheme;
import tech.kwik.agent15.alert.ErrorAlert;
import tech.kwik.agent15.engine.ServerMessageSender;
import tech.kwik.agent15.engine.TlsSessionRegistry;
import tech.kwik.agent15.engine.TlsStatusEventHandler;
import tech.kwik.agent15.engine.impl.KeyExchangeFactoryScanner;
import tech.kwik.agent15.engine.impl.TlsServerEngineImpl;
import tech.kwik.agent15.engine.impl.TlsState;
import tech.kwik.agent15.engine.impl.TranscriptHash;
import tech.kwik.agent15.extension.ServerPreSharedKeyExtension;
import tech.kwik.agent15.handshake.ClientHello;
import tech.kwik.agent15.handshake.HelloRetryRequest;
import tech.kwik.agent15.handshake.ServerHello;

/** Supplies Agent15's signing, Finished and key schedule with the client-authenticated transcript. */
public final class KwikClientAuthServerEngine extends TlsServerEngineImpl {
    private TranscriptHash transcript;
    private HandshakeType  clientFinishedContext;

    public KwikClientAuthServerEngine(List<X509Certificate> chain, PrivateKey key, List<SignatureScheme> schemes, ServerMessageSender sender, TlsStatusEventHandler handler, TlsSessionRegistry registry) {
        super(chain, key, schemes, sender, handler, registry, new KeyExchangeFactoryScanner());
    }

    void startTranscript(ClientHello first, HelloRetryRequest retry, ClientHello latest, ServerHello server) {
        if (server.getExtensions().stream().anyMatch(ServerPreSharedKeyExtension.class::isInstance)) {
            return;
        }
        var cipher = getSelectedCipher();
        transcript = new TranscriptHash(hashLength(cipher));
        if (retry != null) {
            transcript.recordHelloRetryRequest(first, retry);
        }
        transcript.record(latest);
        transcript.record(server);
        // Agent15 hands ServerHello to the sender before installing the ECDHE shared secret.
        state = new TlsState(transcript, keyLength(cipher), hashLength(cipher));
        state.computeEarlyTrafficSecret();
    }

    TranscriptHash transcript() {
        return transcript;
    }

    void expectClientFinished(HandshakeType lastMessage) {
        clientFinishedContext = lastMessage;
    }

    @Override
    protected byte[] computeSignature(byte[] hash, PrivateKey key, SignatureScheme scheme, boolean client) throws ErrorAlert {
        return super.computeSignature(transcript == null ? hash : transcript.getServerHash(HandshakeType.certificate), key, scheme, client);
    }

    @Override
    protected byte[] computeFinishedVerifyData(byte[] hash, byte[] secret) {
        if (transcript != null) {
            hash = clientFinishedContext == null ? transcript.getServerHash(HandshakeType.certificate_verify) : transcript.getClientHash(clientFinishedContext);
        }
        return super.computeFinishedVerifyData(hash, secret);
    }
}
