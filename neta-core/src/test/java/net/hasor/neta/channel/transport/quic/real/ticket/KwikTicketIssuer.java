/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.ticket;
import java.io.IOException;
import java.net.DatagramSocket;
import java.security.KeyStore;
import java.util.Arrays;
import java.util.List;
import net.hasor.neta.channel.transport.quic.QuicTlsTestSupport;
import net.hasor.neta.codec.ssl.SslCertConfig;
import tech.kwik.agent15.TlsConstants;
import tech.kwik.agent15.engine.*;
import tech.kwik.agent15.engine.impl.KeyExchangeFactoryScanner;
import tech.kwik.agent15.engine.impl.TlsServerEngineImpl;
import tech.kwik.agent15.engine.impl.TlsSessionRegistryImpl;
import tech.kwik.agent15.engine.impl.TlsState;
import tech.kwik.agent15.extension.ClientHelloPreSharedKeyExtension.PskIdentity;
import tech.kwik.agent15.handshake.*;
import tech.kwik.core.QuicConnection.QuicVersion;
import tech.kwik.core.impl.Version;
import tech.kwik.core.log.Logger;
import tech.kwik.core.server.ServerConnector;
import tech.kwik.core.server.impl.KwikFixtureServer;

/** Configures ticket issuance while Kwik and Agent15 run UDP, TLS, and PSK binder verification. */
public final class KwikTicketIssuer {
    private final byte[]                        label;
    private final int                           ticketCount;
    private       List<NewSessionTicketMessage> issued = List.of();

    public KwikTicketIssuer(byte[] label, int ticketCount) {
        this.label = label == null ? null : label.clone();
        this.ticketCount = ticketCount;
    }

    public ServerConnector open(DatagramSocket socket, QuicVersion version, Logger log) throws Exception {
        var identity = QuicTlsTestSupport.serverConfig();
        var keys = KeyStore.getInstance("PKCS12");
        keys.load(null, null);
        keys.setKeyEntry("localhost", identity.getPrivateKeyDirect(), new char[0], identity.getCertChainDirect());
        var factory = new TicketEngineFactory(keys, identity);
        try {
            return new KwikFixtureServer(socket, Version.of(version), factory, log);
        } catch (RuntimeException failure) {
            factory.dispose();
            throw failure;
        }
    }

    public synchronized List<NewSessionTicketMessage> issued() {
        return this.issued;
    }

    private final class TicketEngineFactory extends TlsServerEngineFactory {
        private final TicketRegistry registry = new TicketRegistry();
        private final SslCertConfig  identity;

        private TicketEngineFactory(KeyStore keys, SslCertConfig identity) throws Exception {
            super(keys, "localhost", new char[0]);
            this.identity = identity;
        }

        @Override
        public TlsServerEngine createServerEngine(ServerMessageSender sender, TlsStatusEventHandler handler) {
            var engine = new TlsServerEngineImpl(List.of(this.identity.getCertChainDirect()), this.identity.getPrivateKeyDirect(), List.of(TlsConstants.SignatureScheme.rsa_pss_rsae_sha256), new TicketSender(sender), handler, this.registry, new KeyExchangeFactoryScanner());
            engine.addSupportedCiphers(List.of(TlsConstants.CipherSuite.TLS_AES_128_GCM_SHA256));
            return engine;
        }

        @Override
        public void dispose() {
            this.registry.shutdown();
            super.dispose();
        }
    }

    private final class TicketRegistry extends TlsSessionRegistryImpl {
        private byte[] originalIdentity;

        @Override
        public synchronized NewSessionTicketMessage createNewSessionTicketMessage(byte nonce, TlsConstants.CipherSuite cipher, TlsState state, String alpn, Long earlyDataSize, byte[] sessionData) {
            synchronized (KwikTicketIssuer.this) {
                if (!issued.isEmpty()) {
                    return null;
                }
                var first = super.createNewSessionTicketMessage(nonce, cipher, state, alpn, earlyDataSize, sessionData);
                if (label != null) {
                    this.originalIdentity = first.getTicket();
                    first = earlyDataSize == null ? new NewSessionTicketMessage(first.getTicketLifetime(), first.getTicketAgeAdd(), first.getTicketNonce(), label) : new NewSessionTicketMessage(first.getTicketLifetime(), first.getTicketAgeAdd(), first.getTicketNonce(), label, earlyDataSize);
                }
                issued = ticketCount == 1 ? List.of(first) : List.of(first, super.createNewSessionTicketMessage((byte) (nonce + 1), cipher, state, alpn, earlyDataSize, sessionData));
                return first;
            }
        }

        private synchronized PskIdentity lookupIdentity(PskIdentity identity) {
            if (this.originalIdentity != null && Arrays.equals(label, identity.getIdentity())) {
                return new PskIdentity(this.originalIdentity, identity.getObfuscatedTicketAge());
            }
            return identity;
        }

        @Override
        public Integer selectIdentity(List<PskIdentity> offered, TlsConstants.CipherSuite cipher) {
            return super.selectIdentity(offered.stream().map(this::lookupIdentity).toList(), cipher);
        }

        @Override
        public TlsSession useSession(PskIdentity selected) {
            return super.useSession(lookupIdentity(selected));
        }

        @Override
        public byte[] peekSessionData(PskIdentity selected) {
            return super.peekSessionData(lookupIdentity(selected));
        }
    }

    private final class TicketSender implements ServerMessageSender {
        private final ServerMessageSender peer;

        private TicketSender(ServerMessageSender peer) {
            this.peer = peer;
        }

        @Override
        public void send(ServerHello message) throws IOException {
            this.peer.send(message);
        }

        @Override
        public void send(HelloRetryRequest message) throws IOException {
            this.peer.send(message);
        }

        @Override
        public void send(EncryptedExtensions message) throws IOException {
            this.peer.send(message);
        }

        @Override
        public void send(CertificateMessage message) throws IOException {
            this.peer.send(message);
        }

        @Override
        public void send(CertificateVerifyMessage message) throws IOException {
            this.peer.send(message);
        }

        @Override
        public void send(FinishedMessage message) throws IOException {
            this.peer.send(message);
        }

        @Override
        public void send(NewSessionTicketMessage message) throws IOException {
            for (var ticket : issued()) {
                this.peer.send(ticket);
            }
        }
    }
}
