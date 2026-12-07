/*
 * Copyright 2008-2009 the original author or authors. Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.function.Function;
import tech.kwik.agent15.ProtectionKeysType;
import tech.kwik.agent15.TlsConstants.CipherSuite;
import tech.kwik.agent15.TlsConstants.NamedGroup;
import tech.kwik.agent15.TlsProtocolException;
import tech.kwik.agent15.engine.ServerMessageSender;
import tech.kwik.agent15.engine.TlsServerEngine;
import tech.kwik.agent15.engine.TlsStatusEventHandler;
import tech.kwik.agent15.extension.Extension;
import tech.kwik.agent15.handshake.*;

/** Delegates Agent15 server TLS behavior while allowing a test to intercept a typed event. */
public class KwikServerTlsEngine implements TlsServerEngine {
    private final TlsServerEngine engine;

    public KwikServerTlsEngine(TlsServerEngine engine) {
        this.engine = engine;
    }

    @Override
    public void addSupportedCiphers(List<CipherSuite> ciphers) {
        this.engine.addSupportedCiphers(ciphers);
    }

    @Override
    public void setSupportedGroups(List<NamedGroup> groups) {
        this.engine.setSupportedGroups(groups);
    }

    @Override
    public void setSelectedApplicationLayerProtocol(String alpn) {
        this.engine.setSelectedApplicationLayerProtocol(alpn);
    }

    @Override
    public void addServerExtensions(Extension extension) {
        this.engine.addServerExtensions(extension);
    }

    @Override
    public void setServerMessageSender(ServerMessageSender sender) {
        this.engine.setServerMessageSender(sender);
    }

    @Override
    public void setStatusHandler(TlsStatusEventHandler handler) {
        this.engine.setStatusHandler(handler);
    }

    @Override
    public void setSessionDataVerificationCallback(Function<ByteBuffer, Boolean> callback) {
        this.engine.setSessionDataVerificationCallback(callback);
    }

    @Override
    public CipherSuite getSelectedCipher() {
        return this.engine.getSelectedCipher();
    }

    @Override
    public List<Extension> getServerExtensions() {
        return this.engine.getServerExtensions();
    }

    @Override
    public void setSessionData(byte[] sessionData) {
        this.engine.setSessionData(sessionData);
    }

    @Override
    public void received(ClientHello message, ProtectionKeysType level) throws TlsProtocolException, IOException {
        this.engine.received(message, level);
    }

    @Override
    public void received(ServerHello message, ProtectionKeysType level) throws TlsProtocolException, IOException {
        this.engine.received(message, level);
    }

    @Override
    public void received(HelloRetryRequest message, ProtectionKeysType level) throws TlsProtocolException, IOException {
        this.engine.received(message, level);
    }

    @Override
    public void received(EncryptedExtensions message, ProtectionKeysType level) throws TlsProtocolException, IOException {
        this.engine.received(message, level);
    }

    @Override
    public void received(CertificateMessage message, ProtectionKeysType level) throws TlsProtocolException, IOException {
        this.engine.received(message, level);
    }

    @Override
    public void received(CertificateVerifyMessage message, ProtectionKeysType level) throws TlsProtocolException, IOException {
        this.engine.received(message, level);
    }

    @Override
    public void received(FinishedMessage message, ProtectionKeysType level) throws TlsProtocolException, IOException {
        this.engine.received(message, level);
    }

    @Override
    public void received(NewSessionTicketMessage message, ProtectionKeysType level) throws TlsProtocolException, IOException {
        this.engine.received(message, level);
    }

    @Override
    public void received(CertificateRequestMessage message, ProtectionKeysType level) throws TlsProtocolException, IOException {
        this.engine.received(message, level);
    }

    @Override
    public byte[] getClientEarlyTrafficSecret() {
        return this.engine.getClientEarlyTrafficSecret();
    }

    @Override
    public byte[] getClientHandshakeTrafficSecret() {
        return this.engine.getClientHandshakeTrafficSecret();
    }

    @Override
    public byte[] getServerHandshakeTrafficSecret() {
        return this.engine.getServerHandshakeTrafficSecret();
    }

    @Override
    public byte[] getClientApplicationTrafficSecret() {
        return this.engine.getClientApplicationTrafficSecret();
    }

    @Override
    public byte[] getServerApplicationTrafficSecret() {
        return this.engine.getServerApplicationTrafficSecret();
    }
}
