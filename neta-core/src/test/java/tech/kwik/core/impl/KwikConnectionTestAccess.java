/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package tech.kwik.core.impl;
import tech.kwik.agent15.engine.TlsEngine;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.crypto.ConnectionSecrets;
import tech.kwik.core.crypto.CryptoStream;
import tech.kwik.core.log.Logger;
import tech.kwik.core.send.SenderImpl;

/** Typed access to Kwik's protected connection components for the UDP test fixtures. */
public final class KwikConnectionTestAccess {
    private KwikConnectionTestAccess() {
    }

    public static CryptoStream cryptoStream(QuicConnectionImpl peer, EncryptionLevel level) {
        return peer.getCryptoStream(level);
    }

    public static void replaceCryptoStream(QuicConnectionImpl peer, EncryptionLevel level, CryptoStream stream) {
        peer.getCryptoStream(level);
        peer.cryptoStreams.set(level.ordinal(), stream);
    }

    public static SenderImpl sender(QuicConnectionImpl peer) {
        return peer.getSender();
    }

    public static TlsEngine tlsEngine(QuicConnectionImpl peer) {
        return peer.getTlsEngine();
    }

    public static ConnectionSecrets secrets(QuicConnectionImpl peer) {
        return peer.connectionSecrets;
    }

    public static VersionHolder version(QuicConnectionImpl peer) {
        return peer.quicVersion;
    }

    public static Logger logger(QuicConnectionImpl peer) {
        return peer.log;
    }

    public static boolean isHandshakeConfirmed(QuicConnectionImpl peer) {
        return peer.handshakeState == HandshakeState.Confirmed;
    }
}
