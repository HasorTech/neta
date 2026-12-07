/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.security.cert.X509Certificate;
import java.util.Comparator;
import java.util.PriorityQueue;
import tech.kwik.agent15.ProtectionKeysType;
import tech.kwik.agent15.TlsProtocolException;
import tech.kwik.agent15.alert.InternalErrorAlert;
import tech.kwik.agent15.engine.MessageProcessor;
import tech.kwik.agent15.engine.TlsEngine;
import tech.kwik.agent15.engine.TlsMessageParser;
import tech.kwik.agent15.handshake.CertificateMessage;
import tech.kwik.agent15.handshake.HandshakeMessage;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.crypto.CryptoStream;
import tech.kwik.core.frame.CryptoFrame;
import tech.kwik.core.impl.KwikConnectionTestAccess;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.impl.Role;
import tech.kwik.core.impl.TransportError;
import tech.kwik.core.stream.ReceiveBufferImpl;
import tech.kwik.core.tls.QuicTransportParametersExtension;
import static tech.kwik.core.QuicConstants.TransportErrorCode.CRYPTO_BUFFER_EXCEEDED;

/** Bounded CRYPTO receive path for ClientHello and certificate variants beyond Kwik's default parser limits. */
public final class KwikHandshakeCryptoReceiver extends CryptoStream {
    private static final int                        LARGE_CERTIFICATE_LIMIT = 32 * 1024;
    private final        ProtectionKeysType         protection;
    private final        int                        bodyLimit;
    private final        ReceiveBufferImpl          buffer;
    private final        PriorityQueue<CryptoFrame> deferred                = new PriorityQueue<>(Comparator.comparingLong(CryptoFrame::getUpToOffset));
    private final        MessageProcessor           tls;
    private final        TlsMessageParser           parser;
    private final        ByteBuffer                 header                  = ByteBuffer.allocate(4);
    private              int                        deferredBytes;
    private              int                        bodyLength              = -1;
    private              int                        type;

    private KwikHandshakeCryptoReceiver(QuicConnectionImpl connection, Role role, EncryptionLevel level, TlsEngine tls, int bodyLimit, TlsMessageParser parser) {
        super(KwikConnectionTestAccess.version(connection), level, role, tls, KwikConnectionTestAccess.logger(connection), KwikConnectionTestAccess.sender(connection));
        this.tls = tls;
        this.protection = level == EncryptionLevel.Initial ? ProtectionKeysType.None : ProtectionKeysType.Handshake;
        this.bodyLimit = bodyLimit;
        this.buffer = new ReceiveBufferImpl(4 + bodyLimit + MAX_STREAM_GAP);
        this.parser = parser;
    }

    public static KwikHandshakeCryptoReceiver installForLargeServerCertificate(QuicConnectionImpl connection) {
        return install(connection, Role.Client, EncryptionLevel.Handshake, LARGE_CERTIFICATE_LIMIT);
    }

    public static void installForLargeClientHello(QuicConnectionImpl connection) {
        install(connection, Role.Server, EncryptionLevel.Initial, 7000);
    }

    @SuppressWarnings("removal") // Agent15 uses its legacy parser for QUIC transport parameter extensions.
    private static KwikHandshakeCryptoReceiver install(QuicConnectionImpl connection, Role role, EncryptionLevel level, int limit) {
        var parser = new TlsMessageParser((extension, context) -> {
            var version = KwikConnectionTestAccess.version(connection).getVersion();
            int code = Short.toUnsignedInt(extension.getShort(extension.position()));
            if (!QuicTransportParametersExtension.isCodepoint(version, code)) {
                return null;
            }
            return new QuicTransportParametersExtension(version).parse(extension, role == Role.Client ? Role.Server : Role.Client, KwikConnectionTestAccess.logger(connection));
        });
        var receiver = new KwikHandshakeCryptoReceiver(connection, role, level, KwikConnectionTestAccess.tlsEngine(connection), limit, parser);
        KwikConnectionTestAccess.replaceCryptoStream(connection, level, receiver);
        return receiver;
    }

    public static void installForOptionalClientCertificate(QuicConnectionImpl connection, TlsEngine tls, X509Certificate expectedLeaf) {
        var empty = new CertificateMessage((X509Certificate) null);
        var parser = new TlsMessageParser() {
            @Override
            public HandshakeMessage parseAndProcessHandshakeMessage(ByteBuffer message, MessageProcessor processor, ProtectionKeysType level) throws TlsProtocolException, IOException {
                // Agent15 requires a certificate entry. Recognize only the complete legal empty Certificate message.
                if (message.equals(ByteBuffer.wrap(empty.getBytes()))) {
                    message.position(message.limit());
                    processor.received(empty, level);
                    return empty;
                }
                return super.parseAndProcessHandshakeMessage(message, processor, level);
            }
        };
        int bodyLimit = expectedLeaf == null ? 100 : Math.max(100, new CertificateMessage(expectedLeaf).getBytes().length - 4);
        var receiver = new KwikHandshakeCryptoReceiver(connection, Role.Server, EncryptionLevel.Handshake, tls, bodyLimit, parser);
        KwikConnectionTestAccess.replaceCryptoStream(connection, EncryptionLevel.Handshake, receiver);
    }

    public boolean hasDeferredFrames() {
        return !this.deferred.isEmpty();
    }

    @Override
    public void add(CryptoFrame frame) throws TlsProtocolException, TransportError {
        if (!fitsWindow(frame)) {
            if (frame.getLength() > this.bodyLimit - this.deferredBytes) {
                throw new TransportError(CRYPTO_BUFFER_EXCEEDED);
            }
            this.deferredBytes += frame.getLength();
            this.deferred.add(frame);
            return;
        }

        this.buffer.add(frame);
        processMessages();
        while (!this.deferred.isEmpty() && fitsWindow(this.deferred.peek())) {
            var queued = this.deferred.remove();
            this.deferredBytes -= queued.getLength();
            this.buffer.add(queued);
            processMessages();
        }
    }

    private boolean fitsWindow(CryptoFrame frame) {
        long contiguous = this.buffer.readOffset() + this.buffer.bytesAvailable();
        return frame.getOffset() <= contiguous || frame.getUpToOffset() - contiguous <= MAX_STREAM_GAP;
    }

    private void processMessages() throws TlsProtocolException {
        while (true) {
            if (this.bodyLength < 0) {
                if (this.buffer.bytesAvailable() < 4) {
                    return;
                }
                this.header.clear();
                this.buffer.read(this.header);
                int descriptor = this.header.getInt(0);
                this.type = descriptor & 0xff000000;
                this.bodyLength = descriptor & 0x00ffffff;
                if (this.bodyLength > this.bodyLimit) {
                    throw new InternalErrorAlert("TLS message size too large: " + this.bodyLength);
                }
            }
            if (this.buffer.bytesAvailable() < this.bodyLength) {
                return;
            }
            var message = ByteBuffer.allocate(4 + this.bodyLength).putInt(this.type | this.bodyLength);
            this.buffer.read(message);
            this.bodyLength = -1;
            message.flip();
            try {
                this.parser.parseAndProcessHandshakeMessage(message, this.tls, this.protection);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
            if (message.hasRemaining()) {
                throw new IllegalStateException("TLS parser left handshake bytes unread");
            }
        }
    }
}
