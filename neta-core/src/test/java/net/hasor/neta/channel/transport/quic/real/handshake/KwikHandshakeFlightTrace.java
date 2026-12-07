/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.nio.ByteBuffer;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import tech.kwik.agent15.handshake.CertificateMessage;
import tech.kwik.agent15.handshake.CertificateVerifyMessage;
import tech.kwik.agent15.handshake.FinishedMessage;
import tech.kwik.agent15.handshake.HandshakeMessage;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.frame.CryptoFrame;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.QuicPacket;

/** Observes TLS messages in Handshake CRYPTO that Kwik has sent over UDP. */
public class KwikHandshakeFlightTrace extends NullLogger {
    private static final int                CAPACITY               = 65536;
    private static final CertificateMessage EMPTY_CERTIFICATE      = new CertificateMessage((X509Certificate) null);
    private static final byte[]             EMPTY_CERTIFICATE_WIRE = EMPTY_CERTIFICATE.getBytes();

    private final CompletableFuture<Void> finished = new CompletableFuture<>();
    private final List<HandshakeMessage>  messages = new ArrayList<>();
    private       byte[]                  crypto;
    private       BitSet                  received;
    private       int                     nextMessage;

    @Override
    public synchronized void sent(Instant time, List<QuicPacket> packets) {
        if (this.finished.isDone()) {
            return;
        }
        try {
            for (var packet : packets) {
                if (packet.getEncryptionLevel() == EncryptionLevel.Handshake) {
                    for (var frame : packet.getFrames()) {
                        if (frame instanceof CryptoFrame fragment) {
                            receive(fragment);
                        }
                    }
                }
            }
            readMessages();
        } catch (Exception failure) {
            this.finished.completeExceptionally(failure);
        }
    }

    private void receive(CryptoFrame fragment) {
        long offset = fragment.getOffset();
        byte[] data = fragment.getStreamData();
        if (offset < 0 || offset > CAPACITY - data.length) {
            throw new IllegalArgumentException("Kwik Handshake CRYPTO exceeded the trace capacity");
        }
        if (this.crypto == null) {
            this.crypto = new byte[CAPACITY];
            this.received = new BitSet(CAPACITY);
        }
        int start = (int) offset;
        System.arraycopy(data, 0, this.crypto, start, data.length);
        this.received.set(start, start + data.length);
    }

    private void readMessages() throws Exception {
        if (this.received == null) {
            return;
        }
        int end = this.received.nextClearBit(this.nextMessage);
        while (end - this.nextMessage >= 4) {
            int offset = this.nextMessage;
            int length = 4 + (Byte.toUnsignedInt(this.crypto[offset + 1]) << 16 | Byte.toUnsignedInt(this.crypto[offset + 2]) << 8 | Byte.toUnsignedInt(this.crypto[offset + 3]));
            if (length > CAPACITY - offset) {
                throw new IllegalArgumentException("Kwik TLS handshake message exceeded the trace capacity");
            }
            if (length > end - offset) {
                return;
            }
            ByteBuffer message = ByteBuffer.wrap(this.crypto, offset, length).slice();
            switch (this.crypto[offset]) {
                case 11 -> {
                    // Agent15's decoder requires a certificate entry. Match the exact empty TLS vector.
                    var certificate = message.equals(ByteBuffer.wrap(EMPTY_CERTIFICATE_WIRE)) ? EMPTY_CERTIFICATE : CertificateMessage.parse(message);
                    this.messages.add(certificate);
                }
                case 15 -> this.messages.add(CertificateVerifyMessage.parse(message, length));
                case 20 -> {
                    this.messages.add(FinishedMessage.parse(message, length));
                    this.crypto = null;
                    this.received = null;
                    this.finished.complete(null);
                    return;
                }
                default -> {
                    // Other handshake messages still consume CRYPTO offsets.
                }
            }
            this.nextMessage += length;
        }
    }

    public synchronized List<HandshakeMessage> messages() {
        return List.copyOf(this.messages);
    }

    public List<HandshakeMessage> awaitFinished() throws InterruptedException, ExecutionException, TimeoutException {
        this.finished.get(3, TimeUnit.SECONDS);
        return messages();
    }
}
