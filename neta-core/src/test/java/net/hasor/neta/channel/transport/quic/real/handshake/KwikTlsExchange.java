/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.quic.real.handshake;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.transport.quic.QuicChannel;
import net.hasor.neta.channel.transport.quic.QuicMessage;
import net.hasor.neta.codec.ssl.SslClientAuth;
import net.hasor.neta.codec.ssl.SslConfig;
import tech.kwik.agent15.TlsConstants.SignatureScheme;
import tech.kwik.agent15.handshake.CertificateVerifyMessage;
import tech.kwik.agent15.handshake.HandshakeMessage;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicStream;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.crypto.CryptoStream;
import tech.kwik.core.frame.ConnectionCloseFrame;
import tech.kwik.core.frame.CryptoFrame;
import tech.kwik.core.impl.KwikConnectionTestAccess;
import tech.kwik.core.impl.QuicConnectionImpl;
import tech.kwik.core.packet.InitialPacket;
import tech.kwik.core.packet.QuicPacket;
import tech.kwik.core.server.ApplicationProtocolConnection;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

final class KwikTlsExchange {
    private KwikTlsExchange() {
    }

    static final byte[] ECHO = "certificate-verify".getBytes(StandardCharsets.US_ASCII);

    static void verifySelectedIdentity(tech.kwik.core.QuicClientConnection peer, X509Certificate expected) throws Exception {
        var handshake = handshakeStream(peer);
        peer.connect();
        assertEquals(expected, peer.getServerCertificateChain().get(0));
        var stream = peer.createStream(true);
        stream.getOutputStream().write(ECHO);
        stream.getOutputStream().close();
        assertArrayEquals(ECHO, stream.getInputStream().readAllBytes());
        // Kwik signals connect inside its Finished handler, before appending Finished to its transcript.
        assertEquals(signatureScheme(expected.getPublicKey().getAlgorithm().equals("RSA")), certificateVerify(handshake.getTlsMessages()));
    }

    static final class CloseCodeTrace extends KwikHandshakeFlightTrace {
        final CompletableFuture<Long> code = new CompletableFuture<>();

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            for (var frame : packet.getFrames()) {
                if (frame instanceof ConnectionCloseFrame close && close.hasTransportError()) {
                    code.complete(close.getErrorCode());
                }
            }
        }
    }

    static ApplicationProtocolConnection echoInKwik(CompletableFuture<byte[]> kwikBytes) {
        return new ApplicationProtocolConnection() {
            @Override
            public void acceptPeerInitiatedStream(QuicStream stream) {
                try {
                    byte[] bytes = stream.getInputStream().readAllBytes();
                    stream.getOutputStream().write(bytes);
                    stream.getOutputStream().close();
                    kwikBytes.complete(bytes);
                } catch (IOException failure) {
                    kwikBytes.completeExceptionally(failure);
                }
            }
        };
    }

    static ProtoInitializer echoInNeta() {
        return ctx -> {
            var channel = (QuicChannel) ctx.getChannel();
            readSingleStream(channel, (stream, bytes) -> channel.sendData(QuicMessage.of(stream, ByteBuf.wrap(bytes), true)));
        };
    }

    static void readSingleStream(QuicChannel channel, BiConsumer<Long, byte[]> finished) {
        var received = new ByteArrayOutputStream();
        channel.subscribe(event -> {
            if (event.getData() instanceof QuicMessage message) {
                try {
                    if (message.content() != null) {
                        received.writeBytes(message.content().asByteArray());
                    }
                    if (message.isFin()) {
                        finished.accept(message.streamId(), received.toByteArray());
                    }
                } finally {
                    message.release();
                }
            }
        });
    }

    static CryptoStream handshakeStream(QuicConnection peer) {
        return KwikConnectionTestAccess.cryptoStream((QuicConnectionImpl) peer, EncryptionLevel.Handshake);
    }

    static SignatureScheme certificateVerify(List<HandshakeMessage> messages) {
        return messages.stream().filter(CertificateVerifyMessage.class::isInstance).map(CertificateVerifyMessage.class::cast).findFirst().orElseThrow().getSignatureScheme();
    }

    static SignatureScheme signatureScheme(boolean rsa) {
        return rsa ? SignatureScheme.rsa_pss_rsae_sha256 : SignatureScheme.ecdsa_secp256r1_sha256;
    }

    static SslConfig clientAuth(net.hasor.neta.codec.ssl.SslCertConfig original, SslClientAuth mode) {
        var ssl = new SslConfig();
        ssl.setAppProtocol(original.getAppProtocol());
        ssl.setPrivateKeyDirect(original.getPrivateKeyDirect());
        ssl.setCertChainDirect(original.getCertChainDirect());
        ssl.setTrustManagers(original.getTrustManagers());
        ssl.setClientAuth(mode);
        return ssl;
    }

    static class InitialHelloTrace extends KwikHandshakeFlightTrace {
        final CompletableFuture<ByteBuffer> message = new CompletableFuture<>();

        @Override
        public void received(Instant time, int datagram, QuicPacket packet) {
            if (packet instanceof InitialPacket) {
                for (var frame : packet.getFrames()) {
                    if (frame instanceof CryptoFrame crypto && crypto.getOffset() == 0) {
                        message.complete(ByteBuffer.wrap(crypto.getStreamData()));
                    }
                }
            }
        }
    }
}
