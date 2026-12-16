/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import net.hasor.cobble.ArrayUtils;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.codec.ssl.*;

final class Http2TlsSupport {
    private enum Phase {
        WAITING,
        READY,
        PREFACE_SENT,
        RENEGOTIATING,
        REJECTED
    }

    private Phase phase = Phase.WAITING;

    void attach(ProtoContext context) {
        context.rootContext(Http2TlsSupport.class, this);
    }

    boolean isReady(ProtoContext context) {
        if (this.phase == Phase.READY || this.phase == Phase.PREFACE_SENT) {
            return true;
        }
        if (this.phase == Phase.REJECTED) {
            return false;
        }

        SslContext ssl = context.context(SslContext.class);
        if (ssl == null) {
            return true;
        }
        if (!ssl.isReady()) {
            return false;
        }

        String protocol = ssl.getProtocol();
        if (!StringUtils.equalsIgnoreCase(SslProtocol.TLS_v1_2, protocol) && !StringUtils.equalsIgnoreCase(SslProtocol.TLS_v1_3, protocol)) {
            throw rejectTls(context, "HTTP/2 requires TLS 1.2 or later; negotiated " + protocol);
        }

        String application = ssl.getApplicationProtocol();
        if (!StringUtils.equals("h2", application)) {
            throw rejectTls(context, "HTTP/2 requires ALPN h2; negotiated " + application);
        }

        if (StringUtils.equalsIgnoreCase(SslProtocol.TLS_v1_2, protocol) && ssl instanceof SslContextBasic) {
            String cipher = prohibitedCipher(ssl);
            if (cipher != null) {
                throw rejectTls(context, "HTTP/2 default TLS profile cannot use " + cipher);
            }
        }

        this.phase = Phase.READY;
        return true;
    }

    private IllegalStateException rejectTls(ProtoContext context, String reason) {
        this.phase = Phase.REJECTED;
        context.getChannel().close();
        return new IllegalStateException(reason);
    }

    /** RFC 9113 Section 9.2.3: returns the negotiated cipher if prohibited by the default TLS profile. */
    static String prohibitedCipher(SslContext ssl) {
        String cipher = ssl.getCipherSuite();
        if (cipher == null || !Tls12CipherSuites.PROHIBITED.contains(cipher) || explicitlyConfigured(ssl, cipher)) {
            return null;
        }
        return cipher;
    }

    private static boolean explicitlyConfigured(SslContext ssl, String cipher) {
        return ssl.getConfig() instanceof SslConfig config && ArrayUtils.contains(config.getCiphers(), cipher);
    }

    private static final class Tls12CipherSuites {
        private static final Set<String> PROHIBITED = loadProhibitedCipherSuites();

        private static Set<String> loadProhibitedCipherSuites() {
            var suites = Objects.requireNonNull(Http2TlsSupport.class.getResourceAsStream("tls12-prohibited-cipher-suites.txt"), "missing HTTP/2 TLS 1.2 cipher suite registry");
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(suites, StandardCharsets.US_ASCII))) {
                return reader.lines().collect(Collectors.toUnmodifiableSet());
            } catch (IOException failure) {
                throw new ExceptionInInitializerError(failure);
            }
        }
    }

    void frameSent() {
        if (this.phase == Phase.READY) {
            this.phase = Phase.PREFACE_SENT;
        }
    }

    void handshakeStarted(ProtoContext context, SslHandshakeEvent event) throws Throwable {
        if (event.isInitial() || this.isRejected() || event.context() != context.context(SslContext.class)) {
            return;
        }
        if (this.phase != Phase.PREFACE_SENT) {
            this.phase = Phase.RENEGOTIATING;
            return;
        }

        rejectRenegotiation(context);
    }

    void receivedBeforeReady(ProtoContext context) throws Throwable {
        if (this.phase == Phase.RENEGOTIATING) {
            // HTTP/2 cannot begin inside the pre-preface renegotiation exception.
            rejectRenegotiation(context);
        }
    }

    private void rejectRenegotiation(ProtoContext context) throws Throwable {
        this.phase = Phase.REJECTED;
        Http2DecoderContent decoder = context.context(Http2DecoderContent.class);
        long lastAccepted = decoder == null ? 0 : decoder.lastEmittedStreamId();
        Http2GoawayEvent failure = new Http2GoawayEvent(0, lastAccepted, Http2ErrorCode.PROTOCOL_ERROR, null).remote(false);

        try {
            if (decoder != null) {
                decoder.failReceiving();
                decoder.recordSentGoaway(lastAccepted);
                decoder.publishEvent(context, Http2GoawayEvent.class, failure, true);
            } else {
                context.fireEventRcv(Http2GoawayEvent.class, failure);
            }
        } finally {
            // A restarted TLS handshake cannot carry application GOAWAY without being completed.
            context.getChannel().closeNow();
        }
    }

    boolean isRejected() {
        return this.phase == Phase.REJECTED;
    }
}
