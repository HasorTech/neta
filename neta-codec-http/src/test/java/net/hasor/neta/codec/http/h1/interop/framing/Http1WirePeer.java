/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.framing;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLSocket;
import net.hasor.neta.codec.http.real.InteropTls;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

final class Http1WirePeer implements AutoCloseable {
    private final    ServerSocket    listener = new ServerSocket();
    private final    ExecutorService executor = Executors.newSingleThreadExecutor();
    private final    Future<?>       exchange;
    private final    boolean         secure;
    private volatile Socket          accepted;

    enum CloseMode {
        NORMAL,
        ABRUPT,
        OUTPUT_ONLY
    }

    Http1WirePeer(InteropTls tls, String wire) throws IOException {
        this(tls, wire, CloseMode.NORMAL, false);
    }

    Http1WirePeer(InteropTls tls, String wire, CloseMode closeMode) throws IOException {
        this(tls, wire, closeMode, false);
    }

    Http1WirePeer(InteropTls tls, String wire, CloseMode closeMode, boolean byteWrites) throws IOException {
        this(tls, wire, closeMode, byteWrites, null);
    }

    Http1WirePeer(InteropTls tls, String wire, CloseMode closeMode, boolean byteWrites, String tlsVersion) throws IOException {
        this.secure = tls != null;
        this.listener.bind(new InetSocketAddress("127.0.0.1", 0));
        this.listener.setSoTimeout(5000);
        this.exchange = this.executor.submit(() -> {
            try (Socket raw = this.listener.accept()) {
                this.accepted = raw;
                raw.setSoTimeout(5000);
                Socket peer = raw;
                if (this.secure) {
                    SSLSocket ssl = (SSLSocket) tls.serverContext.getSocketFactory().createSocket(raw, "localhost", raw.getPort(), false);
                    ssl.setUseClientMode(false);
                    if (tlsVersion != null) {
                        ssl.setEnabledProtocols(new String[] { tlsVersion });
                    }
                    ssl.startHandshake();
                    if (tlsVersion != null) {
                        assertEquals(tlsVersion, ssl.getSession().getProtocol());
                    }
                    peer = ssl;
                }

                try (Socket connection = peer) {
                    InputStream input = connection.getInputStream();
                    int matched = 0;
                    int received = 0;
                    byte[] end = { '\r', '\n', '\r', '\n' };

                    while (matched < end.length) {
                        int value = input.read();
                        if (value < 0 || ++received > 16384) {
                            throw new IOException("request headers not received");
                        }

                        matched = value == end[matched] ? matched + 1 : value == '\r' ? 1 : 0;
                    }

                    byte[] payload = wire.getBytes(StandardCharsets.ISO_8859_1);
                    if (byteWrites) {
                        // Separate JSSE application writes; TCP may still coalesce them.
                        for (byte value : payload) {
                            connection.getOutputStream().write(value);
                            connection.getOutputStream().flush();
                        }
                    } else {
                        connection.getOutputStream().write(payload);
                    }
                    connection.getOutputStream().flush();

                    if (closeMode == CloseMode.ABRUPT) {
                        raw.close();
                    } else if (closeMode == CloseMode.OUTPUT_ONLY) {
                        connection.shutdownOutput();
                        if (this.secure) {
                            assertFalse(raw.isOutputShutdown(), "TLS close_notify must not send TCP FIN in this fixture");
                        }
                        assertEquals(-1, input.read(), "client did not finish its input");
                    }
                }
                return null;
            }
        });
    }

    int port() {
        return this.listener.getLocalPort();
    }

    String url() {
        return (this.secure ? "https" : "http") + "://127.0.0.1:" + port() + "/wire";
    }

    void await() throws Exception {
        this.exchange.get(5, TimeUnit.SECONDS);
    }

    @Override
    public void close() throws IOException {
        try {
            this.listener.close();
            if (this.accepted != null) {
                this.accepted.close();
            }
        } finally {
            this.executor.shutdownNow();
        }
    }
}
