/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.net.Socket;
import java.util.Arrays;
import java.util.Collection;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.ServletTestTransport;
import net.hasor.nhttp.server.WebSocketHandler;
import net.hasor.nhttp.server.WebSocketSession;
import okhttp3.internal.ws.WebSocketReader;
import okhttp3.internal.ws.WebSocketWriter;
import okio.BufferedSink;
import okio.BufferedSource;
import okio.ByteString;
import okio.Okio;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0}", quoteTextArguments = false)
@MethodSource("parameters")
public class WebSocketPingInteropTest {
    private static ServletInteropTls tls;
    private final  String            transport;

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { "TCP" }, new Object[] { "TLSv1.2" }, new Object[] { "TLSv1.3" });
    }

    public WebSocketPingInteropTest(String transport) {
        this.transport = transport;
    }

    @BeforeAll
    public static void trust() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativeOkHttpFramesPreservePingPayloadAfterHttp1Upgrade() throws Exception {
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        NetaHttpServer server = new NetaHttpServer();

        server.addWebSocket("/ping", new WebSocketHandler() {
            @Override
            public void onMessage(WebSocketSession session, String message) {
                try {
                    session.sendText(message);
                } catch (IOException failure) {
                    throw new AssertionError(failure);
                }
            }
        });

        if (secure) {
            SslConfig config = new SslConfig();
            config.setSslContext(tls.server);
            config.setProtocols(new String[] { this.transport });
            server.ssl(config);
        }

        try {
            NetListen listener = ServletTestTransport.start(server, secure);
            try (Socket socket = secure ? tls.client.getSocketFactory().createSocket("localhost", listener.getListenPort()) : new Socket("localhost", listener.getListenPort())) {
                socket.setSoTimeout(5000);
                if (secure) {
                    SSLSocket ssl = (SSLSocket) socket;
                    SSLParameters parameters = ssl.getSSLParameters();
                    parameters.setProtocols(new String[] { this.transport });
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    parameters.setApplicationProtocols(new String[] { "http/1.1" });
                    ssl.setSSLParameters(parameters);
                    ssl.startHandshake();
                    assertEquals(this.transport, ssl.getSession().getProtocol());
                }
                BufferedSource source = Okio.buffer(Okio.source(socket));
                BufferedSink sink = Okio.buffer(Okio.sink(socket));
                // A raw opening request; subsequent frames are generated and checked by OkHttp.
                sink.writeUtf8("GET /ping HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n").flush();

                assertTrue(source.readUtf8LineStrict().startsWith("HTTP/1.1 101 "));
                boolean accepted = false;
                String header;
                while (StringUtils.isNotEmpty((header = source.readUtf8LineStrict()))) {
                    if (StringUtils.equalsIgnoreCase(header, "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")) {
                        accepted = true;
                    }
                }
                assertTrue(accepted, "opening accept value");
                ObservedFrames observed = new ObservedFrames();

                try (WebSocketWriter writer = new WebSocketWriter(true, sink, new Random(11), false, false, 0); WebSocketReader reader = new WebSocketReader(true, source, observed, false, false)) {
                    for (int length : new int[] { 0, 1, 125 }) {
                        byte[] bytes = new byte[length];
                        for (int i = 0; i < length; i++)
                            bytes[i] = (byte) (i * 67 + 255);
                        ByteString payload = ByteString.of(bytes);
                        observed.pong = null;
                        writer.writePing(payload);
                        reader.processNextFrame();
                        assertEquals(payload, observed.pong, "PONG payload length=" + length);
                        writer.writePong(payload);
                        observed.message = null;
                        writer.writeMessageFrame(1, ByteString.encodeUtf8("after pong"));
                        reader.processNextFrame();
                        assertEquals("after pong", observed.message, "unsolicited PONG must not produce another control frame");
                    }
                    writer.writeClose(1000, null);
                    reader.processNextFrame();
                    assertEquals(Integer.valueOf(1000), observed.close);
                }
            }
        } finally {
            server.stop();
        }
    }

    private static final class ObservedFrames implements WebSocketReader.FrameCallback {
        private ByteString pong;
        private String     message;
        private Integer    close;

        @Override
        public void onReadMessage(String message) {
            this.message = message;
        }

        @Override
        public void onReadMessage(ByteString message) {
            fail("unexpected binary frame");
        }

        @Override
        public void onReadPing(ByteString payload) {
            fail("unexpected ping");
        }

        @Override
        public void onReadPong(ByteString payload) {
            this.pong = payload;
        }

        @Override
        public void onReadClose(int code, String reason) {
            this.close = code;
        }
    }
}
