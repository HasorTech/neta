/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.connection;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLSocket;
import javax.servlet.AsyncContext;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslCloseNotifyEvent;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ParameterizedClass(name = "tls={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1HalfCloseInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean    secure;
    private final InteropTls tls;

    public Http1HalfCloseInteropTest(boolean secure) throws Exception {
        this.secure = secure;
        this.tls = secure ? new InteropTls() : null;
    }

    @Test
    public void netaAndJettySendAsynchronousResponseAfterClientHalfClose() throws Exception {
        for (String framework : new String[] { "Neta", "Jetty" }) {
            for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1 }) {
                try (Endpoint server = StringUtils.equals(framework, "Neta") ? new NetaEndpoint() : new JettyEndpoint(); Socket raw = new Socket()) {
                    try (Socket client = connect(raw, server.port())) {
                        client.getOutputStream().write(("GET /async " + version.text() + "\r\nHost: localhost\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                        client.getOutputStream().flush();
                        Exchange exchange = server.request().get(5, TimeUnit.SECONDS);
                        client.shutdownOutput();
                        server.awaitInputEnd();
                        exchange.respond();
                        String response = new String(client.getInputStream().readAllBytes(), StandardCharsets.US_ASCII);
                        assertTrue(response.startsWith("HTTP/1.0 200") || response.startsWith("HTTP/1.1 200"), framework + ": " + response);
                        assertTrue(response.endsWith("\r\n\r\nafter-eof"), framework + ": " + response);
                    }
                }
            }
        }
    }

    @Test
    public void pendingResponseDoesNotPreventCloseAfterBothDirectionsEnd() throws Exception {
        for (boolean outputFirst : new boolean[] { false, true }) {
            try (NetaEndpoint server = new NetaEndpoint(); Socket raw = new Socket()) {
                try (Socket client = connect(raw, server.port())) {
                    client.getOutputStream().write("GET /pending HTTP/1.1\r\nHost: localhost\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                    client.getOutputStream().flush();
                    // Leave the request unanswered. Neither side can produce a response after both FINs.
                    server.request().get(5, TimeUnit.SECONDS);
                    CompletableFuture<Void> closed = new CompletableFuture<>();
                    server.channel.onClose(ch -> closed.complete(null));
                    if (outputFirst) {
                        server.channel.shutdownOutput().get(5, TimeUnit.SECONDS);
                        client.shutdownOutput();
                    } else {
                        client.shutdownOutput();
                        server.awaitInputEnd();
                        server.channel.shutdownOutput().get(5, TimeUnit.SECONDS);
                    }
                    closed.get(5, TimeUnit.SECONDS);
                }
            }
        }
    }

    private Socket connect(Socket raw, int port) throws Exception {
        raw.connect(new InetSocketAddress("127.0.0.1", port), 5000);
        raw.setSoTimeout(5000);
        if (!this.secure) {
            return raw;
        }

        SSLSocket ssl = (SSLSocket) this.tls.clientContext.getSocketFactory().createSocket(raw, "localhost", port, false);
        ssl.setEnabledProtocols(new String[] { "TLSv1.3" });
        javax.net.ssl.SSLParameters parameters = ssl.getSSLParameters();
        parameters.setEndpointIdentificationAlgorithm("HTTPS");
        ssl.setSSLParameters(parameters);
        ssl.startHandshake();
        return ssl;
    }

    private interface Exchange {
        void respond() throws Exception;
    }

    private interface Endpoint extends AutoCloseable {
        int port();

        CompletableFuture<Exchange> request();

        default void awaitInputEnd() throws Exception {
        }

        @Override
        void close() throws Exception;
    }

    private final class NetaEndpoint implements Endpoint {
        private final NetManager                  manager  = new NetManager();
        private final CompletableFuture<Exchange> request  = new CompletableFuture<>();
        private final CompletableFuture<Void>     inputEnd = new CompletableFuture<>();
        private final NetListen                   listener;
        private       NetChannel                  channel;

        private NetaEndpoint() throws Exception {
            this.listener = this.manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                ctx.addLastDecoder("input-observer", new ProtoHandler<ByteBuf, ByteBuf>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<ByteBuf> dst) {
                        while (src.hasMore() && dst.hasSlot()) {
                            dst.offerMessage(src.takeMessage());
                        }
                        return ProtoStatus.Next;
                    }

                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getData() instanceof SoInputCloseEvent || event.getEventType() == SslCloseNotifyEvent.class) {
                            inputEnd.complete(null);
                        }
                        return true;
                    }
                });
                if (secure) {
                    ctx.addLast("ssl", new SslDuplex(tls.netaConfig(true, "http/1.1")));
                }

                ctx.addLast("http", new HttpServerDuplex());
                ctx.addLastDecoder("aggregate", new HttpRequestAggregator());
                ctx.addLastDecoder("application", new ProtoHandler<FullHttpRequest, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            FullHttpRequest message = src.takeMessage();
                            HttpVersion version = message.protocolVersion();
                            message.release();
                            channel = (NetChannel) context.getChannel();
                            request.complete(() -> {
                                assertFalse(channel.isClose(), "half-close canceled the request");
                                FullHttpResponse response = new DefaultFullHttpResponse(version, HttpStatus.OK, ascii("after-eof"));
                                response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "9");
                                response.addHeader(HttpHeaderNames.CONNECTION, "close");
                                channel.sendData(response).get(5, TimeUnit.SECONDS);
                                channel.close();
                            });
                        }
                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig());
        }

        @Override
        public int port() {
            return this.listener.getListenPort();
        }

        @Override
        public CompletableFuture<Exchange> request() {
            return this.request;
        }

        @Override
        public void awaitInputEnd() throws Exception {
            this.inputEnd.get(5, TimeUnit.SECONDS);
        }

        @Override
        public void close() throws Exception {
            this.manager.shutdown();
        }
    }

    private final class JettyEndpoint implements Endpoint {
        private final Server                      server  = new Server();
        private final ServerConnector             connector;
        private final CompletableFuture<Exchange> request = new CompletableFuture<>();

        private JettyEndpoint() throws Exception {
            if (secure) {
                SslContextFactory.Server ssl = new SslContextFactory.Server();
                ssl.setSslContext(tls.serverContext);
                this.connector = new ServerConnector(this.server, new SslConnectionFactory(ssl, "http/1.1"), new HttpConnectionFactory());
            } else {
                this.connector = new ServerConnector(this.server);
            }
            this.connector.setHost("127.0.0.1");
            this.connector.setPort(0);
            this.server.addConnector(this.connector);
            this.server.setHandler(new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest input, HttpServletResponse response) {
                    AsyncContext async = input.startAsync();
                    async.setTimeout(5000);
                    base.setHandled(true);
                    request.complete(() -> {
                        response.setStatus(200);
                        response.setContentLength(9);
                        response.setHeader("Connection", "close");
                        response.getOutputStream().write("after-eof".getBytes(StandardCharsets.US_ASCII));
                        async.complete();
                    });
                }
            });

            this.server.start();
        }

        @Override
        public int port() {
            return this.connector.getLocalPort();
        }

        @Override
        public CompletableFuture<Exchange> request() {
            return this.request;
        }

        @Override
        public void close() throws Exception {
            this.server.stop();
            this.server.join();
        }
    }
}
