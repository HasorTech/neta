/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.upgrade;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.Queue;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslContext;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.Connection;
import org.eclipse.jetty.client.api.Request;
import org.eclipse.jetty.client.api.Response;
import org.eclipse.jetty.client.http.HttpConnectionOverHTTP;
import org.eclipse.jetty.io.AbstractConnection;
import org.eclipse.jetty.io.EndPoint;
import org.eclipse.jetty.util.BufferUtil;
import org.eclipse.jetty.util.Callback;
import org.eclipse.jetty.util.Promise;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "tls={0}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1ConnectInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { false }, new Object[] { true });
    }

    private final boolean    secure;
    private final InteropTls tls;

    public Http1ConnectInteropTest(boolean secure) throws Exception {
        this.secure = secure;
        this.tls = secure ? new InteropTls() : null;
    }

    @Test
    public void jettyClientSwitchesFromConnectToNetaTunnelForBothHttpVersions() throws Exception {
        NetManager neta = new NetManager();
        Queue<Throwable> errors = new ConcurrentLinkedQueue<>();
        AtomicInteger requests = new AtomicInteger();
        SslContextFactory.Client ssl = new SslContextFactory.Client();
        if (this.secure) {
            ssl.setSslContext(this.tls.clientContext);
        }
        HttpClient client = new HttpClient(ssl);
        client.setConnectTimeout(5000);
        try {
            NetListen listener = neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                if (this.secure) {
                    ctx.addLast("ssl", new SslDuplex(this.tls.netaConfig(true, "http/1.1")));
                }

                ctx.addLast("http", new HttpServerDuplex());
                ctx.addLastDecoder("aggregate", new HttpRequestAggregator());
                ctx.addLastDecoder("tunnel", new ProtoHandler<HttpObject, Object>() {
                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) throws Throwable {
                        while (src.hasMore()) {
                            HttpObject object = src.takeMessage();
                            try {
                                if (object instanceof FullHttpRequest request) {
                                    assertEquals(HttpMethod.CONNECT, request.method());
                                    assertEquals("target.example:443", request.uri());
                                    if (secure) {
                                        assertTrue(context.context(SslContext.class).isReady());
                                    }
                                    requests.incrementAndGet();
                                    FullHttpResponse response = new DefaultFullHttpResponse(request.protocolVersion(), HttpStatus.OK, ascii("unused"));
                                    response.addHeader(HttpHeaderNames.CONTENT_LENGTH, "6");
                                    response.addHeader(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
                                    context.sendEncoded(new Object[] { response, DefaultHttpByteBuf.newInstance(ascii("ready\n"), 0) }).onFailed(failed -> {
                                        errors.add(failed.getCause());
                                        context.getChannel().closeNow();
                                    });
                                } else {
                                    assertInstanceOf(HttpByteBuf.class, object);
                                    assertTrue(context.rootContext(HttpContext.class).isTransparentMode());
                                    HttpByteBuf raw = (HttpByteBuf) object;
                                    context.sendData(DefaultHttpByteBuf.newInstance(raw.transferContent(), 0)).onFailed(failed -> {
                                        errors.add(failed.getCause());
                                        context.getChannel().closeNow();
                                    });
                                }
                            } catch (Throwable e) {
                                errors.add(e);
                                throw e;
                            } finally {
                                object.release();
                            }
                        }
                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig());
            client.start();
            for (org.eclipse.jetty.http.HttpVersion version : new org.eclipse.jetty.http.HttpVersion[] { org.eclipse.jetty.http.HttpVersion.HTTP_1_0, org.eclipse.jetty.http.HttpVersion.HTTP_1_1 }) {
                Promise.Completable<Connection> connectionPromise = new Promise.Completable<>();
                String scheme = this.secure ? "https" : "http";
                client.getDestination(scheme, "127.0.0.1", listener.getListenPort()).newConnection(connectionPromise);
                HttpConnectionOverHTTP connection = (HttpConnectionOverHTTP) connectionPromise.get(5, TimeUnit.SECONDS);
                EndPoint endPoint = connection.getEndPoint();
                TunnelConnection tunnel = new TunnelConnection(endPoint, client.getExecutor(), errors);

                try {
                    Request request = client.newRequest(scheme + "://127.0.0.1:" + listener.getListenPort()).version(version).method("CONNECT").path("target.example:443").timeout(5, TimeUnit.SECONDS);
                    request.onResponseContent((response, content) -> errors.add(new AssertionError("tunnel bytes exposed as HTTP response content")));
                    CompletableFuture<Response> connected = new CompletableFuture<>();
                    connection.send(request, result -> {
                        if (result.isFailed()) {
                            connected.completeExceptionally(result.getFailure());
                            return;
                        }
                        try {
                            // Upgrade in Jetty's completion callback so any coalesced bytes transfer atomically.
                            endPoint.upgrade(tunnel);
                            connected.complete(result.getResponse());
                        } catch (Throwable e) {
                            connected.completeExceptionally(e);
                        }
                    });
                    Response response = connected.get(5, TimeUnit.SECONDS);
                    assertEquals(200, response.getStatus());
                    assertNull(response.getHeaders().get("Content-Length"));
                    assertNull(response.getHeaders().get("Transfer-Encoding"));
                    assertEquals("ready", tunnel.readLine());
                    for (String payload : new String[] { "ping", "GET /still-a-tunnel HTTP/1.1", "binary\u0000payload" }) {
                        tunnel.writeLine(payload);
                        assertEquals(payload, tunnel.readLine());
                    }
                    assertTrue(errors.isEmpty(), errors.toString());
                } finally {
                    tunnel.closeLocally();
                }
            }

            assertEquals(2, requests.get());
            assertTrue(errors.isEmpty(), errors.toString());
        } finally {
            try {
                client.stop();
            } finally {
                neta.shutdown();
            }
        }
    }

    private static final class TunnelConnection extends AbstractConnection implements org.eclipse.jetty.io.Connection.UpgradeTo {
        private final    Queue<Throwable>      errors;
        private final    BlockingQueue<String> lines   = new LinkedBlockingQueue<>();
        private final    StringBuilder         partial = new StringBuilder();
        private volatile boolean               closing;

        private TunnelConnection(EndPoint endPoint, Executor executor, Queue<Throwable> errors) {
            super(endPoint, executor);
            this.errors = errors;
        }

        @Override
        public void onUpgradeTo(ByteBuffer buffer) {
            this.accept(buffer);
        }

        @Override
        public void onOpen() {
            super.onOpen();
            this.fillInterested();
        }

        @Override
        public void onFillable() {
            try {
                ByteBuffer buffer = BufferUtil.allocate(8192);
                int read;
                while ((read = this.getEndPoint().fill(buffer)) > 0) {
                    this.accept(buffer);
                }
                if (read < 0) {
                    this.getEndPoint().close();
                } else {
                    this.fillInterested();
                }
            } catch (Throwable e) {
                if (!this.closing || !(e instanceof org.eclipse.jetty.io.EofException || e instanceof java.nio.channels.ClosedChannelException)) {
                    this.errors.add(e);
                }
                this.getEndPoint().close();
            }
        }

        private void closeLocally() {
            this.closing = true;
            this.getEndPoint().close();
        }

        private void accept(ByteBuffer buffer) {
            while (buffer.hasRemaining()) {
                char value = (char) (buffer.get() & 0xff);
                if (value == '\n') {
                    this.lines.add(this.partial.toString());
                    this.partial.setLength(0);
                } else {
                    this.partial.append(value);
                }
            }
        }

        private String readLine() throws InterruptedException {
            String line = this.lines.poll(5, TimeUnit.SECONDS);
            assertNotNull(line, "tunnel stalled: " + this.errors);
            return line;
        }

        private void writeLine(String value) throws Exception {
            CompletableFuture<Void> sent = new CompletableFuture<>();
            this.getEndPoint().write(Callback.from(() -> sent.complete(null), sent::completeExceptionally), ByteBuffer.wrap((value + "\n").getBytes(StandardCharsets.US_ASCII)));
            sent.get(5, TimeUnit.SECONDS);
        }
    }
}
