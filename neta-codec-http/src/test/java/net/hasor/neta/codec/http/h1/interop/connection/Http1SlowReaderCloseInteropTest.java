/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.connection;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.cobble.concurrent.future.Future;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.channel.transport.tcp.TcpSoConfig;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.http.BadMessageException;
import org.eclipse.jetty.http.HttpField;
import org.eclipse.jetty.http.HttpParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(name = "transport={0}, framing={1}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1SlowReaderCloseInteropTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (String transport : new String[] { "tcp", "TLSv1.2", "TLSv1.3" }) {
            for (String framing : new String[] { "http10", "fixed", "chunked" }) {
                cases.add(new Object[] { transport, framing });
            }
        }

        return cases;
    }

    private final String      transport;
    private final boolean     chunked;
    private final HttpVersion version;
    private final InteropTls  tls;

    public Http1SlowReaderCloseInteropTest(String transport, String framing) throws Exception {
        this.transport = transport;
        this.chunked = StringUtils.equals(framing, "chunked");
        this.version = StringUtils.equals(framing, "http10") ? HttpVersion.HTTP_1_0 : HttpVersion.HTTP_1_1;
        this.tls = StringUtils.equals(transport, "tcp") ? null : new InteropTls();
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void pausedPeerReceivesCompleteResponseBeforeClosure() throws Exception {
        checkSlowReader(false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void forceCloseDuringBlockedResponseReleasesPendingBody() throws Exception {
        checkSlowReader(true);
    }

    private void checkSlowReader(boolean force) throws Exception {
        byte[] body = new byte[256 * 1024 + 19];
        for (int i = 0; i < body.length; i++) {
            body[i] = (byte) (i * 31 + i / 257);
        }
        try (NetaServer server = new NetaServer(body); Socket peer = connect(server.port)) {
            peer.getOutputStream().write(("GET /slow " + this.version.text() + "\r\nHost: localhost\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
            peer.getOutputStream().flush();
            assertTrue(server.closeRequested.await(5, TimeUnit.SECONDS), "request did not reach Neta: " + server.errors);
            try {
                server.closed.get(200, TimeUnit.MILLISECONDS);
                fail("close completed while the peer receive window was blocked");
            } catch (TimeoutException expected) {
                assertFalse(server.closed.isDone());
            }

            assertTrue(server.channel.getSndBytes() > 0, "no response bytes reached the transport");
            assertTrue(server.channel.getSndBytes() < body.length, "fixture did not block the transport");
            if (force) {
                server.channel.closeNow();
                server.closed.get(5, TimeUnit.SECONDS);
            } else {
                Response parsed = new Response();
                HttpParser parser = new HttpParser(parsed);
                InputStream input = peer.getInputStream();
                byte[] bytes = new byte[8192];

                while (!parsed.complete) {
                    int count = input.read(bytes);
                    assertTrue(count > 0, "response ended early");
                    ByteBuffer data = ByteBuffer.wrap(bytes, 0, count);
                    parser.parseNext(data);
                    assertFalse(data.hasRemaining(), "unparsed response bytes");
                }

                assertArrayEquals(body, parsed.body.toByteArray());
                assertEquals(-1, input.read());
                server.closed.get(5, TimeUnit.SECONDS);
                assertTrue(server.errors.isEmpty(), server.errors.toString());
            }
            assertEquals(0, server.responseBody.refCnt());
        }
    }

    private Socket connect(int port) throws Exception {
        Socket peer = this.tls == null ? new Socket() : this.tls.clientContext.getSocketFactory().createSocket();
        try {
            peer.setReceiveBufferSize(8192);
            peer.connect(new InetSocketAddress("localhost", port), 5000);
            peer.setSoTimeout(10000);
            if (peer instanceof SSLSocket ssl) {
                ssl.setEnabledProtocols(new String[] { this.transport });
                SSLParameters parameters = ssl.getSSLParameters();
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                ssl.setSSLParameters(parameters);
                ssl.startHandshake();
                assertEquals(this.transport, ssl.getSession().getProtocol());
            }
            return peer;
        } catch (Exception | Error failure) {
            peer.close();
            throw failure;
        }
    }

    private final class NetaServer implements AutoCloseable {
        private final NetManager       manager        = new NetManager();
        private final CountDownLatch   closeRequested = new CountDownLatch(1);
        private final Queue<Throwable> errors         = new ConcurrentLinkedQueue<>();
        private final int              port;
        private       NetChannel       channel;
        private       Future<?>        closed;
        private       ByteBuf          responseBody;

        private NetaServer(byte[] body) throws Exception {
            ProtoConfig limits = new ProtoConfig();
            limits.setRcvSlotSize(1);
            limits.setSndSlotSize(1);
            TcpSoConfig config = TcpProvider.newConfig();
            config.setSoSndBuf(1024);
            config.setSwapSndBuf(65536);
            config.setSoWriteTimeoutMs(-1);
            config.setSndSlotSize(1);
            try {
                this.port = this.manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    if (tls != null) {
                        SslConfig ssl = tls.netaConfig(true, "http/1.1");
                        ssl.setProtocols(new String[] { transport });
                        ctx.addLast("tls", limits, new SslDuplex(ssl));
                    }

                    ctx.addLast("http", limits, new HttpServerDuplex());
                    ctx.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
                    ctx.addLastDecoder("respond", new ProtoHandler<FullHttpRequest, Object>() {
                        @Override
                        public void onInit(String name, int size, ProtoContext context) {
                            channel = (NetChannel) context.getChannel();
                            channel.subscribe(p -> !p.isSuccess(), SubscribeMode.SYNC, p -> errors.add(p.getError()));
                        }

                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) {
                            while (src.hasMore()) {
                                FullHttpRequest request = src.takeMessage();
                                try {
                                    assertFalse(request.isBad());
                                    responseBody = ByteBuf.wrap(body);
                                    FullHttpResponse response = new DefaultFullHttpResponse(version, HttpStatus.OK, responseBody);
                                    response.addHeader(HttpHeaderNames.CONNECTION, "close");
                                    response.addHeader(chunked ? HttpHeaderNames.TRANSFER_ENCODING : HttpHeaderNames.CONTENT_LENGTH, chunked ? "chunked" : Integer.toString(body.length));
                                    context.sendData(response).onFailed(f -> errors.add(f.getCause()));
                                    closed = context.getChannel().close();
                                    closeRequested.countDown();
                                } finally {
                                    request.release();
                                }
                            }
                            return ProtoStatus.Next;
                        }
                    });
                }, config).getListenPort();
            } catch (Exception | Error failure) {
                this.manager.shutdown();
                throw failure;
            }
        }

        @Override
        public void close() throws IOException {
            this.manager.shutdown();
            if (this.responseBody != null) {
                assertEquals(0, this.responseBody.refCnt());
            }
        }
    }

    private final class Response implements HttpParser.ResponseHandler {
        private final ByteArrayOutputStream body = new ByteArrayOutputStream();
        private       boolean               complete;

        @Override
        public int getHeaderCacheSize() {
            return 0;
        }

        @Override
        public boolean startResponse(org.eclipse.jetty.http.HttpVersion wireVersion, int status, String reason) {
            assertEquals(version.text(), wireVersion.asString());
            assertEquals(200, status);
            return false;
        }

        @Override
        public void parsedHeader(HttpField field) {
        }

        @Override
        public boolean headerComplete() {
            return false;
        }

        @Override
        public boolean content(ByteBuffer buffer) {
            byte[] bytes = new byte[buffer.remaining()];
            buffer.get(bytes);
            this.body.writeBytes(bytes);
            return false;
        }

        @Override
        public boolean contentComplete() {
            return false;
        }

        @Override
        public boolean messageComplete() {
            this.complete = true;
            return true;
        }

        @Override
        public void earlyEOF() {
            fail("Jetty rejected truncated response");
        }

        @Override
        public void badMessage(BadMessageException failure) {
            throw new AssertionError(failure);
        }
    }
}
