/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h1.interop.framing;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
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

@ParameterizedClass(name = "tls13={0}, oneSlot={1}, first={2}", quoteTextArguments = false, autoCloseArguments = false)
@MethodSource("parameters")
public class Http1TruncatedPipelineInteropTest extends AbstractHttpTest {
    public static Collection<Object[]> parameters() {
        List<Object[]> result = new ArrayList<>();
        for (boolean secure : new boolean[] { false, true }) {
            for (boolean oneSlot : new boolean[] { false, true }) {
                for (String version : new String[] { "HTTP/1.0", "HTTP/1.1" }) {
                    result.add(new Object[] { secure, oneSlot, version });
                }
            }
        }

        return result;
    }

    private final boolean secure;
    private final boolean oneSlot;
    private final String  firstVersion;

    public Http1TruncatedPipelineInteropTest(boolean secure, boolean oneSlot, String firstVersion) {
        this.secure = secure;
        this.oneSlot = oneSlot;
        this.firstVersion = firstVersion;
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void truncatedBodyDoesNotCancelTheEarlierResponse() throws Exception {
        verify("Content-Length: 8\r\n\r\nabc");
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void truncatedHeaderDoesNotCancelTheEarlierResponse() throws Exception {
        verify("X-Unfinished: value");
    }

    @Test
    @Timeout(value = 20000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void truncatedBodyWaitsForBlockedMiddlewareThenResumes() throws Exception {
        verify("Content-Length: 8\r\n\r\nabc", true);
    }

    private void verify(String suffix) throws Exception {
        this.verify(suffix, false);
    }

    private void verify(String suffix, boolean blocked) throws Exception {
        InteropTls tls = this.secure ? new InteropTls() : null;
        NetManager manager = new NetManager();
        LinkedBlockingQueue<FullHttpRequest> requests = new LinkedBlockingQueue<>();
        Queue<Throwable> errors = new ConcurrentLinkedQueue<>();
        AtomicReference<NetChannel> accepted = new AtomicReference<>();
        CountDownLatch inputEnded = new CountDownLatch(1);
        PrefixGate gate = new PrefixGate();

        try {
            int port = manager.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                ProtoConfig limits = new ProtoConfig();
                if (this.oneSlot) {
                    limits.setRcvSlotSize(1);
                    limits.setSndSlotSize(1);
                }
                if (tls != null) {
                    SslConfig ssl = tls.netaConfig(true, "http/1.1");
                    ssl.setProtocols(new String[] { "TLSv1.3" });
                    ctx.addLast("tls", limits, new SslDuplex(ssl));
                }

                ctx.addLast("http", limits, new HttpServerDuplex() {
                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event, boolean isRcv) throws Throwable {
                        boolean propagate = super.onEvent(context, event, isRcv);
                        if (isRcv && event.getData() instanceof SoInputCloseEvent) {
                            inputEnded.countDown();
                        }
                        return propagate;
                    }
                });
                if (blocked) {
                    ProtoConfig gateLimit = new ProtoConfig();
                    gateLimit.setRcvSlotSize(8);
                    ctx.addLastDecoder("gate", gateLimit, gate);
                }
                ctx.addLastDecoder("aggregate", limits, new HttpRequestAggregator());
                ctx.addLastDecoder("application", (ProtoHandler<FullHttpRequest, Object>) (context, src, dst) -> {
                    accepted.set((NetChannel) context.getChannel());
                    while (src.hasMore()) {
                        requests.add(src.takeMessage());
                    }

                    return ProtoStatus.Next;
                });
                ctx.getChannel().subscribe(p -> !p.isSuccess(), SubscribeMode.SYNC, p -> errors.add(p.getError()));
            }, TcpProvider.newConfig()).getListenPort();
            try (Socket peer = tls == null ? new Socket() : tls.clientContext.getSocketFactory().createSocket()) {
                peer.connect(new InetSocketAddress("localhost", port), 5000);
                peer.setSoTimeout(5000);
                if (peer instanceof SSLSocket ssl) {
                    ssl.setEnabledProtocols(new String[] { "TLSv1.3" });
                    SSLParameters parameters = ssl.getSSLParameters();
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    ssl.setSSLParameters(parameters);
                    ssl.startHandshake();
                }
                peer.getOutputStream().write(("GET /first " + this.firstVersion + "\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n" + "POST /second HTTP/1.1\r\nHost: localhost\r\n" + suffix).getBytes(StandardCharsets.US_ASCII));
                peer.getOutputStream().flush();

                FullHttpRequest first = requests.poll(5, TimeUnit.SECONDS);
                assertNotNull(first, "earlier valid request was lost");
                try {
                    assertEquals("/first", first.uri());
                } finally {
                    first.release();
                }
                peer.shutdownOutput();
                assertTrue(inputEnded.await(5, TimeUnit.SECONDS), "HTTP did not observe EOF");
                if (blocked) {
                    assertTrue(gate.waiting.await(5, TimeUnit.SECONDS), "second request did not reach the middleware queue");
                }
                peer.setSoTimeout(100);
                try {
                    fail("response overtook the earlier request, or EOF closed it: " + peer.getInputStream().read());
                } catch (SocketTimeoutException expected) {
                    // The application deliberately has not sent the first response.
                } finally {
                    peer.setSoTimeout(5000);
                }
                FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, ascii("first"));
                response.setHeader(HttpHeaderNames.CONTENT_LENGTH, "5");
                accepted.get().sendData(response).get(5, TimeUnit.SECONDS);
                Messages messages = new Messages();
                HttpParser parser = new HttpParser(messages);
                readResponse(peer, parser);

                assertEquals(List.of(200), messages.statuses);
                assertEquals(List.of("first"), messages.bodies);
                if (blocked) {
                    assertFalse(gate.forcedOpen, "blocked middleware caused receive recovery to spin");
                    peer.setSoTimeout(100);
                    try {
                        fail("EOF error bypassed blocked middleware: " + peer.getInputStream().read());
                    } catch (SocketTimeoutException expected) {
                        // Resume from the consumer, without any additional transport input.
                    } finally {
                        peer.setSoTimeout(5000);
                    }
                    gate.open = true;
                    TestReceiveEvent.publish(gate.context);
                }
                parser.reset();
                readResponse(peer, parser);

                assertEquals(-1, peer.getInputStream().read(), "connection remained open after incomplete input");
                assertEquals(List.of(200, 400), messages.statuses);
                assertEquals(List.of("first", ""), messages.bodies);
                assertTrue(requests.isEmpty(), "truncated request reached application");
                assertTrue(errors.isEmpty(), errors.toString());
            }
        } finally {
            manager.shutdown();
            FullHttpRequest request;
            while ((request = requests.poll()) != null) {
                request.release();
            }
        }
    }

    private static void readResponse(Socket peer, HttpParser parser) throws Exception {
        ByteBuffer octet = ByteBuffer.allocate(1);
        while (!parser.isComplete()) {
            int value = peer.getInputStream().read();
            assertTrue(value >= 0, "response ended before Jetty completed it");
            octet.clear();
            octet.put((byte) value).flip();
            parser.parseNext(octet);
            assertFalse(octet.hasRemaining(), "Jetty did not consume a response octet");
        }
    }

    private static final class PrefixGate implements ProtoHandler<HttpObject, HttpObject> {
        private final    CountDownLatch waiting = new CountDownLatch(1);
        private volatile ProtoContext   context;
        private volatile boolean        open;
        private volatile boolean        forcedOpen;
        private          boolean        firstComplete;
        private          int            passes;

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<HttpObject> dst) {
            this.context = context;
            if (++this.passes > 100 && !this.open) {
                // Keep the negative control finite if repeated recovery ignores the gate.
                this.forcedOpen = true;
                this.open = true;
            }
            while ((!this.firstComplete || this.open) && src.hasMore() && dst.hasSlot()) {
                HttpObject object = src.takeMessage();
                dst.offerMessage(object);
                this.firstComplete |= object instanceof LastHttpContent;
            }
            if (this.firstComplete && src.hasMore()) {
                this.waiting.countDown();
            }
            return ProtoStatus.Next;
        }
    }

    private static final class Messages implements HttpParser.ResponseHandler {
        private final List<Integer>         statuses = new ArrayList<>();
        private final List<String>          bodies   = new ArrayList<>();
        private final ByteArrayOutputStream body     = new ByteArrayOutputStream();

        @Override
        public boolean startResponse(org.eclipse.jetty.http.HttpVersion version, int status, String reason) {
            this.statuses.add(status);
            this.body.reset();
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
        public boolean messageComplete() {
            this.bodies.add(this.body.toString(StandardCharsets.US_ASCII));
            return true;
        }

        @Override
        public void parsedHeader(HttpField field) {
        }

        @Override
        public boolean headerComplete() {
            return false;
        }

        @Override
        public boolean contentComplete() {
            return false;
        }

        @Override
        public void earlyEOF() {
            fail("Jetty rejected truncated response");
        }

        @Override
        public void badMessage(BadMessageException error) {
            throw new AssertionError(error);
        }

        @Override
        public int getHeaderCacheSize() {
            return 0;
        }
    }
}
