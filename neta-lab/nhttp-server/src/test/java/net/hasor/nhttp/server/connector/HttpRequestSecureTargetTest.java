/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.websocket.WebSocketHandshakeEvent;
import net.hasor.nhttp.server.ServerConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "version={0}, secure={1}", quoteTextArguments = false)
@MethodSource("parameters")
public class HttpRequestSecureTargetTest {
    private final HttpVersion version;
    private final boolean     secure;

    public static Collection<Object[]> parameters() {
        List<Object[]> cases = new ArrayList<>();
        for (HttpVersion version : new HttpVersion[] { HttpVersion.HTTP_1_0, HttpVersion.HTTP_1_1, HttpVersion.HTTP_2_0 }) {
            for (boolean secure : new boolean[] { false, true })
                cases.add(new Object[] { version, secure });
        }

        return cases;
    }

    public HttpRequestSecureTargetTest(HttpVersion version, boolean secure) {
        this.version = version;
        this.secure = secure;
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void splitMetadataIsRejectedBeforeDispatchWithoutTlsSession() throws Throwable {
        check(false);
    }

    @Test
    @Timeout(value = 10000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fullRequestIsRejectedAndItsPayloadReleasedWithoutTlsSession() throws Throwable {
        check(true);
    }

    private void check(boolean full) throws Throwable {
        NetManager manager = new NetManager();
        try (Requests fixture = new Requests()) {
            List<Integer> statuses = new ArrayList<>();
            try {
                VrtChannel channel = (VrtChannel) manager.connectSync(new VrtSocketAddress(1), ctx -> {
                    ctx.addLastEncoder("response", (ProtoHandler<HttpObject, Object>) (context, src, dst) -> {
                        while (src.hasMore()) {
                            HttpObject object = src.takeMessage();
                            try {
                                if (object instanceof HttpResponse response) {
                                    statuses.add(response.status().code());
                                }
                            } finally {
                                object.release();
                            }
                        }
                        return ProtoStatus.Next;
                    });
                    ctx.addLastDecoder("request", new HttpRequestHandler(this.secure, ServerConfig.builder().build(), fixture));
                }, VrtSoConfig.asServer());
                String target = this.version.majorVersion() == 2 ? "/upload" : "HtTpS://localhost/upload";
                ByteBuf content = ByteBuf.wrap(new byte[] { 1, 2 });
                HttpRequest line;
                if (full) {
                    DefaultFullHttpRequest request = new DefaultFullHttpRequest(this.version, HttpMethod.POST, target, content);
                    request.addHeader("Host", "localhost");
                    request.addHeader("X-Forwarded-Proto", "https");
                    request.addHeader("Expect", "100-continue");
                    line = request;
                } else {
                    content.release();
                    line = new DefaultHttpRequest(this.version, HttpMethod.POST, target);
                }
                if (this.version.majorVersion() == 2) {
                    line.scheme("HtTpS").streamId(1);
                }
                if (full) {
                    channel.receiveData(line);
                } else {
                    DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
                    headers.addHeader("Host", "localhost");
                    headers.addHeader("X-Forwarded-Proto", "https");
                    headers.addHeader("Expect", "100-continue");

                    channel.receiveData(line, headers);
                }

                assertEquals(0, fixture.dispatched, "a secure flag alone is not a negotiated TLS session");
                assertEquals(List.of(421), statuses, "no 100 Continue before authorization");
                assertNull(line.uri(), "rejected metadata was released");
                if (full) {
                    assertTrue(content.isFree(), "rejected body was released");
                }
            } finally {
                manager.shutdown();
            }
        }
    }

    private static final class Requests implements RequestDispatchCallback, AutoCloseable {
        private int         dispatched;
        private HttpRequest line;
        private HttpHeaders headers;
        private BodyChannel body;

        @Override
        public void onHttpRequest(ProtoContext context, HttpRequest line, HttpHeaders headers, BodyChannel body, ResponseSink response, NetChannel channel, boolean secure) {
            this.dispatched++;
            this.line = line;
            this.headers = headers;
            this.body = body;
        }

        @Override
        public void onWebSocketOpen(ProtoContext context, WebSocketHandshakeEvent event, NetChannel channel, boolean secure) {
            fail("unexpected upgrade");
        }

        @Override
        public void onConnectionOpen(NetChannel channel) {
        }

        @Override
        public void onConnectionClose(NetChannel channel) {
        }

        @Override
        public void close() {
            if (this.body != null) {
                this.body.close();
            }
            if (this.headers != null) {
                this.headers.release();
            }
            if (this.line != null) {
                this.line.release();
            }
        }
    }
}
