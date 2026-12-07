/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server.connector;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class HttpsRedirectOwnershipTest {
    @Test
    public void redirectPreservesTheEffectiveTargetInsteadOfConcatenatingTwoAuthorities() throws Exception {
        for (String[] form : new String[][] { { "GET", "http://actual.test:8081/a%2Fb?q=%2f", "https://actual.test:8081/a%2Fb?q=%2f" }, { "GET", "HTTP://[2001:db8::1]:8443/a?", "https://[2001:db8::1]:8443/a?" }, { "GET", "http://[v1.a:b]:8087/a", "https://[v1.a:b]:8087/a" }, { "GET", "http://actual.test?", "https://actual.test?" }, { "GET", "//path-not-authority/a?x=http://other.test", "https://ignored.test//path-not-authority/a?x=http://other.test" }, { "OPTIONS", "*", "https://ignored.test" }, { "CONNECT", "actual.test:443", "https://actual.test:443" } }) {
            DefaultHttpRequest request = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.valueOf(form[0]), form[1]);
            DefaultLastHttpHeaders headers = new DefaultLastHttpHeaders();
            headers.addHeader("Host", "ignored.test");
            try (Harness h = new Harness()) {
                h.channel.receiveData(request);
                h.channel.receiveData(headers);

                assertEquals(List.of(form[2]), h.locations, form[1]);
                assertNull(request.uri());
                assertEquals(0, headers.headerSize());
            } finally {
                request.release();
                headers.release();
            }
        }
    }

    @Test
    public void splitRequestAndHeadersAreReleasedAfterRedirect() throws Exception {
        DefaultHttpRequest request = new DefaultHttpRequest(HttpVersion.HTTP_1_0, HttpMethod.GET, "/path?q=1");
        DefaultHttpHeaders first = new DefaultHttpHeaders().addHeader("Host", "example.test");
        DefaultLastHttpHeaders last = new DefaultLastHttpHeaders();
        last.addHeader("X-End", "end");
        try (Harness h = new Harness()) {
            h.channel.receiveData(request);
            h.channel.receiveData(first);
            assertEquals(0, first.headerSize());
            h.channel.receiveData(last);

            assertEquals(List.of("https://example.test/path?q=1"), h.locations);
            assertEquals(List.of(HttpVersion.HTTP_1_0), h.versions);
            assertNull(request.uri());
            assertEquals(0, last.headerSize());
        } finally {
            request.release();
            first.release();
            last.release();
        }
    }

    @Test
    public void fullRequestReleasesItsContentAndProducesRedirect() throws Exception {
        ByteBuf body = ByteBuf.wrap(new byte[] { 1, 2 });
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/full", body);
        request.addHeader("Host", "example.test");
        try (Harness h = new Harness()) {
            h.channel.receiveData(request);
            assertEquals(List.of("https://example.test/full"), h.locations);
            assertEquals(0, body.refCnt());
        } finally {
            if (body.refCnt() > 0) {
                request.release();
            }
        }
    }

    @Test
    public void closingPartialRequestReleasesRetainedLine() throws Exception {
        DefaultHttpRequest request = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/partial");
        try (Harness h = new Harness()) {
            h.channel.receiveData(request);
            assertEquals("/partial", request.uri());
            h.channel.close().get(5, TimeUnit.SECONDS);

            assertNull(request.uri());
            assertTrue(h.locations.isEmpty());
        } finally {
            request.release();
        }
    }

    private static final class Harness implements AutoCloseable {
        private final NetManager        manager   = new NetManager();
        private final List<String>      locations = new ArrayList<>();
        private final List<HttpVersion> versions  = new ArrayList<>();
        private final VrtChannel        channel;

        private Harness() throws Exception {
            this.channel = (VrtChannel) this.manager.connectSync(new VrtSocketAddress(1), init -> {
                init.addLastEncoder("observe", (ProtoHandler<HttpObject, Object>) (context, src, dst) -> {
                    while (src.hasMore()) {
                        HttpObject message = src.takeMessage();
                        try {
                            FullHttpResponse response = (FullHttpResponse) message;
                            this.locations.add(response.getString("Location"));
                            this.versions.add(response.protocolVersion());
                        } finally {
                            message.release();
                        }
                    }
                    return ProtoStatus.Next;
                });
                init.addLastDecoder("redirect", new HttpsRedirectHandler(null));
            }, VrtSoConfig.asServer());
        }

        @Override
        public void close() throws Exception {
            this.manager.shutdown();
        }
    }
}
