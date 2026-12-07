/*
 * Copyright 2008-2009 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.codec.http.HttpHeaderNames;
import net.hasor.nhttp.server.HttpServlet;
import net.hasor.nhttp.server.NetaHttpServer;
import net.hasor.nhttp.server.ServletRequest;
import net.hasor.nhttp.server.ServletResponse;
import net.hasor.nhttp.server.cors.CorsConfig;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.Request;
import okhttp3.Response;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.assertEquals;

class ServletCorsVaryInteropTest {
    private static Stream<Arguments> cases() {
        return Stream.of(Protocol.HTTP_1_1, Protocol.H2_PRIOR_KNOWLEDGE).flatMap(protocol -> Stream.of("/buffered", "/streaming", "/async").map(path -> Arguments.of(protocol, path)));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void preservesRepresentationSelectorsAcrossCorsOriginVariants(Protocol protocol, String path) throws Exception {
        String origin = "https://example.test";
        NetaHttpServer server = new NetaHttpServer().http2(true);
        server.cors(CorsConfig.builder().allowOrigins(origin).build());
        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                String requestPath = request.getRequestPath();
                if (StringUtils.equals("/async", requestPath)) {
                    request.startAsync().dispatch("/buffered");
                    return;
                }

                response.addHeader(HttpHeaderNames.VARY, "Accept-Encoding");
                response.addHeader(HttpHeaderNames.VARY, "Accept-Language");
                response.setHeader(HttpHeaderNames.CACHE_CONTROL, "max-age=60");
                if (StringUtils.equals("/streaming", requestPath)) {
                    response.flushBuffer();
                }
                response.write("selected");
            }
        });

        OkHttpClient client = new OkHttpClient.Builder().protocols(List.of(protocol)).callTimeout(5, TimeUnit.SECONDS).build();
        try {
            server.start(new InetSocketAddress("127.0.0.1", 0));
            String url = "http://127.0.0.1:" + server.getLocalAddress().getPort();
            for (String requestedOrigin : Arrays.asList(origin, null, "https://other.test")) {
                Request.Builder request = new Request.Builder().url(url + path);
                if (StringUtils.isNotEmpty(requestedOrigin)) {
                    request.header(HttpHeaderNames.ORIGIN, requestedOrigin);
                }
                try (Response response = client.newCall(request.build()).execute()) {
                    assertEquals(200, response.code());
                    assertEquals(protocol, response.protocol());
                    assertEquals(StringUtils.equals(origin, requestedOrigin) ? origin : null, response.header(HttpHeaderNames.ACCESS_CONTROL_ALLOW_ORIGIN));
                    assertEquals(List.of("Accept-Encoding", "Accept-Language", "origin"), response.headers(HttpHeaderNames.VARY));
                    assertEquals("selected", response.body().string());
                }
            }
        } finally {
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdown();
            server.stop();
        }
    }
}
