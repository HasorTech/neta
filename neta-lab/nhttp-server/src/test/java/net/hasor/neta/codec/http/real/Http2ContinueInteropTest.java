/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import net.hasor.nhttp.server.connector.ResponseDateObservation;
import okhttp3.*;
import okio.BufferedSink;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0}", quoteTextArguments = false)
@MethodSource("parameters")
public class Http2ContinueInteropTest {
    private static ServletInteropTls tls;

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[][] { { "TCP" }, { "TLSv1.2" }, { "TLSv1.3" } });
    }

    private final String transport;

    public Http2ContinueInteropTest(String transport) {
        this.transport = transport;
    }

    @BeforeAll
    public static void pinLoopbackCertificate() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void nativePeerWaitsForContinueThenCompletesAndReusesItsConnection() throws Exception {
        exchange(0);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void finalRejectionDoesNotInviteContentOrKillAnotherStream() throws Exception {
        exchange(413);
    }

    @Test
    @Timeout(value = 15000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void admissionRejectionDoesNotProduceALateContinue() throws Exception {
        exchange(503);
    }

    private void exchange(int failureStatus) throws Exception {
        boolean reject = failureStatus != 0;
        boolean secure = !StringUtils.equals(this.transport, "TCP");
        NetaHttpServer server = new NetaHttpServer().http2(true).maxContentLength(failureStatus == 413 ? 1 : 0);
        ExecutorService worker = Executors.newSingleThreadExecutor();
        CompletableFuture<AsyncContext> pending = new CompletableFuture<>();
        if (failureStatus == 503) {
            server.maxConcurrentRequests(1).executor(worker);
        }
        if (secure) {
            SslConfig ssl = new SslConfig();
            ssl.setSslContext(tls.server);
            ssl.setProtocols(new String[] { this.transport });
            server.ssl(ssl);
        }

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                response.write("received:" + request.getBodyAsString());
            }

            @Override
            protected void doGet(ServletRequest request, ServletResponse response) throws IOException {
                if (StringUtils.equals(request.getRequestURI(), "/hold")) {
                    response.write("held");
                    pending.complete(request.startAsync());
                } else {
                    response.write("next");
                }
            }
        });

        List<Connection> connections = new CopyOnWriteArrayList<>();
        OkHttpClient.Builder builder = new OkHttpClient.Builder().retryOnConnectionFailure(false).connectTimeout(5, TimeUnit.SECONDS).readTimeout(5, TimeUnit.SECONDS).callTimeout(8, TimeUnit.SECONDS).eventListener(new EventListener() {
            @Override
            public void connectionAcquired(Call call, Connection connection) {
                connections.add(connection);
            }
        });
        if (secure) {
            builder.sslSocketFactory(tls.client.getSocketFactory(), tls.trustManager).protocols(List.of(Protocol.HTTP_2, Protocol.HTTP_1_1));
            builder.connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(this.transport).build()));
        } else {
            builder.protocols(List.of(Protocol.H2_PRIOR_KNOWLEDGE));
        }
        OkHttpClient client = builder.build();
        try {
            NetListen listener = ServletTestTransport.start(server, secure);
            String url = (secure ? "https" : "http") + "://localhost:" + listener.getListenPort();
            Protocol protocol = secure ? Protocol.HTTP_2 : Protocol.H2_PRIOR_KNOWLEDGE;
            try (HttpServerOverloadInteropTest.HeldHttp2Request filler = failureStatus == 503 ? new HttpServerOverloadInteropTest.HeldHttp2Request(client, url) : null) {
                AsyncContext context = filler == null ? null : pending.get(5, TimeUnit.SECONDS);
                if (context != null) {
                    // The servlet worker must return before complete() can release the slot synchronously.
                    worker.submit(() -> {
                    }).get(5, TimeUnit.SECONDS);
                }

                AtomicInteger writes = new AtomicInteger();
                RequestBody body = new RequestBody() {
                    @Override
                    public MediaType contentType() {
                        return MediaType.parse("application/octet-stream");
                    }

                    @Override
                    public long contentLength() {
                        return 2;
                    }

                    @Override
                    public void writeTo(BufferedSink sink) throws IOException {
                        writes.incrementAndGet();
                        sink.writeUtf8("ab");
                    }
                };
                ResponseDateObservation dateObservation = new ResponseDateObservation();
                Request request = new Request.Builder().url(url + "/upload").post(body).header("Expect", "100-continue").build();

                try (Response response = client.newCall(request).execute()) {
                    assertEquals(protocol, response.protocol());
                    assertEquals(reject ? failureStatus : 200, response.code());
                    dateObservation.assertCurrentDate(response.headers("Date"));
                    String content = response.body().string();
                    if (reject) {
                        assertTrue(content.contains(Integer.toString(failureStatus)), content);
                    } else {
                        assertEquals("received:ab", content);
                    }
                }
                assertEquals(reject ? 0 : 1, writes.get(), "the native client must not write after an early final response");
                if (filler != null) {
                    filler.finish(context, protocol);
                }

                try (Response response = client.newCall(new Request.Builder().url(url + "/next").build()).execute()) {
                    assertEquals(200, response.code());
                    assertEquals(protocol, response.protocol());
                    assertEquals("next", response.body().string());
                }
            }

            assertEquals(2, connections.size());
            assertSame(connections.get(0), connections.get(1));
        } finally {
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdownNow();
            try {
                server.stop();
            } finally {
                worker.shutdownNow();
            }
        }
    }
}
