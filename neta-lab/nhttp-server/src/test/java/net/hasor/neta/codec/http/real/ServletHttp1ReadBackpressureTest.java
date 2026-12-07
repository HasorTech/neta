/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.real;
import java.io.IOException;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Collection;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetListen;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.nhttp.server.*;
import net.hasor.nhttp.server.connector.BackpressureStrategy;
import okhttp3.*;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

@ParameterizedClass(autoCloseArguments = false, name = "transport={0}", quoteTextArguments = false)
@MethodSource("parameters")
public class ServletHttp1ReadBackpressureTest {
    private static ServletInteropTls tls;
    private final  String            transport;

    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[] { "TCP" }, new Object[] { "TLSv1.2" }, new Object[] { "TLSv1.3" });
    }

    public ServletHttp1ReadBackpressureTest(String transport) {
        this.transport = transport;
    }

    @BeforeAll
    public static void prepareTls() throws Exception {
        tls = ServletInteropTls.create();
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void slowServletStopsTransportReadsThenReceivesTheExactUpload() throws Exception {
        verifyPressure(false, false, false, false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void slowMultipartServletResumesWithout503OrTruncatingItsFile() throws Exception {
        verifyPressure(false, false, false, true);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void fullBodyQueueExpiresWithoutFreshInput() throws Exception {
        verifyPressure(true, false, false, false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void closingABackpressuredUploadClearsItsQueuedInput() throws Exception {
        verifyPressure(false, true, false, false);
    }

    @Test
    @Timeout(value = 30000, unit = TimeUnit.MILLISECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void http1RoutedByProtocolDetectionAlsoBackpressuresTcp() throws Exception {
        verifyPressure(false, false, true, false);
    }

    private void verifyPressure(boolean expire, boolean close, boolean http2Enabled, boolean multipart) throws Exception {
        byte[] payload = new byte[expire ? 8192 : 4 * 1024 * 1024];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) (i * 31 + 7);
        }
        CountDownLatch consume = new CountDownLatch(1);
        CountDownLatch pressure = new CountDownLatch(1);
        AtomicReference<NetChannel> accepted = new AtomicReference<>();
        ExecutorService requests = Executors.newSingleThreadExecutor();
        NetaHttpServer server = new NetaHttpServer().http2(http2Enabled).bodyQueueCapacity(1).maxChunkSize(4096).backpressureStrategy((channel, content) -> {
            accepted.set(channel);
            pressure.countDown();
            return BackpressureStrategy.Decision.waitFor(expire ? 500 : 5000);
        });

        server.addServlet("/*", new HttpServlet() {
            @Override
            protected void doPost(ServletRequest request, ServletResponse response) throws IOException {
                try {
                    if (!consume.await(10, TimeUnit.SECONDS)) {
                        throw new IOException("test did not release the consumer");
                    }
                    if (multipart) {
                        assertEquals("SlowUpload", request.getParameter("description"));
                        assertEquals(2, request.getFileUploads().size());
                        response.write(digest(request.getFileUpload("bigfile").content().asByteArray()));
                    } else {
                        response.write(digest(request.getBody().asByteArray()));
                    }
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IOException(failure);
                }
            }
        });
        boolean secure = !StringUtils.equals(this.transport, "TCP");

        OkHttpClient.Builder builder = new OkHttpClient.Builder().protocols(List.of(Protocol.HTTP_1_1)).retryOnConnectionFailure(false).callTimeout(20, TimeUnit.SECONDS);
        if (secure) {
            SslConfig config = new SslConfig();
            config.setSslContext(tls.server);
            config.setProtocols(new String[] { this.transport });
            server.ssl(config);
            builder.sslSocketFactory(tls.client.getSocketFactory(), tls.trustManager).connectionSpecs(List.of(new ConnectionSpec.Builder(ConnectionSpec.MODERN_TLS).tlsVersions(this.transport).build()));
        }
        OkHttpClient client = builder.build();
        try {
            NetListen listener = ServletTestTransport.start(server, secure);
            String url = (secure ? "https" : "http") + "://localhost:" + listener.getListenPort() + "/upload";
            Future<String> result = requests.submit(() -> {
                RequestBody body = RequestBody.create(payload, MediaType.parse("application/octet-stream"));
                if (multipart) {
                    body = new MultipartBody.Builder().setType(MultipartBody.FORM).addFormDataPart("description", "SlowUpload").addFormDataPart("bigfile", "big.bin", body).build();
                }
                try (Response response = client.newCall(new Request.Builder().url(url).post(body).build()).execute()) {
                    assertEquals(expire ? 503 : 200, response.code());
                    assertEquals(Protocol.HTTP_1_1, response.protocol());
                    return response.body().string();
                }
            });

            assertTrue(pressure.await(5, TimeUnit.SECONDS), "body queue never reached capacity");
            NetChannel channel = accepted.get();
            if (!expire) {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (!channel.isReadBackpressured() && System.nanoTime() < deadline) {
                    Thread.sleep(1);
                }
                assertTrue(channel.isReadBackpressured(), "the HTTP/1 receive path did not fill to the TCP entrance");

                // Wait for the read callback to finish before sampling the transport counters.
                long received;
                synchronized (channel) {
                    received = channel.getMonitor().getRcvCounterBytes();
                }
                Thread.sleep(200);
                synchronized (channel) {
                    assertEquals(received, channel.getMonitor().getRcvCounterBytes(), "paused input kept accumulating upstream");
                }
                assertTrue(received < payload.length / 2, "the entire upload was buffered before admission stopped");
                assertFalse(result.isDone());
            }

            if (close) {
                channel.closeNow();
                ExecutionException failure = assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
                assertInstanceOf(IOException.class, failure.getCause(), failure.getCause().toString());
            } else if (expire) {
                assertEquals("<html><body><h1>503 Service Unavailable</h1></body></html>", result.get(5, TimeUnit.SECONDS));
            } else {
                consume.countDown();
                assertEquals(digest(payload), result.get(10, TimeUnit.SECONDS));
            }
            assertFalse(channel.isReadBackpressured(), "completed request retained receive backlog");
        } finally {
            consume.countDown();
            client.dispatcher().cancelAll();
            client.connectionPool().evictAll();
            client.dispatcher().executorService().shutdownNow();
            server.stop();
            requests.shutdownNow();
            assertTrue(requests.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    private static String digest(byte[] data) {
        try {
            return data.length + ":" + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
        } catch (java.security.NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }
}
