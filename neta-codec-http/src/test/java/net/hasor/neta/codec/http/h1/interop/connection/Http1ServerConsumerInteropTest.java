/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h1.interop.connection;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufAllocator;
import net.hasor.neta.bytebuf.ByteBufAllocatorMetric;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import okhttp3.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class Http1ServerConsumerInteropTest extends AbstractHttpTest {
    private final Queue<FullHttpRequest> receivedRequests = new ConcurrentLinkedQueue<>();
    private       long                   activeAllocations;
    private       long                   activeBytes;

    @BeforeEach
    public void captureAllocations() {
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        this.activeAllocations = metric.totalActiveAllocations();
        this.activeBytes = metric.totalActiveBytes();
    }

    @AfterEach
    public void verifyReleasedRequests() {
        for (FullHttpRequest request : this.receivedRequests) {
            assertEquals(0, request.headerSize(), "application consumer must release request headers");
        }
        ByteBufAllocatorMetric metric = ByteBufAllocator.DEFAULT.metric();
        assertEquals(this.activeAllocations, metric.totalActiveAllocations(), "application consumer must release request buffers");
        assertEquals(this.activeBytes, metric.totalActiveBytes());
    }

    private static OkHttpClient okHttpClient() {
        return new OkHttpClient.Builder()                   //
                .connectTimeout(5, TimeUnit.SECONDS)//
                .readTimeout(5, TimeUnit.SECONDS)   //
                .writeTimeout(5, TimeUnit.SECONDS)  //
                .build();
    }

    private ProtoInitializer buildServerProto() {
        return ProtoHelper.standard()//
                .nextDuplex("http-codec", new HttpServerDuplex())//
                .nextDecoder("http-aggregator", new HttpRequestAggregator(1024 * 1024))//
                .nextDecoder("http-handler", new InlineHttpServerHandler())//
                .build();
    }

    private class InlineHttpServerHandler implements ProtoHandler<HttpObject, Object> {
        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<HttpObject> src, ProtoSndQueue<Object> dst) throws Throwable {
            while (src.hasMore()) {
                HttpObject msg = src.takeMessage();
                if (!(msg instanceof FullHttpRequest request)) {
                    msg.release();
                    continue;
                }

                receivedRequests.add(request);
                try {
                    DefaultFullHttpResponse response = buildResponse(request);
                    response.streamId(request.streamId());
                    context.sendData(response).onFailed(failed -> context.getChannel().closeNow());
                } finally {
                    request.release();
                }
            }
            return ProtoStatus.Next;
        }

        private DefaultFullHttpResponse buildResponse(FullHttpRequest request) {
            String body;
            String contentType = "text/plain";
            if (StringUtils.equals("/hello", request.uri())) {
                body = "hello-neta";
            } else if (StringUtils.equals("/form", request.uri())) {
                body = readBody(request);
            } else if (StringUtils.equals("/upload", request.uri())) {
                String requestBody = readBody(request);
                body = request.getString(HttpHeaderNames.CONTENT_TYPE) + "|" + (requestBody.contains("demo-upload") ? "demo-upload" : "") + "|" + (requestBody.contains("Hello Upload") ? "Hello Upload" : "");
            } else {
                body = "not-found";
            }

            ByteBuf bodyBuf = ByteBuf.wrap(body.getBytes(StandardCharsets.UTF_8));
            DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpStatus.OK, bodyBuf);
            response.setHeader(HttpHeaderNames.CONTENT_TYPE, contentType);
            response.setHeader(HttpHeaderNames.CONTENT_LENGTH, String.valueOf(bodyBuf.readableBytes()));
            return response;
        }

        private String readBody(FullHttpRequest request) {
            ByteBuf content = request.content();
            if (content == null || content.readableBytes() == 0) {
                return "";
            }

            byte[] bytes = new byte[content.readableBytes()];
            content.getBytes(0, bytes, 0, bytes.length);
            return new String(bytes, StandardCharsets.UTF_8);
        }
    }

    @Test
    public void testNetaServerHandlesBasicGetWithOkHttp() throws Exception {
        // server
        NetManager neta = new NetManager();
        int port = neta.bind(new InetSocketAddress("127.0.0.1", 0), buildServerProto(), TcpProvider.newConfig()).getListenPort();
        // client
        OkHttpClient client = okHttpClient();

        try {
            Request request = new Request.Builder().url("http://127.0.0.1:" + port + "/hello").get().build();
            try (Response response = client.newCall(request).execute()) {
                assertEquals(200, response.code());
                assertEquals("hello-neta", response.body().string());
                assertEquals("text/plain", response.header("Content-Type"));
            }
        } finally {
            client.dispatcher().executorService().shutdownNow();
            client.connectionPool().evictAll();
            neta.shutdown();
        }
    }

    @Test
    public void testNetaServerHandlesFormPostWithOkHttp() throws Exception {
        // server
        NetManager neta = new NetManager();
        int port = neta.bind(new InetSocketAddress("127.0.0.1", 0), buildServerProto(), TcpProvider.newConfig()).getListenPort();
        // client
        OkHttpClient client = okHttpClient();

        try {
            RequestBody form = new FormBody.Builder().add("name", "alice").add("city", "hangzhou").build();
            Request request = new Request.Builder().url("http://127.0.0.1:" + port + "/form").post(form).build();

            try (Response response = client.newCall(request).execute()) {
                assertEquals(200, response.code());
                assertEquals("name=alice&city=hangzhou", response.body().string());
            }
        } finally {
            client.dispatcher().executorService().shutdownNow();
            client.connectionPool().evictAll();
            neta.shutdown();
        }
    }

    @Test
    public void testNetaServerHandlesMultipartUploadWithOkHttp() throws Exception {
        // server
        NetManager neta = new NetManager();
        int port = neta.bind(new InetSocketAddress("127.0.0.1", 0), buildServerProto(), TcpProvider.newConfig()).getListenPort();
        // client
        OkHttpClient client = okHttpClient();

        try {
            RequestBody upload = new MultipartBody.Builder().setType(MultipartBody.FORM)//
                    .addFormDataPart("desc", "demo-upload") //
                    .addFormDataPart("file", "hello.txt", //
                            RequestBody.create("Hello Upload", MediaType.parse("text/plain")))//
                    .build();
            Request request = new Request.Builder().url("http://127.0.0.1:" + port + "/upload").post(upload).build();

            try (Response response = client.newCall(request).execute()) {
                assertEquals(200, response.code());
                String body = response.body().string();
                assertTrue(body.startsWith("multipart/form-data; boundary="));
                assertTrue(body.contains("|demo-upload|Hello Upload"));
            }
        } finally {
            client.dispatcher().executorService().shutdownNow();
            client.connectionPool().evictAll();
            neta.shutdown();
        }
    }
}
