/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h1.interop.message;
import java.io.Closeable;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetChannel;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.PlayLoad;
import net.hasor.neta.channel.SoUtils;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.multipart.MultipartEncoder;
import net.hasor.neta.codec.http.real.httpserver.RawHttpResponse;
import net.hasor.neta.codec.http.real.httpserver.SimpleHttpPeerServer;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

public class RealAsClientTest extends AbstractHttpTest {
    private static NetaClientHarness netaClient(NetManager neta, int port) throws Exception {
        return new NetaClientHarness(neta.connectSync(new InetSocketAddress("127.0.0.1", port), ctx -> {
            ctx.addLast("http-client", new HttpClientDuplex());
            ctx.addLastDecoder("resp-agg", new HttpResponseAggregator());
        }, TcpProvider.newConfig()));
    }

    private static final class NetaClientHarness implements Closeable {
        private final NetChannel            channel;
        private final BlockingQueue<Object> inbound;

        private NetaClientHarness(NetChannel channel) {
            this.channel = channel;
            this.inbound = new LinkedBlockingQueue<>();
            channel.subscribe(PlayLoad::isInbound, d -> {
                if (d.getData() != null) {
                    inbound.offer(d.getData());
                }
            });
        }

        public FullHttpResponse sendRequest(DefaultFullHttpRequest request, long timeoutMs) throws Exception {
            this.channel.sendData(request).get(timeoutMs, TimeUnit.MILLISECONDS);
            Object msg = this.inbound.poll(timeoutMs, TimeUnit.MILLISECONDS);
            if (msg instanceof FullHttpResponse) {
                return (FullHttpResponse) msg;
            }

            SoUtils.release(msg);
            fail(msg == null ? "Timed out waiting for FullHttpResponse" : "Unexpected response type: " + msg.getClass().getName());
            return null;
        }

        @Override
        public void close() {
            this.channel.close().await();
        }
    }

    //

    @Test
    public void testNetaClientReceivesBasicResponseFromRawHttpServer() throws Exception {
        // server
        SimpleHttpPeerServer server = SimpleHttpPeerServer.start(0, request -> {
            assertEquals("GET", request.method);
            assertEquals("/hello", request.path);
            return new RawHttpResponse(200, "OK", "text/plain", "hello-jdk");
        });
        // client
        NetManager neta = new NetManager();
        int port = server.getLocalPort();
        NetaClientHarness client = netaClient(neta, port);

        try {
            DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/hello");
            request.addHeader(HttpHeaderNames.HOST, "127.0.0.1:" + port);

            FullHttpResponse response = client.sendRequest(request, 5000);
            assertEquals(HttpStatus.OK, response.status());
            assertEquals("hello-jdk", text(response.content().retain()));

            response.release();
        } finally {
            neta.shutdown();
            server.close();
        }
    }

    @Test
    public void testNetaClientPostsFormToRawHttpServer() throws Exception {
        // server
        SimpleHttpPeerServer server = SimpleHttpPeerServer.start(0, request -> {
            assertEquals("POST", request.method);
            assertEquals("/form", request.path);
            assertEquals(HttpHeaderValues.APPLICATION_X_WWW_FORM_URLENCODED, request.contentType);
            return new RawHttpResponse(200, "OK", "text/plain", "form=" + request.body);
        });
        // client
        NetManager neta = new NetManager();
        int port = server.getLocalPort();
        NetaClientHarness client = netaClient(neta, port);

        try {
            byte[] formBytes = "name=bob&age=18".getBytes(StandardCharsets.UTF_8);
            DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/form", ByteBuf.wrap(formBytes));
            request.addHeader(HttpHeaderNames.HOST, "127.0.0.1:" + port);
            request.addHeader(HttpHeaderNames.CONTENT_TYPE, HttpHeaderValues.APPLICATION_X_WWW_FORM_URLENCODED);
            request.addHeader(HttpHeaderNames.CONTENT_LENGTH, String.valueOf(formBytes.length));

            FullHttpResponse response = client.sendRequest(request, 5000);
            assertEquals(HttpStatus.OK, response.status());
            assertEquals("form=name=bob&age=18", text(response.content().retain()));

            response.release();
        } finally {
            neta.shutdown();
            server.close();
        }
    }

    @Test
    public void testNetaClientUploadsMultipartToRawHttpServer() throws Exception {
        // server
        SimpleHttpPeerServer server = SimpleHttpPeerServer.start(0, request -> {
            assertEquals("POST", request.method);
            assertEquals("/upload", request.path);
            boolean multipart = request.contentType != null && request.contentType.startsWith(HttpHeaderValues.MULTIPART_FORM_DATA);
            boolean hasDesc = request.body.contains("client-upload");
            boolean hasFile = request.body.contains("Hello Upload");
            return new RawHttpResponse(200, "OK", "text/plain", "multipart=" + multipart + ",desc=" + hasDesc + ",file=" + hasFile);
        });
        // client
        NetManager neta = new NetManager();
        int port = server.getLocalPort();
        NetaClientHarness client = netaClient(neta, port);

        try {
            MultipartEncoder encoder = new MultipartEncoder();
            encoder.addField("desc", "client-upload");
            encoder.addFile("file", "hello.txt", "text/plain", "Hello Upload".getBytes(StandardCharsets.UTF_8));
            byte[] bodyBytes = encoder.encode();

            DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/upload", ByteBuf.wrap(bodyBytes));
            request.addHeader(HttpHeaderNames.HOST, "127.0.0.1:" + port);
            request.addHeader(HttpHeaderNames.CONTENT_TYPE, encoder.contentType());
            request.addHeader(HttpHeaderNames.CONTENT_LENGTH, String.valueOf(bodyBytes.length));

            FullHttpResponse response = client.sendRequest(request, 5000);
            assertEquals(HttpStatus.OK, response.status());
            assertEquals("multipart=true,desc=true,file=true", text(response.content().retain()));

            response.release();
        } finally {
            neta.shutdown();
            server.close();
        }
    }

    private static String readBody(FullHttpResponse response) {
        ByteBuf content = response.content();
        if (content == null || content.readableBytes() == 0) {
            return "";
        }

        byte[] bytes = new byte[content.readableBytes()];
        content.getBytes(0, bytes, 0, bytes.length);
        return new String(bytes, StandardCharsets.UTF_8);
    }

}
