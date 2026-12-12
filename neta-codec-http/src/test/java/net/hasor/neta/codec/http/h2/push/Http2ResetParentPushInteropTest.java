/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.http.h2.push;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import net.hasor.cobble.StringUtils;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.tcp.TcpProvider;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.*;
import net.hasor.neta.codec.http.real.InteropTls;
import net.hasor.neta.codec.ssl.SslConfig;
import net.hasor.neta.codec.ssl.SslDuplex;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpURI;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.hpack.HpackEncoder;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import static org.junit.jupiter.api.Assertions.*;

class Http2ResetParentPushInteropTest {
    private static final byte[] PREFACE = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII);

    @ParameterizedTest
    @CsvSource({ "TCP,false", "TCP,true", "TLSv1.2,false", "TLSv1.2,true", "TLSv1.3,false", "TLSv1.3,true" })
    void inFlightPushAfterLocalResetKeepsTheConnectionAndDictionary(String transport, boolean fragmented) throws Exception {
        InteropTls tls = StringUtils.equals("TCP", transport) ? null : new InteropTls();
        String scheme = tls == null ? "http" : "https";
        LinkedBlockingQueue<String> fieldsReceived = new LinkedBlockingQueue<>();
        AtomicInteger publishedPushes = new AtomicInteger();
        NetManager manager = new NetManager();

        try (ServerSocket listener = tls == null ? new ServerSocket() : tls.serverContext.getServerSocketFactory().createServerSocket()) {
            listener.bind(new InetSocketAddress("127.0.0.1", 0));
            listener.setSoTimeout(5000);
            String authority = "localhost:" + listener.getLocalPort();
            NetChannel channel = manager.connectSync(new InetSocketAddress("localhost", listener.getLocalPort()), context -> {
                if (tls != null) {
                    SslConfig config = tls.netaConfig(false, "h2");
                    config.setProtocols(new String[] { transport });
                    config.setPeerHost("localhost");
                    context.addLast("ssl", new SslDuplex(config));
                }
                context.addLast("frames", new Http2FrameDuplex(false));
                context.addLast("http2", new Http2ObjectDuplex(false));
                context.addLast("aggregate", new HttpClientDuplexAggregator());
                context.addLastDecoder("capture", new ProtoHandler<FullHttpResponse, Object>() {
                    @Override
                    public boolean onEvent(ProtoContext context, SoEvent event) {
                        if (event.getData() instanceof Http2PushPromiseEvent) {
                            publishedPushes.incrementAndGet();
                        }
                        return true;
                    }

                    @Override
                    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpResponse> src, ProtoSndQueue<Object> dst) {
                        while (src.hasMore()) {
                            FullHttpResponse response = src.takeMessage();
                            try {
                                fieldsReceived.add(response.streamId() + ":" + response.status().code() + ":" + response.getString("x-push-mark"));
                            } finally {
                                response.release();
                            }
                        }
                        return ProtoStatus.Next;
                    }
                });
            }, TcpProvider.newConfig());

            try (Socket peer = listener.accept()) {
                peer.setSoTimeout(5000);
                if (peer instanceof SSLSocket ssl) {
                    SSLParameters parameters = ssl.getSSLParameters();
                    parameters.setProtocols(new String[] { transport });
                    parameters.setApplicationProtocols(new String[] { "h2" });
                    ssl.setSSLParameters(parameters);
                    ssl.startHandshake();
                    assertEquals(transport, ssl.getSession().getProtocol());
                    assertEquals("h2", ssl.getApplicationProtocol());
                }
                writeFrame(peer, 4, 0, 0, new byte[0]);
                sendRequest(channel, scheme, authority, 1);
                assertArrayEquals(PREFACE, peer.getInputStream().readNBytes(PREFACE.length));
                awaitFrame(peer, 1, 1);

                // Prepare the peer's promised fields before receiving the client's reset.
                HpackEncoder encoder = new HpackEncoder();
                HttpFields fields = new HttpFields();
                fields.add("x-push-mark", "kept-from-late-push");
                MetaData.Request promised = new MetaData.Request("GET", new HttpURI(scheme + "://" + authority + "/pushed"), org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
                byte[] block = encode(encoder, promised);

                channel.fireEvent(Http2ResetEvent.class, new Http2ResetEvent(1, Http2ErrorCode.CANCEL));
                assertEquals(Http2ErrorCode.CANCEL, ByteBuffer.wrap(awaitFrame(peer, 3, 1)).getInt());
                int first = fragmented ? 1 : block.length;
                writeFrame(peer, 5, fragmented ? 0 : 4, 1, ByteBuffer.allocate(4 + first).putInt(2).put(block, 0, first).array());
                if (fragmented) {
                    writeFrame(peer, 9, 4, 1, Arrays.copyOfRange(block, first, block.length));
                }
                assertEquals(Http2ErrorCode.CANCEL, ByteBuffer.wrap(awaitFrame(peer, 3, 2)).getInt());
                assertEquals(0, publishedPushes.get());

                sendRequest(channel, scheme, authority, 3);
                awaitFrame(peer, 1, 3);
                byte[] response = encode(encoder, new MetaData.Response(org.eclipse.jetty.http.HttpVersion.HTTP_2, 200, fields));
                assertEquals(2, response.length, "the following response must use the same HPACK entry");
                assertTrue((response[1] & 0x80) != 0);
                writeFrame(peer, 1, 5, 3, response);
                assertEquals("3:200:kept-from-late-push", fieldsReceived.poll(5, TimeUnit.SECONDS));
                assertFalse(channel.isClose());
            } finally {
                channel.closeNow();
            }
        } finally {
            manager.shutdown();
        }
    }

    private static void sendRequest(NetChannel channel, String scheme, String authority, int stream) throws Exception {
        DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_2_0, HttpMethod.GET, "/");
        request.streamId(stream);
        request.scheme(scheme);
        request.addHeader("host", authority);
        channel.sendData(request).get(5, TimeUnit.SECONDS);
    }

    private static byte[] encode(HpackEncoder encoder, MetaData fields) throws Exception {
        ByteBuffer buffer = ByteBuffer.allocate(4096);
        encoder.encode(buffer, fields);
        return Arrays.copyOf(buffer.array(), buffer.position());
    }

    private static byte[] awaitFrame(Socket peer, int expectedType, int expectedStream) throws IOException {
        for (int count = 0; count < 16; count++) {
            byte[] header = peer.getInputStream().readNBytes(9);
            assertEquals(9, header.length);
            int length = ((header[0] & 255) << 16) | ((header[1] & 255) << 8) | (header[2] & 255);
            int type = header[3] & 255;
            int flags = header[4] & 255;
            int stream = ByteBuffer.wrap(header, 5, 4).getInt();
            byte[] payload = peer.getInputStream().readNBytes(length);
            assertEquals(length, payload.length);
            if (type == 4 && (flags & 1) == 0) {
                writeFrame(peer, 4, 1, 0, new byte[0]);
            }
            if (type == 4 || type == 8) {
                continue;
            }

            assertEquals(expectedType, type);
            assertEquals(expectedStream, stream);
            return payload;
        }
        throw new AssertionError("Expected frame was not received");
    }

    private static void writeFrame(Socket peer, int type, int flags, int stream, byte[] payload) throws IOException {
        int length = payload.length;
        ByteBuffer frame = ByteBuffer.allocate(9 + length);
        frame.put((byte) (length >>> 16)).put((byte) (length >>> 8)).put((byte) length);
        frame.put((byte) type).put((byte) flags).putInt(stream).put(payload);
        peer.getOutputStream().write(frame.array());
        peer.getOutputStream().flush();
    }
}
