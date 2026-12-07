/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2.hpack;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.concurrent.atomic.AtomicInteger;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.http.HttpURI;
import org.eclipse.jetty.http.MetaData;
import org.eclipse.jetty.http2.hpack.HpackDecoder;
import org.eclipse.jetty.http2.hpack.HpackEncoder;
import org.eclipse.jetty.http2.server.HTTP2CServerConnectionFactory;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class Http2HpackInteropTest extends AbstractHttpTest {
    @Test
    public void jettyHuffmanAndDynamicTableUpdatesWorkOnBothServers() throws Exception {
        try (Servers servers = new Servers()) {
            for (int port : servers.ports()) {
                try (Peer peer = new Peer(port)) {
                    HpackEncoder encoder = new HpackEncoder();
                    int stream = 1;

                    for (int capacity : new int[] { 4096, 128, 0, 4096, 4096 }) {
                        encoder.setTableCapacity(capacity);
                        HttpFields fields = new HttpFields();
                        String value = capacity == 0 ? "\u00a1\u00ff\u00c0\u00e0\u00b1\u00fe" : "repeated-value";
                        fields.add("x-repeat", value);
                        MetaData.Request request = new MetaData.Request("GET", new HttpURI("http://localhost/echo"), org.eclipse.jetty.http.HttpVersion.HTTP_2, fields);
                        ByteBuffer block = ByteBuffer.allocate(4096);
                        encoder.encode(block, request);
                        byte[] encoded = new byte[block.position()];
                        block.flip();
                        block.get(encoded);
                        peer.writeFrame(1, 5, stream, encoded);
                        assertEquals(value, peer.readResponse(stream), "port=" + port + " table=" + capacity);
                        stream += 2;
                    }
                }
            }
            assertEquals(5, servers.netaRequests.get());
            assertEquals(5, servers.jettyRequests.get());
        }
    }

    @Test
    public void invalidTableUpdatesCauseCompressionGoawayOnBothServers() throws Exception {
        try (Servers servers = new Servers()) {
            for (int port : servers.ports()) {
                for (String invalid : new String[] { "82868420", "3fe21f828684", "00016185ffffffff00" }) {
                    try (Peer peer = new Peer(port)) {
                        // The peer's receive limit must not raise this server's receive limit.
                        peer.writeFrame(4, 0, 0, new byte[] { 0, 1, 0, 0, 0x20, 0 });
                        peer.writeFrame(1, 5, 1, HexFormat.of().parseHex(invalid));
                        boolean rejected = false;
                        for (int i = 0; i < 32; i++) {
                            Frame frame = peer.readFrame();
                            if (frame.type == 7) {
                                assertEquals(0, frame.stream);
                                assertTrue(frame.payload.length >= 8);
                                assertEquals(9, ByteBuffer.wrap(frame.payload).getInt(4), "port=" + port + " block=" + invalid);
                                rejected = true;
                                break;
                            }

                            assertTrue(frame.type == 4 || frame.type == 8, "no application response before COMPRESSION_ERROR: " + frame.type);
                        }
                        assertTrue(rejected, "COMPRESSION_ERROR GOAWAY required");
                    }
                }
            }
            assertEquals(0, servers.netaRequests.get());
            assertEquals(0, servers.jettyRequests.get());
        }
    }

    @Test
    public void invalidSettingsProduceTheSameGoawayCodesAsJetty() throws Exception {
        Frame[] invalid = new Frame[] { // type, flags, stream, payload
                new Frame(4, 0, 1, new byte[0]), new Frame(4, 1, 1, new byte[0]), new Frame(4, 0, 0, new byte[5]), new Frame(4, 1, 0, new byte[6]), new Frame(4, 0, 0, setting(2, 2)), new Frame(4, 0, 0, setting(4, 0x80000000L)), new Frame(4, 0, 0, setting(5, 16383)), new Frame(4, 0, 0, setting(5, 16777216)) };
        int[] codes = new int[] { 1, 1, 6, 6, 1, 3, 1, 1 };

        try (Servers servers = new Servers()) {
            for (int port : servers.ports()) {
                for (int c = 0; c < invalid.length; c++) {
                    try (Peer peer = new Peer(port)) {
                        Frame input = invalid[c];
                        peer.writeFrame(input.type, input.flags, input.stream, input.payload);
                        boolean goaway = false;
                        for (int i = 0; i < 32; i++) {
                            Frame frame = peer.readFrame();
                            if (frame.type == 7) {
                                assertEquals(0, frame.stream);
                                assertTrue(frame.payload.length >= 8);
                                assertEquals(codes[c], ByteBuffer.wrap(frame.payload).getInt(4), "port=" + port + " case=" + c);
                                goaway = true;
                                break;
                            }

                            assertTrue(frame.type == 4 || frame.type == 8, "no application frame before GOAWAY");
                        }
                        assertTrue(goaway, "GOAWAY missing");
                    }
                }
            }
            assertEquals(0, servers.netaRequests.get());
            assertEquals(0, servers.jettyRequests.get());
        }
    }

    private static byte[] setting(int id, long value) {
        return ByteBuffer.allocate(6).putShort((short) id).putInt((int) value).array();
    }

    private static final class Peer implements AutoCloseable {
        private final Socket       socket  = new Socket();
        private final HpackDecoder decoder = new HpackDecoder(8192);

        private Peer(int port) throws IOException {
            try {
                this.socket.connect(new InetSocketAddress("127.0.0.1", port), 3000);
                this.socket.setSoTimeout(3000);
                this.socket.getOutputStream().write("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                writeFrame(4, 0, 0, new byte[0]);
            } catch (IOException e) {
                this.socket.close();
                throw e;
            }
        }

        private void writeFrame(int type, int flags, int stream, byte[] payload) throws IOException {
            ByteBuffer wire = ByteBuffer.allocate(9 + payload.length);
            wire.put((byte) (payload.length >>> 16)).put((byte) (payload.length >>> 8)).put((byte) payload.length);
            wire.put((byte) type).put((byte) flags).putInt(stream).put(payload);
            this.socket.getOutputStream().write(wire.array());
            this.socket.getOutputStream().flush();
        }

        private Frame readFrame() throws IOException {
            byte[] header = this.socket.getInputStream().readNBytes(9);
            assertEquals(9, header.length, "peer closed before a complete frame");
            int length = ((header[0] & 255) << 16) | ((header[1] & 255) << 8) | (header[2] & 255);
            assertTrue(length <= 16384, "frame exceeds this test's advertised limit");

            byte[] payload = this.socket.getInputStream().readNBytes(length);
            assertEquals(length, payload.length);
            Frame frame = new Frame(header[3] & 255, header[4] & 255, ByteBuffer.wrap(header).getInt(5) & 0x7fffffff, payload);
            if (frame.type == 4 && (frame.flags & 1) == 0) {
                writeFrame(4, 1, 0, new byte[0]);
            }
            return frame;
        }

        private String readResponse(int stream) throws Exception {
            ByteArrayOutputStream headers = new ByteArrayOutputStream();
            ByteArrayOutputStream body = new ByteArrayOutputStream();
            boolean receivedHeaders = false;

            for (int i = 0; i < 128; i++) {
                Frame frame = readFrame();
                if (frame.type == 4 || frame.type == 8) {
                    continue;
                }

                assertEquals(stream, frame.stream, "response stream");
                if (frame.type == 1 || frame.type == 9) {
                    headers.write(frame.payload);
                    if ((frame.flags & 4) != 0) {
                        MetaData response = this.decoder.decode(ByteBuffer.wrap(headers.toByteArray()));
                        assertInstanceOf(MetaData.Response.class, response);
                        assertEquals(200, ((MetaData.Response) response).getStatus());
                        receivedHeaders = true;
                    }
                } else {
                    assertEquals(0, frame.type, "expected response DATA");
                    body.write(frame.payload);
                }
                if ((frame.type == 0 || frame.type == 1) && (frame.flags & 1) != 0) {
                    assertTrue(receivedHeaders);
                    return body.toString(StandardCharsets.UTF_8);
                }
            }
            throw new AssertionError("response did not terminate");
        }

        @Override
        public void close() throws IOException {
            this.socket.close();
        }
    }

    private static final class Frame {
        private final int type;
        private final int flags;
        private final int stream;
        private final byte[] payload;

        private Frame(int type, int flags, int stream, byte[] payload) {
            this.type = type;
            this.flags = flags;
            this.stream = stream;
            this.payload = payload;
        }

        public int getType() {
            return this.type;
        }

        public int getFlags() {
            return this.flags;
        }

        public int getStream() {
            return this.stream;
        }

        public byte[] getPayload() {
            return this.payload;
        }

        @Override
        public boolean equals(Object obj) {
            return obj instanceof Frame other
                && this.type == other.type
                && this.flags == other.flags
                && this.stream == other.stream
                && java.util.Objects.equals(this.payload, other.payload);
        }

        @Override
        public int hashCode() {
            int hash = Integer.hashCode(this.type);
            hash = 31 * hash + Integer.hashCode(this.flags);
            hash = 31 * hash + Integer.hashCode(this.stream);
            hash = 31 * hash + java.util.Objects.hashCode(this.payload);
            return hash;
        }

        @Override
        public String toString() {
            return "Frame[type=" + this.type + ", flags=" + this.flags + ", stream=" + this.stream + ", payload=" + this.payload + "]";
        }
    }

    private static final class Servers implements AutoCloseable {
        private final NetManager      neta          = new NetManager();
        private final Server          jetty         = new Server();
        private final AtomicInteger   netaRequests  = new AtomicInteger();
        private final AtomicInteger   jettyRequests = new AtomicInteger();
        private final ServerConnector jettyConnector;
        private final int             netaPort;

        private Servers() throws Exception {
            this.jettyConnector = new ServerConnector(this.jetty, new HTTP2CServerConnectionFactory(new HttpConfiguration()));
            this.jettyConnector.setHost("127.0.0.1");
            this.jettyConnector.setPort(0);
            this.jetty.addConnector(this.jettyConnector);
            this.jetty.setHandler(new AbstractHandler() {
                @Override
                public void handle(String target, org.eclipse.jetty.server.Request base, HttpServletRequest request, HttpServletResponse response) throws IOException {
                    jettyRequests.incrementAndGet();
                    byte[] body = request.getHeader("x-repeat").getBytes(StandardCharsets.UTF_8);
                    response.setStatus(200);
                    response.setContentLength(body.length);
                    response.getOutputStream().write(body);
                    base.setHandled(true);
                }
            });

            try {
                this.jetty.start();
                this.netaPort = this.neta.bind(new InetSocketAddress("127.0.0.1", 0), ctx -> {
                    ctx.addLast("frame", new Http2FrameDuplex(true));
                    ctx.addLast("message", new Http2ObjectDuplex(true));
                    ctx.addLast("aggregate", new HttpServerDuplexAggregator());
                    ctx.addLastDecoder("echo", new ProtoHandler<FullHttpRequest, Object>() {
                        @Override
                        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<FullHttpRequest> src, ProtoSndQueue<Object> dst) throws Throwable {
                            while (src.hasMore()) {
                                FullHttpRequest request = src.takeMessage();
                                try {
                                    netaRequests.incrementAndGet();
                                    byte[] body = request.getString("x-repeat").getBytes(StandardCharsets.UTF_8);
                                    DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ByteBuf.wrap(body));
                                    response.streamId(request.streamId());
                                    response.setHeader(HttpHeaderNames.CONTENT_LENGTH, Integer.toString(body.length));
                                    context.sendData(response).onFailed(failed -> context.getChannel().closeNow());
                                } finally {
                                    request.release();
                                }
                            }
                            return ProtoStatus.Next;
                        }
                    });
                }, SoConfig.TCP()).getListenPort();
            } catch (Exception e) {
                close();
                throw e;
            }
        }

        private int[] ports() {
            return new int[] { this.jettyConnector.getLocalPort(), this.netaPort };
        }

        @Override
        public void close() throws Exception {
            try {
                this.neta.shutdown();
            } finally {
                this.jetty.stop();
                this.jetty.join();
            }
        }
    }
}
