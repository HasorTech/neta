/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.http2;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http2.*;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.NetManager;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoUtils;
import net.hasor.neta.channel.transport.virtual.VrtChannel;
import net.hasor.neta.channel.transport.virtual.VrtSoConfig;
import net.hasor.neta.channel.transport.virtual.VrtSocketAddress;
import net.hasor.neta.codec.http.*;
import net.hasor.neta.codec.http.h2.Http2FrameDuplex;
import net.hasor.neta.codec.http.h2.Http2ObjectDuplex;
import org.openjdk.jmh.annotations.*;

/** Steady-state HTTP/2 server exchanges over an established connection. */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@State(Scope.Thread)
public class Http2CodecBenchmark {
    private static final byte[] PREFACE  = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final String PATH     = "/api/items";
    private static final byte[] RESPONSE = "ok".getBytes(StandardCharsets.US_ASCII);
    private static final int    EXPECTED = PATH.length() + 7 + RESPONSE.length;

    @Param({ "get", "post", "fragmentedPost", "huffmanPost" })
    public        String                 profile;
    private       byte[]                 body;
    private       byte[][]               fragments;
    private       int                    dataStreamOffset;
    private       int                    streamId;
    private       NetManager             manager;
    private       VrtChannel             neta;
    private       EmbeddedChannel        netty;
    private       Http2ConnectionHandler nettyCodec;
    private       ChannelHandlerContext  nettyContext;
    private final RequestObservation     netaRequest  = new RequestObservation();
    private final RequestObservation     nettyRequest = new RequestObservation();

    @Setup(Level.Trial)
    public void prepareRequests() throws Exception {
        this.body = this.profile.equals("get") ? new byte[0] : new byte[1024];
        Arrays.fill(this.body, (byte) 7);
        DefaultHttp2Headers fields = new DefaultHttp2Headers();
        fields.method(this.body.length == 0 ? "GET" : "POST");
        fields.scheme("http");
        fields.path(PATH);
        fields.authority("example.test");
        fields.add("accept", "application/json");
        if (this.body.length > 0) {
            fields.add("content-type", "application/octet-stream");
            fields.addInt("content-length", this.body.length);
        }

        // Never-indexed fields make the request block independent of the previous streams.
        int huffmanThreshold = this.profile.equals("huffmanPost") ? 0 : 512;
        DefaultHttp2HeadersEncoder encoder = new DefaultHttp2HeadersEncoder(Http2HeadersEncoder.ALWAYS_SENSITIVE, false, 16, huffmanThreshold);
        io.netty.buffer.ByteBuf output = Unpooled.buffer();
        try {
            encoder.encodeHeaders(1, fields, output);
            byte[] fieldsBlock = new byte[output.readableBytes()];
            output.readBytes(fieldsBlock);
            this.prepareWireRequests(fieldsBlock);
        } finally {
            output.release();
        }
    }

    @Setup(Level.Iteration)
    public void openConnections() throws Throwable {
        this.streamId = 3;
        this.manager = new NetManager();
        this.neta = (VrtChannel) this.manager.connectSync(new VrtSocketAddress(301), ctx -> {
            ctx.addLast("frame", new Http2FrameDuplex(true));
            ctx.addLast("message", new Http2ObjectDuplex(true));
            ctx.addLastDecoder("observe", (context, input, output) -> {
                while (input.hasMore()) {
                    Object item = input.takeMessage();
                    try {
                        if (item instanceof HttpRequest request) {
                            check(request.streamId() == this.streamId - 2 && !request.isBad(), "unexpected Neta request");
                            this.netaRequest.headers(request.uri(), request.method() == HttpMethod.POST);
                        }
                        if (item instanceof HttpContent content) {
                            ByteBuf bytes = content.content();
                            int length = bytes.readableBytes();
                            this.netaRequest.body(length, length == 0 ? 0 : bytes.getByte(length - 1));
                            this.netaRequest.ended = item instanceof LastHttpContent;
                        }
                    } finally {
                        SoUtils.release(item);
                    }
                }
                return ProtoStatus.Next;
            });
        }, VrtSoConfig.asServer());

        this.nettyCodec = new Http2ConnectionHandlerBuilder().server(true).frameListener(new NettyRequestReader()).build();
        this.netty = new EmbeddedChannel(this.nettyCodec);
        this.nettyContext = this.netty.pipeline().context(this.nettyCodec);

        byte[] settings = frame(4, 0, 0, new byte[0]);
        byte[] startup = Arrays.copyOf(PREFACE, PREFACE.length + settings.length);
        System.arraycopy(settings, 0, startup, PREFACE.length, settings.length);
        for (Object item : this.neta.receiveDataAndReturning(ByteBuf.wrap(startup))) {
            SoUtils.release(item);
        }
        this.netty.writeInbound(Unpooled.wrappedBuffer(startup));
        this.drainNettyOutput();

        // Keep outbound connection credit available for the long-lived response stream sequence.
        byte[] credit = frame(8, 0, 0, new byte[] { 0x3f, (byte) 0xff, 0, 0 });
        for (Object item : this.neta.receiveDataAndReturning(ByteBuf.wrap(credit))) {
            SoUtils.release(item);
        }
        this.netty.writeInbound(Unpooled.wrappedBuffer(credit));
        this.drainNettyOutput();
    }

    @TearDown(Level.Iteration)
    public void closeConnections() throws Exception {
        try {
            this.netty.finishAndReleaseAll();
        } finally {
            this.manager.shutdown();
        }
    }

    @Benchmark
    public int neta_exchange() throws Throwable {
        int stream = this.nextStream();
        this.netaRequest.reset();
        this.setStreamId(stream);
        for (byte[] fragment : this.fragments) {
            for (Object item : this.neta.receiveDataAndReturning(ByteBuf.wrap(fragment))) {
                SoUtils.release(item);
            }
        }
        this.netaRequest.verify(this.body.length);

        DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_2_0, HttpStatus.OK, ByteBuf.wrap(RESPONSE));
        response.streamId(stream);
        int responseBytes = 0;
        for (Object item : this.neta.sendDataAndReturning(response)) {
            try {
                check(item instanceof ByteBuf, "unexpected Neta output");
                responseBytes += ((ByteBuf) item).readableBytes();
            } finally {
                SoUtils.release(item);
            }
        }
        check(responseBytes >= 9 + RESPONSE.length, "Neta did not emit a response");
        return EXPECTED;
    }

    @Benchmark
    public int netty_exchange() {
        int stream = this.nextStream();
        this.nettyRequest.reset();
        this.setStreamId(stream);
        for (byte[] fragment : this.fragments) {
            this.netty.writeInbound(Unpooled.wrappedBuffer(fragment));
        }
        this.nettyRequest.verify(this.body.length);
        this.nettyCodec.encoder().writeHeaders(this.nettyContext, stream, new DefaultHttp2Headers().status("200"), 0, false, this.nettyContext.newPromise());
        var written = this.nettyCodec.encoder().writeData(this.nettyContext, stream, Unpooled.wrappedBuffer(RESPONSE), 0, true, this.nettyContext.newPromise());
        this.nettyCodec.flush(this.nettyContext);
        written.syncUninterruptibly();
        check(this.drainNettyOutput() >= 9 + RESPONSE.length, "Netty did not emit a response");
        return EXPECTED;
    }

    private int nextStream() {
        int id = this.streamId;
        this.streamId += 2;
        return id;
    }

    private void prepareWireRequests(byte[] fieldsBlock) {
        byte[] headerFrame = frame(1, this.body.length == 0 ? 5 : 4, 0, fieldsBlock);
        if (this.body.length == 0) {
            this.fragments = new byte[][] { headerFrame };
            return;
        }

        byte[] dataFrame = frame(0, 1, 0, this.body);
        if (this.profile.equals("fragmentedPost")) {
            this.fragments = new byte[][] { headerFrame, Arrays.copyOf(dataFrame, 13), Arrays.copyOfRange(dataFrame, 13, dataFrame.length) };
            return;
        }

        byte[] message = Arrays.copyOf(headerFrame, headerFrame.length + dataFrame.length);
        System.arraycopy(dataFrame, 0, message, headerFrame.length, dataFrame.length);
        this.fragments = new byte[][] { message };
        this.dataStreamOffset = headerFrame.length + 5;
    }

    private void setStreamId(int stream) {
        writeStreamId(this.fragments[0], 5, stream);
        if (this.body.length > 0) {
            if (this.fragments.length > 1) {
                writeStreamId(this.fragments[1], 5, stream);
            } else {
                writeStreamId(this.fragments[0], this.dataStreamOffset, stream);
            }
        }
    }

    private static void writeStreamId(byte[] wire, int offset, int stream) {
        wire[offset] = (byte) (stream >>> 24);
        wire[offset + 1] = (byte) (stream >>> 16);
        wire[offset + 2] = (byte) (stream >>> 8);
        wire[offset + 3] = (byte) stream;
    }

    private static byte[] frame(int type, int flags, int stream, byte[] payload) {
        byte[] wire = new byte[9 + payload.length];
        wire[0] = (byte) (payload.length >>> 16);
        wire[1] = (byte) (payload.length >>> 8);
        wire[2] = (byte) payload.length;
        wire[3] = (byte) type;
        wire[4] = (byte) flags;
        writeStreamId(wire, 5, stream);
        System.arraycopy(payload, 0, wire, 9, payload.length);
        return wire;
    }

    private int drainNettyOutput() {
        int length = 0;
        io.netty.buffer.ByteBuf bytes;
        while ((bytes = this.netty.readOutbound()) != null) {
            length += bytes.readableBytes();
            bytes.release();
        }
        return length;
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }

    private final class NettyRequestReader extends Http2FrameAdapter {
        @Override
        public void onHeadersRead(ChannelHandlerContext ctx, int stream, Http2Headers fields, int dependency, short weight, boolean exclusive, int padding, boolean endStream) {
            check(stream == streamId - 2, "unexpected Netty request");
            nettyRequest.headers(fields.path().toString(), "POST".contentEquals(fields.method()));
            nettyRequest.ended = endStream;
        }

        @Override
        public int onDataRead(ChannelHandlerContext ctx, int stream, io.netty.buffer.ByteBuf content, int padding, boolean endStream) {
            check(stream == streamId - 2, "unexpected Netty content");
            int length = content.readableBytes();
            nettyRequest.body(length, length == 0 ? 0 : content.getByte(content.writerIndex() - 1));
            nettyRequest.ended = endStream;
            return length + padding;
        }
    }

    private static final class RequestObservation {
        private int     headers;
        private int     length;
        private int     lastByte;
        private boolean post;
        private boolean ended;

        private void reset() {
            this.headers = 0;
            this.length = 0;
            this.lastByte = 0;
            this.post = false;
            this.ended = false;
        }

        private void headers(String path, boolean post) {
            check(PATH.equals(path), "unexpected request target");
            this.headers++;
            this.post = post;
        }

        private void body(int length, int lastByte) {
            if (length > 0) {
                this.length += length;
                this.lastByte = lastByte;
            }
        }

        private void verify(int expectedLength) {
            // Check response framing and body length.
            check(this.headers == 1 && this.ended && this.length == expectedLength &&
                    // Verify the request method and final payload byte.
                    this.post == (expectedLength > 0) && this.lastByte == (expectedLength > 0 ? 7 : 0), "request was not decoded completely");
        }
    }
}
