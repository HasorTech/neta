/*
 * Copyright 2015-2022 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package net.hasor.neta.codec.http.h3.frames;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.channel.transport.quic.QuicVarInt;
import net.hasor.neta.codec.http.HttpProtocolConnectionException;
import net.hasor.neta.codec.http.h3.*;
import org.junit.jupiter.api.Test;
import static net.hasor.neta.codec.http.h3.Http3Frame.*;
import static net.hasor.neta.codec.http.h3.Http3FrameType.*;
import static net.hasor.neta.codec.http.h3.Http3StreamType.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * HTTP/3 frame 解码器，对应 RFC 9114 第 6.2 节（单向 stream）和第 7.1 节（frame 布局）。
 */
class Http3FrameDecodeBoundaryTest extends Http3CodecTestSupport {
    private static final byte[] EMPTY = new byte[0];

    private Http3FrameDecoder decoder;
    private ProtoContext      context;

    private ProtoContext context() throws IOException {
        if (this.context == null) {
            this.context = openCodecContext();
        }
        return this.context;
    }

    private Http3FrameDecoder reset(boolean serverMode) throws Throwable {
        this.decoder = new Http3FrameDecoder(serverMode, SERVER_H3_SETTINGS);
        this.decoder.onInit(name, poolSize, this.context());
        return this.decoder;
    }

    private static Http3Frame request(long type, boolean fin, String payload) {
        return new Http3Frame(type, 0, fin, hex(payload));
    }

    private static Http3Frame event(long type, long streamId, long streamType, String payload, boolean fin) {
        return new Http3Frame(type, streamId, streamType, hex(payload), 0, hex(payload).length, fin);
    }

    private static List<Http3Frame> take(SimpleProtoSndQueue<Http3Frame> queue) {
        List<Http3Frame> result = new ArrayList<>();
        while (queue.size() > 0) {
            result.add(queue.poll());
        }
        return result;
    }

    /** 把数据块交给解码器，它们属于同一个 stream，最后一块带 fin。 */
    private List<Http3Frame> feed(long streamId, ByteBuf... chunks) throws Throwable {
        SimpleProtoSndQueue<Http3Frame> out = new SimpleProtoSndQueue<>();
        assertEquals(ProtoStatus.Next, this.feed(streamId, out, chunks));
        return take(out);
    }

    private ProtoStatus feed(long streamId, SimpleProtoSndQueue<Http3Frame> dst, ByteBuf... chunks) throws Throwable {
        ProtoQueue<ByteBuf> in = new ProtoQueue<>(-1);
        for (int i = 0; i < chunks.length; i++) {
            this.decoder.pushFallbackMeta(streamId, i == chunks.length - 1);
            in.offerMessage(chunks[i]);
        }
        try {
            ProtoStatus status = this.decoder.onMessage(this.context(), in, dst);
            assertFalse(in.hasMore(), "the decoder consumed its input");
            return status;
        } finally {
            in.clearAndRelease();
        }
    }

    /** 交给解码器一块数据，fin 由参数决定。 */
    private ProtoStatus feedChunk(long streamId, boolean fin, ByteBuf chunk, SimpleProtoSndQueue<Http3Frame> dst) throws Throwable {
        ProtoQueue<ByteBuf> in = new ProtoQueue<>(-1);
        this.decoder.pushFallbackMeta(streamId, fin);
        in.offerMessage(chunk);
        try {
            ProtoStatus status = this.decoder.onMessage(this.context(), in, dst);
            assertFalse(in.hasMore(), "the decoder consumed its input");
            return status;
        } finally {
            in.clearAndRelease();
        }
    }

    private ProtoStatus processEmpty(SimpleProtoSndQueue<Http3Frame> dst) throws Throwable {
        return this.decoder.onMessage(this.context(), ProtoQueue.emptyRcv(), dst);
    }

    /** 投递输入结束事件，并返回它被推迟的完成 Future。 */
    private CompletableFuture<Void> close(boolean local) throws Throwable {
        SoInputCloseEvent close = new SoInputCloseEvent(local);
        SoEvent event = SoEventObject.of(this.context().getChannel(), SoInputCloseEvent.class, close);
        assertFalse(this.decoder.onEvent(this.context(), event), "the decoder consumes the close notification");
        return close.defer();
    }

    private HttpProtocolConnectionException connectionError(long streamId, String wire) throws Throwable {
        HttpProtocolConnectionException error = assertThrows(HttpProtocolConnectionException.class, () -> this.feed(streamId, buf(wire)), "wire " + wire);
        assertEquals(ProtoStatus.Abort, this.processEmpty(new SimpleProtoSndQueue<>()), "the decoder is terminal after a connection error");
        return error;
    }

    // ========================= 请求 stream =========================

    @Test
    void messageWithoutMetadataIsACompleteStream() throws Throwable {
        this.reset(true);
        ProtoQueue<ByteBuf> in = new ProtoQueue<>(-1);
        SimpleProtoSndQueue<Http3Frame> out = new SimpleProtoSndQueue<>();
        in.offerMessage(buf(frame(HEADERS, "d1")));
        in.offerMessage(buf(frame(DATA, "616263")));
        in.offerMessage(buf(EMPTY));

        assertEquals(ProtoStatus.Next, this.decoder.onMessage(this.context(), in, out));
        assertEquals(List.of(request(HEADERS, true, "d1"), new Http3Frame(DATA, 4, true, hex("616263"))), take(out));
    }

    @Test
    void lastFrameOfTheStreamCarriesFin() throws Throwable {
        this.reset(true);
        byte[] wire = join(frame(HEADERS, "d1"), frame(DATA, "6162"), frame(HEADERS, "0fac"));
        assertEquals(List.of(//
                        request(HEADERS, false, "d1"), //
                        request(DATA, false, "6162"), //
                        request(HEADERS, true, "0fac")), //
                this.feed(0, buf(wire)));
    }

    @Test
    void framesAreReassembledAcrossEverySplit() throws Throwable {
        byte[] wire = join(frame(HEADERS, "0000d1"), frame(DATA, "616263"), frame(HEADERS, "0fac"));
        List<Http3Frame> expected = List.of(request(HEADERS, false, "0000d1"), request(DATA, false, "616263"), request(HEADERS, true, "0fac"));

        for (int split = 1; split < wire.length; split++) {
            this.reset(true);
            ByteBuf head = buf(Arrays.copyOfRange(wire, 0, split));
            ByteBuf tail = buf(Arrays.copyOfRange(wire, split, wire.length));
            assertEquals(expected, this.feed(0, head, tail), "split at " + split);
        }

        this.reset(true);
        ByteBuf[] singleBytes = new ByteBuf[wire.length];
        for (int i = 0; i < wire.length; i++) {
            singleBytes[i] = buf(Arrays.copyOfRange(wire, i, i + 1));
        }
        assertEquals(expected, this.feed(0, singleBytes));
    }

    @Test
    void zeroLengthFramesAreDelivered() throws Throwable {
        this.reset(true);
        assertEquals(List.of(request(DATA, false, ""), request(HEADERS, true, "")), this.feed(0, buf(join(frame(DATA, ""), frame(HEADERS, "")))));
    }

    @Test
    void unknownAndReservedFramesAreSkipped() throws Throwable {
        this.reset(true);
        byte[] wire = join(frame(0x21, "ff00"), frame(HEADERS, "d1"), frame(0x0a, ""), frame(DATA, "aabb"));
        assertEquals(List.of(request(HEADERS, false, "d1"), request(DATA, true, "aabb")), this.feed(0, buf(wire)));

        // A reserved frame that is itself split across two chunks.
        this.reset(true);
        byte[] reserved = frame(0x21, "aabbccdd");
        ByteBuf head = buf(Arrays.copyOfRange(reserved, 0, 3));
        ByteBuf tail = buf(join(Arrays.copyOfRange(reserved, 3, reserved.length), frame(HEADERS, "d1")));
        assertEquals(List.of(request(HEADERS, true, "d1")), this.feed(0, head, tail));
    }

    @Test
    void skippingSplitUnknownFramePreservesDataOnBothSides() throws Throwable {
        this.reset(true);
        // 未知帧跨两个缓冲区，前后的 DATA 各自从零开始计算负载。
        ByteBuf first = buf(join(frame(DATA, "0102"), hex("21 03 aa")));
        ByteBuf last = buf(join(hex("bb cc"), frame(DATA, "0304")));
        List<Http3Frame> frames = this.feed(0, first, last);
        assertEquals(List.of(request(DATA, false, "0102"), request(DATA, true, "0304")), frames);
    }

    @Test
    void dataIsStreamedInBatches() throws Throwable {
        this.reset(true);
        byte[] body = new byte[20000];
        for (int i = 0; i < body.length; i++) {
            body[i] = (byte) (i % 251);
        }
        byte[] wire = join(frame(DATA, body), frame(HEADERS, "0fac"));
        ByteBuf[] chunks = {//
                buf(Arrays.copyOfRange(wire, 0, 6000)), //
                buf(Arrays.copyOfRange(wire, 6000, 12000)), //
                buf(Arrays.copyOfRange(wire, 12000, wire.length)) };

        List<Http3Frame> frames = this.feed(0, chunks);
        assertEquals(3, frames.size(), "" + frames);
        assertEquals(DATA, frames.get(0).type());
        assertEquals(8192, frames.get(0).payloadLength());
        assertFalse(frames.get(0).fin());
        assertEquals(DATA, frames.get(1).type());
        assertEquals(20000 - 8192, frames.get(1).payloadLength());
        assertFalse(frames.get(1).fin());
        assertEquals(request(HEADERS, true, "0fac"), frames.get(2));
        assertArrayEquals(body, join(frames.get(0).payloadCopy(), frames.get(1).payloadCopy()), "DATA payload keeps its byte order");
    }

    @Test
    void smallDataFragmentsWaitForTheBatchSize() throws Throwable {
        this.reset(true);
        SimpleProtoSndQueue<Http3Frame> out = new SimpleProtoSndQueue<>();
        byte[] wire = frame(DATA, "00010203040506070809");
        assertEquals(ProtoStatus.Next, this.feedChunk(0, false, buf(Arrays.copyOfRange(wire, 0, 6)), out));
        assertTrue(take(out).isEmpty(), "a partial DATA frame below the batch size is held back");

        assertEquals(ProtoStatus.Next, this.feedChunk(0, false, buf(Arrays.copyOfRange(wire, 6, wire.length)), out));
        assertEquals(List.of(request(DATA, false, "00010203040506070809")), take(out), "the frame is delivered once it is complete");
    }

    @Test
    void http2ReservedFrameTypesAreConnectionErrors() throws Throwable {
        for (long type : new long[] { 0x02, 0x06, 0x08, 0x09 }) {
            this.reset(true);
            assertEquals(Http3ErrorCode.H3_FRAME_UNEXPECTED, this.connectionError(0, toHex(frame(type, "00"))).errorCode(), "frame type " + type);
        }
    }

    @Test
    void framesOnTheWrongStreamAreConnectionErrors() throws Throwable {
        // SETTINGS and GOAWAY only travel on the control stream.
        this.reset(true);
        assertEquals(Http3ErrorCode.H3_FRAME_UNEXPECTED, this.connectionError(0, toHex(frame(SETTINGS, "0103"))).errorCode());
        this.reset(true);
        assertEquals(Http3ErrorCode.H3_FRAME_UNEXPECTED, this.connectionError(0, toHex(frame(GOAWAY, "00"))).errorCode());

        // DATA and PUSH_PROMISE do not belong to the control stream.
        this.reset(true);
        assertEquals(Http3ErrorCode.H3_FRAME_UNEXPECTED, this.connectionError(2, "00" + toHex(frame(DATA, "61"))).errorCode());
        this.reset(true);
        assertEquals(Http3ErrorCode.H3_FRAME_UNEXPECTED, this.connectionError(2, "00" + toHex(frame(PUSH_PROMISE, "00d1"))).errorCode());

        // PUSH_PROMISE is only sent on a request stream.
        this.reset(true);
        assertEquals(Http3ErrorCode.H3_FRAME_UNEXPECTED, this.connectionError(2, "0100" + toHex(frame(PUSH_PROMISE, "00d1"))).errorCode());
    }

    @Test
    void oversizedFramesAreRejectedBeforeTheirPayloadArrives() throws Throwable {
        Http3Settings settings = new Http3Settings(SERVER_H3_SETTINGS).maxFieldSectionSize(1024);
        Runnable useLimitedDecoder = () -> {
            this.decoder = new Http3FrameDecoder(true, settings);
            try {
                this.decoder.onInit(name, poolSize, this.context());
            } catch (Throwable e) {
                throw new IllegalStateException(e);
            }
        };

        // SETTINGS_MAX_FIELD_SECTION_SIZE of 1024 allows a compressed block of at most 1024 * 4 + 1024 bytes.
        useLimitedDecoder.run();
        assertEquals(Http3ErrorCode.H3_FRAME_ERROR, this.connectionError(0, toHex(join(QuicVarInt.encode(HEADERS), QuicVarInt.encode(5121L)))).errorCode());

        useLimitedDecoder.run();
        assertEquals(5120, this.feed(0, buf(frame(HEADERS, new byte[5120]))).get(0).payloadLength(), "a block of exactly the limit is accepted");

        // Connection-level frames are capped at 64 KiB.
        this.reset(true);
        assertEquals(Http3ErrorCode.H3_FRAME_ERROR, this.connectionError(2, "00" + toHex(join(QuicVarInt.encode(SETTINGS), QuicVarInt.encode(64L * 1024 + 1)))).errorCode());
    }

    @Test
    void truncatedFrameAtEndOfStreamIsAConnectionError() throws Throwable {
        String[][] vectors = { { "0", "01 40" },                   // partial frame header
                { "0", "00 05 61" },               // partial DATA payload
                { "0", "01 03 d1" },               // partial HEADERS payload
                { "0", "21 02 61" },               // partial reserved frame
                { "2", "00 04 01" },               // control stream, SETTINGS without its payload
                { "2", "01 05 00 0a d1" },         // push stream, truncated DATA
        };
        for (String[] vector : vectors) {
            this.reset(true);
            assertEquals(Http3ErrorCode.H3_FRAME_ERROR, this.connectionError(Long.parseLong(vector[0]), vector[1]).errorCode(), vector[1]);
        }
    }

    @Test
    void clientRejectsServerInitiatedBidirectionalStream() throws Throwable {
        this.reset(false);
        assertEquals(Http3ErrorCode.H3_STREAM_CREATION_ERROR, this.connectionError(1, toHex(frame(HEADERS, "d1"))).errorCode());

        this.reset(true);
        assertEquals(List.of(new Http3Frame(HEADERS, 1, true, hex("d1"))), this.feed(1, buf(frame(HEADERS, "d1"))));
        this.reset(false);
        assertEquals(List.of(request(HEADERS, true, "d1")), this.feed(0, buf(frame(HEADERS, "d1"))));
    }

    // ========================= 单向 stream =========================

    @Test
    void controlStreamIsParsedAfterItsType() throws Throwable {
        List<Http3Frame> expected = List.of(//
                event(STREAM_OPEN, 2, CONTROL, "", false), //
                event(SETTINGS, 2, CONTROL, "0103064064", false), //
                event(GOAWAY, 2, CONTROL, "0a", true));

        this.reset(true);
        assertEquals(expected, this.feed(2, buf(join(hex("00"), frame(SETTINGS, "01 03 06 40 64"), frame(GOAWAY, "0a")))));

        this.reset(true);
        assertEquals(expected, this.feed(2, buf(hex("00")), buf(join(frame(SETTINGS, "01 03 06 40 64"), frame(GOAWAY, "0a")))));

        // A control stream that carries nothing but its type.
        this.reset(true);
        assertEquals(List.of(event(STREAM_OPEN, 2, CONTROL, "", false), event(END_OF_STREAM, 2, CONTROL, "", true)), this.feed(2, buf(hex("00"))));
    }

    @Test
    void pushStreamCarriesItsPushId() throws Throwable {
        this.reset(true);
        assertEquals(List.of(//
                        event(STREAM_OPEN, 2, PUSH, "05", false), //
                        event(HEADERS, 2, PUSH, "d1", false), //
                        event(DATA, 2, PUSH, "61", true)), //
                this.feed(2, buf(join(hex("01 05"), frame(HEADERS, "d1"), frame(DATA, "61")))));

        // A Push ID that does not fit one byte, split across two chunks.
        this.reset(true);
        assertEquals(List.of(event(STREAM_OPEN, 2, PUSH, "55cd", false), event(END_OF_STREAM, 2, PUSH, "", true)), this.feed(2, buf(hex("01 55")), buf(hex("cd"))));
    }

    @Test
    void qpackStreamsAreDeliveredRaw() throws Throwable {
        this.reset(true);
        assertEquals(List.of(event(STREAM_OPEN, 2, QPACK_ENCODER, "", false), event(RAW, 2, QPACK_ENCODER, "ff0200", true)), this.feed(2, buf(hex("02 ff 02 00"))));
        assertEquals(List.of(event(STREAM_OPEN, 6, QPACK_DECODER, "", false), event(RAW, 6, QPACK_DECODER, "01", true)), this.feed(6, buf(hex("03 01"))));

        this.reset(true);
        assertEquals(List.of(//
                        event(STREAM_OPEN, 2, QPACK_ENCODER, "", false), //
                        event(RAW, 2, QPACK_ENCODER, "ff", false), //
                        event(RAW, 2, QPACK_ENCODER, "0200", true)), //
                this.feed(2, buf(hex("02 ff")), buf(hex("02 00"))));
    }

    @Test
    void reservedAndUnknownStreamTypesAreDeliveredRaw() throws Throwable {
        this.reset(true);
        assertEquals(List.of(event(STREAM_OPEN, 2, 0x21, "", false), event(RAW, 2, 0x21, "000102", true)), this.feed(2, buf(hex("21 00 01 02"))));
        assertEquals(List.of(event(STREAM_OPEN, 2, 0x40, "", false), event(END_OF_STREAM, 2, 0x40, "", true)), this.feed(2, buf(hex("40 40"))));
        assertEquals(List.of(event(STREAM_OPEN, 2, 0x0a, "", false), event(RAW, 2, 0x0a, "01", true)), this.feed(2, buf(hex("0a 01"))));
        // The type 0x21 spelled as an eight byte integer.
        assertEquals(List.of(event(STREAM_OPEN, 2, 0x21, "", false), event(END_OF_STREAM, 2, 0x21, "", true)), this.feed(2, buf(hex("c0 00 00 00 00 00 00 21"))));
    }

    @Test
    void uniStreamClosedBeforeItsTypeOrPushIdIsReadIsTolerated() throws Throwable {
        this.reset(true);
        assertTrue(this.feed(2, buf(hex("c0 00"))).isEmpty(), "partial stream type");
        assertTrue(this.feed(2, buf(hex("01"))).isEmpty(), "push stream without a Push ID");
        assertTrue(this.feed(2, buf(hex("01 55"))).isEmpty(), "partial Push ID");
        assertTrue(this.feed(2, buf(EMPTY)).isEmpty(), "empty uni stream");
    }

    // ========================= stream 的结束 =========================

    @Test
    void peerEndOfStreamIsReportedOnce() throws Throwable {
        this.reset(true);
        SimpleProtoSndQueue<Http3Frame> out = new SimpleProtoSndQueue<>();
        assertEquals(ProtoStatus.Next, this.feedChunk(0, false, buf(frame(HEADERS, "d1")), out));
        assertEquals(List.of(request(HEADERS, false, "d1")), take(out));

        CompletableFuture<Void> completion = this.close(false);
        assertEquals(ProtoStatus.Next, this.processEmpty(out));
        assertEquals(List.of(new Http3Frame(END_OF_STREAM, 0, REQUEST, EMPTY, 0, 0, true)), take(out));
        assertTrue(completion.isDone(), "the end of the stream is acknowledged after the marker was delivered");

        assertEquals(ProtoStatus.Next, this.processEmpty(out));
        assertTrue(take(out).isEmpty());
    }

    @Test
    void reusableCloseSignalIsFinalizedInTheSamePass() throws Throwable {
        this.reset(true);
        SimpleProtoSndQueue<Http3Frame> out = new SimpleProtoSndQueue<>();
        assertEquals(ProtoStatus.Next, this.feedChunk(0, false, buf(frame(HEADERS, "d1")), out));
        take(out);

        SoEvent event = SoEventObject.of(this.context().getChannel(), SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
        assertFalse(this.decoder.onEvent(this.context(), event));
        assertEquals(ProtoStatus.Next, this.processEmpty(out));
        assertEquals(List.of(new Http3Frame(END_OF_STREAM, 0, REQUEST, EMPTY, 0, 0, true)), take(out));
    }

    @Test
    void localCloseNeitherFinishesNorFailsTheStream() throws Throwable {
        this.reset(true);
        SimpleProtoSndQueue<Http3Frame> out = new SimpleProtoSndQueue<>();
        assertEquals(ProtoStatus.Next, this.feedChunk(0, false, buf(hex("01 03 d1")), out));

        CompletableFuture<Void> completion = this.close(true);
        assertEquals(ProtoStatus.Next, this.processEmpty(out));
        assertTrue(take(out).isEmpty(), "a stream the application stopped reading produces neither a marker nor an error");
        assertTrue(completion.isDone());
    }

    @Test
    void truncatedDataDeliversWhatArrivedBeforeTheError() throws Throwable {
        this.reset(true);
        SimpleProtoSndQueue<Http3Frame> out = new SimpleProtoSndQueue<>();
        assertEquals(ProtoStatus.Next, this.feedChunk(0, false, buf(hex("00 0a 00 01")), out));
        assertTrue(take(out).isEmpty());

        this.close(false);
        HttpProtocolConnectionException error = assertThrows(HttpProtocolConnectionException.class, () -> this.processEmpty(out));
        assertEquals(Http3ErrorCode.H3_FRAME_ERROR, error.errorCode());
        assertEquals(List.of(request(DATA, false, "0001")), take(out), "the received bytes are handed over before the error");
    }

    @Test
    void decoderWaitsWhenTheOutputQueueIsFull() throws Throwable {
        this.reset(true);
        BoundedProtoSndQueue<Http3Frame> bounded = new BoundedProtoSndQueue<>(1);
        ProtoQueue<ByteBuf> in = new ProtoQueue<>(-1);
        this.decoder.pushFallbackMeta(0, false);
        in.offerMessage(buf(join(frame(DATA, "01"), frame(DATA, "02"), frame(DATA, "03"))));

        assertEquals(ProtoStatus.Stop, this.decoder.onMessage(this.context(), in, bounded));
        assertEquals(1, bounded.size());
        assertEquals(1, in.queueSize(), "the message stays queued while its remaining bytes wait for a slot");
        assertEquals(request(DATA, false, "01"), bounded.poll());

        assertEquals(ProtoStatus.Stop, this.decoder.onMessage(this.context(), in, bounded));
        assertEquals(request(DATA, false, "02"), bounded.poll());

        assertEquals(ProtoStatus.Next, this.decoder.onMessage(this.context(), in, bounded));
        assertEquals(request(DATA, false, "03"), bounded.poll());
        assertFalse(in.hasMore());

        // The end marker waits for a slot as well, and only then the end of the stream is acknowledged.
        assertEquals(ProtoStatus.Next, this.feedChunk(0, false, buf(frame(DATA, "04")), bounded));
        assertEquals(request(DATA, false, "04"), bounded.poll());

        CompletableFuture<Void> completion = this.close(false);
        bounded.offerMessage(request(DATA, false, ""));
        assertEquals(ProtoStatus.Stop, this.processEmpty(bounded));
        assertFalse(completion.isDone());
        bounded.poll();

        assertEquals(ProtoStatus.Next, this.processEmpty(bounded));
        assertEquals(List.of(new Http3Frame(END_OF_STREAM, 0, REQUEST, EMPTY, 0, 0, true)), take(bounded));
        assertTrue(completion.isDone());
    }
}
