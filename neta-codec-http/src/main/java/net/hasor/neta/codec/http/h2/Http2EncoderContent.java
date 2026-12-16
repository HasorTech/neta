/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.util.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.codec.http.HttpHeaders;
import net.hasor.neta.codec.http.HttpObject;
import net.hasor.neta.codec.http.HttpProtocolConnectionException;

/** Connection-wide HPACK/order state; application cursors and queue ownership are per stream. */
class Http2EncoderContent {
    private final HpackEncoder                   hpackEncoder = new HpackEncoder(4096);
    private       long                           nextStreamId;
    private       long                           currentStreamId;
    private       boolean                        prefaceSent;
    private final Map<Long, Http2OutboundStream> streams      = new LinkedHashMap<>();
    private final Queue<Http2Frame>              preface      = new ArrayDeque<>();
    private final Queue<Object>                  controls     = new ArrayDeque<>();
    private       PendingHeaders                 headers;
    private       boolean                        encoding;
    private       boolean                        released;
    private       boolean                        closingAfterErrorGoaway;

    Http2EncoderContent(boolean serverMode) {
        this.nextStreamId = serverMode ? 2 : 1;
    }

    boolean isPrefaceSent() {
        return this.prefaceSent;
    }

    void markPrefaceSent() {
        this.prefaceSent = true;
    }

    void queuePreface(Http2Frame frame) {
        this.preface.add(frame);
    }

    boolean hasPendingPreface() {
        return !this.preface.isEmpty();
    }

    Http2Frame pollPrefaceFrame() {
        return this.preface.poll();
    }

    int pendingPrefaceFrames() {
        return this.preface.size();
    }

    boolean hasStreams() {
        return !this.streams.isEmpty();
    }

    Http2OutboundStream findStream(long streamId) {
        return this.streams.get(streamId);
    }

    Iterable<Http2OutboundStream> trackedStreams() {
        return Collections.unmodifiableCollection(this.streams.values());
    }

    Iterator<Http2OutboundStream> drainStreams() {
        return this.streams.values().iterator();
    }

    boolean beginEncoding() {
        if (this.encoding) {
            return false;
        }

        this.encoding = true;
        return true;
    }

    void finishEncoding() {
        this.encoding = false;
    }

    boolean isEncoding() {
        return this.encoding;
    }

    boolean isReleased() {
        return this.released;
    }

    boolean isClosingAfterError() {
        return this.closingAfterErrorGoaway;
    }

    void closeAfterErrorGoaway() {
        this.closingAfterErrorGoaway = true;
    }

    void stageHeaderBlock(long streamId, long promisedStreamId, byte[] block, boolean endStream) {
        this.headers = new PendingHeaders(streamId, promisedStreamId, block, endStream);
    }

    boolean hasOpenHeaderBlock() {
        return this.headers != null;
    }

    long openHeaderBlockStreamId() {
        return this.headers == null ? -1 : this.headers.streamId;
    }

    Http2Frame nextHeaderFrame(int maxFrameSize) {
        return this.headers.nextFrame(maxFrameSize);
    }

    boolean headerBlockEndsStream() {
        return this.headers.endStream;
    }

    void finishHeaderBlock() {
        this.headers = null;
    }

    long currentStreamId() {
        return this.currentStreamId;
    }

    void setCurrentStreamId(long streamId) {
        this.currentStreamId = streamId;
    }

    long allocateNextStreamId() {
        long id = this.nextStreamId;
        if (id > Http2Frame.MAX_STREAM_ID) {
            // RFC 9113 Section 5.1.1: the local stream identifier space is exhausted; the
            // connection error path emits GOAWAY with the final stream identifier.
            throw new HttpProtocolConnectionException(Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: local stream identifiers exhausted");
        }

        this.nextStreamId += 2;
        this.currentStreamId = id;
        return id;
    }

    void reserveStreamId(long streamId) {
        Http2Frame.requireWireStreamId(streamId);
        if ((streamId & 1) == (this.nextStreamId & 1)) {
            this.nextStreamId = Math.max(this.nextStreamId, streamId + 2);
        }
    }

    Http2OutboundStream stream(Http2Stream stream, ProtoRcvQueue<HttpObject> input) {
        Http2OutboundStream outbound = this.streams.get(stream.streamId());
        if (outbound == null) {
            String key = "http2.outbound." + stream.streamId();
            outbound = new Http2OutboundStream(stream, key, input.queueView(key));
            this.streams.put(stream.streamId(), outbound);
            stream.outbound(outbound);
        } else {
            // Empty views detach from ProtoQueue; a later staged object gets a new view.
            outbound.input = input.queueView(outbound.queueKey);
        }
        return outbound;
    }

    void maxHeaderTableSize(long peerLimit) {
        this.hpackEncoder.setMaxHeaderTableSize((int) Math.min(peerLimit, 4096));
    }

    byte[] encodeHeaders(HttpHeaders headers) {
        return this.hpackEncoder.encode(headers);
    }

    void beginHeaderEncode() {
        this.hpackEncoder.beginEncode();
    }

    void encodeHeader(String name, String value, boolean sensitive) {
        this.hpackEncoder.encodeHeaderDirect(name, value, sensitive);
    }

    byte[] finishHeaderEncode() {
        int length = this.hpackEncoder.encodedLength();
        byte[] block = new byte[length];
        System.arraycopy(this.hpackEncoder.encodedBuffer(), 0, block, 0, length);
        return block;
    }

    void offerControl(Http2DecoderContent connection, Object control) {
        connection.reserveControl(controlWeight(control));
        this.controls.add(control);
    }

    Object pollControl(Http2DecoderContent connection) {
        Object control = this.controls.poll();
        if (control != null) {
            connection.releaseControl(controlWeight(control));
        }
        return control;
    }

    private static long controlWeight(Object control) {
        // Charge the retained array, not just a frame's exposed subregion.
        if (control instanceof PendingPush push) {
            return push.weight;
        }
        return control instanceof Http2Frame frame ? 64L + frame.payload().length : 68L;
    }

    void release() {
        this.released = true;
        this.hpackEncoder.release();

        this.releaseStreams();

        this.preface.clear();
        for (Object control : this.controls) {
            if (control instanceof PendingPush) {
                ((PendingPush) control).headers.release();
            }
        }
        this.controls.clear();
        this.headers = null;
    }

    void releaseStreams() {
        if (this.streams.isEmpty()) {
            return;
        }

        // Body cleanup can reenter connection cleanup or retire sibling streams.
        Http2OutboundStream[] pendingStreams = this.streams.values().toArray(new Http2OutboundStream[0]);
        this.streams.clear();
        for (Http2OutboundStream stream : pendingStreams) {
            stream.stream.outbound(null);
            stream.release();
        }
    }

    private static final class PendingHeaders {
        private final long    streamId;
        private final long    promisedStreamId;
        private final byte[]  block;
        private final boolean endStream;
        private       int     offset;

        private PendingHeaders(long streamId, long promisedStreamId, byte[] block, boolean endStream) {
            this.streamId = streamId;
            this.promisedStreamId = promisedStreamId;
            this.block = block;
            this.endStream = endStream;
        }

        private Http2Frame nextFrame(int maxFrameSize) {
            // A non-final frame always advances the block, even with the PUSH_PROMISE prefix.
            boolean first = this.offset == 0;
            boolean pushPromise = first && this.promisedStreamId > 0;
            int prefix = pushPromise ? Integer.BYTES : 0;
            int length = Math.min(this.block.length - this.offset, maxFrameSize - prefix);
            boolean last = this.offset + length == this.block.length;
            int flags = last ? Http2Flags.END_HEADERS : Http2Flags.NONE;
            Http2Frame frame;
            if (pushPromise) {
                byte[] payload = new byte[prefix + length];
                Http2Frame.writeWireStreamId(payload, this.promisedStreamId);
                System.arraycopy(this.block, this.offset, payload, prefix, length);
                frame = Http2Frame.pushPromise(this.streamId, flags, payload);
            } else {
                if (first && this.endStream) {
                    flags |= Http2Flags.END_STREAM;
                }
                int type = first ? Http2FrameType.HEADERS : Http2FrameType.CONTINUATION;
                frame = new Http2Frame(type, flags, this.streamId, this.block, this.offset, length);
            }

            this.offset += length;
            return frame;
        }
    }

    record PendingRequestRejection(long streamId) {

        @Override
        public boolean equals(Object obj) {
            return obj instanceof PendingRequestRejection other && this.streamId == other.streamId;
        }

        @Override
        public int hashCode() {
            return Long.hashCode(this.streamId);
        }

        @Override
        public String toString() {
            return "PendingRequestRejection[streamId=" + this.streamId + "]";
        }
    }

    static final class PendingPush {
        final   long        streamId;
        final   long        promisedStreamId;
        final   HttpHeaders headers;
        private long        weight = 64;

        PendingPush(long streamId, long promisedStreamId, HttpHeaders headers) {
            this.streamId = streamId;
            this.promisedStreamId = promisedStreamId;
            this.headers = headers;
            headers.forEachHeader((name, value, sensitive) -> this.weight += 64L + 2L * name.length() + 2L * value.length());
        }
    }
}
