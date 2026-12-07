/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.ByteOrder;
import java.util.Objects;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.bytebuf.ByteBufUtils;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;

/**
 * Encodes HTTP/2 binary frames into outbound socket bytes.
 * <p>
 * This encoder serializes {@link Http2Frame} objects into the wire format defined by RFC 9113. It
 * typically appears at the end of the HTTP/2 outbound pipeline, receives frames produced by the
 * upstream {@link Http2ObjectEncoder}, writes the 9-byte frame header and payload, and hands the
 * result to the transport layer.
 * <p>
 * A single connection typically arrives at the encoder as an ordered frame stream:
 * <pre>
 *   [PREFACE]? -> [SETTINGS] -> [HEADERS] -> [DATA]* -> [WINDOW_UPDATE]* -> [GOAWAY] ...
 * </pre>
 * Ordinary frames are written as a standard frame header plus payload. The special
 * {@link Http2FrameType#PREFACE} frame writes the raw client connection preface bytes directly and
 * does not include a frame header.
 * <p>
 * Typical usage:
 * <pre>
 *   ctx.addLastEncoder("h2-object", new Http2ObjectEncoder(false));
 *   ctx.addLastEncoder("h2-frame", new Http2FrameEncoder());
 * </pre>
 * <p>
 * Pipeline view:
 * <pre>
 *   Http2Frame
 *      -> Http2FrameEncoder
 *      -> socket bytes
 * </pre>
 * <p>
 * Frame format (RFC 9113 Section 4):
 * <pre>
 *   +-----------------------------------------------+
 *   |                 Length (24)                   |
 *   +---------------+---------------+---------------+
 *   |   Type (8)    |   Flags (8)   |
 *   +-+-------------+---------------+---------------+
 *   |R|                 Stream Identifier (31)      |
 *   +=+=============================================+
 *   |                 Frame Payload (0...)          |
 *   +-----------------------------------------------+
 * </pre>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-24
 */
public class Http2FrameEncoder implements ProtoHandler<Http2Frame, ByteBuf> {
    private static final Logger logger            = Logger.getLogger(Http2FrameEncoder.class);
    private static final int    FRAME_HEADER_SIZE = 9;

    /**
     * Encodes outbound HTTP/2 frames into {@link ByteBuf} instances.
     */
    @Override
    public void onInit(String name, int poolSize, ProtoContext context) {
        if (context.rootContext(Http2TlsSupport.class) == null) {
            new Http2TlsSupport().attach(context);
        }
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Http2Frame> src, ProtoSndQueue<ByteBuf> dst) throws Throwable {
        Http2TlsSupport tls = context.rootContext(Http2TlsSupport.class);
        if (!tls.isReady(context)) {
            if (tls.isRejected()) {
                src.skipMessage(src.queueSize());
            }
            return ProtoStatus.Next;
        }

        boolean isPrintLog = context.getConfig().isPrintLog();
        long channelID = context.getChannel().getChannelId();

        while (src.hasMore()) {
            if (!ByteBufUtils.hasWritableSlots(dst, 1)) {
                // The downstream consumer must run to free capacity for the next frame.
                return ProtoStatus.Next;
            }

            Http2Frame frame = src.takeMessage();
            if (frame == null) {
                continue;
            }

            ByteBuf output = encodeFrame(context, frame);
            boolean accepted = false;

            try {
                accepted = dst.offerMessage(output);
                if (!accepted) {
                    throw new IllegalStateException("HTTP/2 frame output was not accepted");
                }

                tls.frameSent();
            } finally {
                if (!accepted) {
                    output.release();
                }
            }
            if (isPrintLog) {
                if (frame.type() == Http2FrameType.PREFACE) {
                    logger.info("[H2-SND-FRAME] ch=" + channelID + " PREFACE len=" + frame.payloadLength());
                } else {
                    logger.info("[H2-SND-FRAME] ch=" + channelID + " " + Http2FrameType.name(frame.type()) +//
                            " flags=" + Http2Flags.describe(frame.type(), Http2Flags.outboundFlags(frame.type(), frame.flags())) +//
                            " stream=" + frame.streamId() + //
                            " len=" + frame.payloadLength());
                }
            }
        }

        return ProtoStatus.Next;
    }

    private static ByteBuf encodeFrame(ProtoContext context, Http2Frame frame) {
        boolean preface = frame.type() == Http2FrameType.PREFACE;
        if (!preface && (frame.type() & ~0xff) != 0) {
            throw new IllegalArgumentException("HTTP/2 frame type is outside the 8-bit range");
        }
        if ((frame.flags() & ~0xff) != 0) {
            throw new IllegalArgumentException("HTTP/2 frame flags are outside the 8-bit range");
        }

        int streamId = Http2Frame.requireWireStreamId(frame.streamId());
        int payloadLength = frame.payloadLength();
        if ((payloadLength & ~0xffffff) != 0) {
            throw new IllegalArgumentException("HTTP/2 frame length is outside the 24-bit range");
        }

        Objects.checkFromIndexSize(frame.payloadOffset(), payloadLength, frame.payload().length);
        validateFrame(frame);

        ByteBuf buf = context.byteBufAllocator().buffer((preface ? 0 : FRAME_HEADER_SIZE) + payloadLength);
        boolean complete = false;

        try {
            if (!preface) {
                // Write the first eight wire octets together, then the low stream-ID octet.
                int flags = Http2Flags.outboundFlags(frame.type(), frame.flags());
                long prefix = ((long) payloadLength << 40) | ((long) frame.type() << 32) | ((long) flags << 24) | (streamId >>> 8);
                buf.writeInt64(buf.order() == ByteOrder.LITTLE_ENDIAN ? Long.reverseBytes(prefix) : prefix);
                buf.writeByte((byte) streamId);
            }
            if (payloadLength > 0 && buf.writeBytes(frame.payload(), frame.payloadOffset(), payloadLength) != payloadLength) {
                throw new IllegalStateException("HTTP/2 frame payload was not fully written");
            }

            buf.markWriter();
            complete = true;
            return buf;
        } finally {
            if (!complete) {
                buf.release();
            }
        }
    }

    // Check constraints that can be decided from one frame. The object layer manages stream and connection state.
    private static void validateFrame(Http2Frame frame) {
        long stream = frame.streamId();
        int length = frame.payloadLength();
        int offset = frame.payloadOffset();
        int flags = frame.flags();
        byte[] payload = frame.payload();

        switch (frame.type()) {
            case Http2FrameType.PREFACE:
                require(frame, stream == 0 && flags == 0 && Http2ConnectionPreface.matches(payload, offset, length), "invalid client connection preface");
                break;
            case Http2FrameType.DATA:
            case Http2FrameType.HEADERS:
            case Http2FrameType.PUSH_PROMISE:
                require(frame, stream != 0, "requires a nonzero stream ID");
                validatePaddedPayload(frame);
                break;
            case Http2FrameType.PRIORITY:
                require(frame, stream != 0 && length == 5, "requires a nonzero stream ID and 5 payload bytes");
                require(frame, Http2Frame.decodeWireStreamId(Http2Frame.readInt(payload, offset)) != stream, "cannot depend on its own stream");
                break;
            case Http2FrameType.RST_STREAM:
                require(frame, stream != 0 && length == 4, "requires a nonzero stream ID and 4 payload bytes");
                break;
            case Http2FrameType.SETTINGS:
                require(frame, stream == 0, "requires stream ID 0");
                validateSettings(frame);
                break;
            case Http2FrameType.PING:
                require(frame, stream == 0 && length == 8, "requires stream ID 0 and 8 payload bytes");
                break;
            case Http2FrameType.GOAWAY:
                require(frame, stream == 0 && length >= 8, "requires stream ID 0 and at least 8 payload bytes");
                break;
            case Http2FrameType.WINDOW_UPDATE:
                require(frame, length == 4, "requires 4 payload bytes");
                require(frame, Http2Frame.decodeWireStreamId(Http2Frame.readInt(payload, offset)) != 0, "requires a nonzero increment");
                break;
            case Http2FrameType.CONTINUATION:
                require(frame, stream != 0, "requires a nonzero stream ID");
                break;
            default:
                // Extension frames keep their own flags and payload.
                break;
        }
    }

    private static void validatePaddedPayload(Http2Frame frame) {
        boolean priority = frame.type() == Http2FrameType.HEADERS && Http2Flags.priority(frame.flags());
        boolean promise = frame.type() == Http2FrameType.PUSH_PROMISE;
        boolean padded = Http2Flags.padded(frame.flags());
        int mandatoryBytes = (padded ? 1 : 0) + (priority ? 5 : 0) + (promise ? 4 : 0);
        if (mandatoryBytes == 0) {
            return;
        }

        int length = frame.payloadLength();
        require(frame, length >= mandatoryBytes, "missing mandatory payload fields");
        int offset = frame.payloadOffset();
        byte[] payload = frame.payload();
        int padding = padded ? Byte.toUnsignedInt(payload[offset]) : 0;
        require(frame, padding <= length - mandatoryBytes, "padding exceeds the available payload");
        if (priority || promise) {
            long id = Http2Frame.decodeWireStreamId(Http2Frame.readInt(payload, offset + (padded ? 1 : 0)));
            require(frame, !priority || id != frame.streamId(), "cannot depend on its own stream");
            require(frame, !promise || ((frame.streamId() & 1) != 0 && id != 0 && (id & 1) == 0), "requires a client stream and a nonzero server stream to promise");
        }
        int end = offset + length;
        for (int i = end - padding; i < end; i++) {
            require(frame, payload[i] == 0, "outbound padding bytes must be zero");
        }
    }

    private static void validateSettings(Http2Frame frame) {
        int length = frame.payloadLength();
        if (Http2Flags.ack(frame.flags())) {
            require(frame, length == 0, "ACK requires an empty payload");
            return;
        }
        require(frame, length % 6 == 0, "payload length must be a multiple of 6");
        if (length == 0) {
            return;
        }

        Http2Settings settings = new Http2Settings();
        Http2Settings.forEachEntry(frame.payload(), frame.payloadOffset(), length, settings::applySetting);
    }

    private static void require(Http2Frame frame, boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException("HTTP/2 " + Http2FrameType.name(frame.type()) + ": " + message);
        }
    }
}
