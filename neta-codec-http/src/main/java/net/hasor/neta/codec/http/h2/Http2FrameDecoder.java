/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.h2;
import java.nio.ByteOrder;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.http.HttpProtocolConnectionException;
import net.hasor.neta.codec.ssl.SslHandshakeEvent;
import net.hasor.neta.codec.ssl.SslHandshakePhaseEnum;

/**
 * Decodes inbound socket bytes into HTTP/2 binary frames.
 * <p>
 * This decoder implements the binary framing layer defined by RFC 9113. It typically appears near
 * the front of the HTTP/2 inbound pipeline and is responsible for processing the connection preface,
 * parsing the fixed 9-byte frame header, extracting the frame payload, and emitting
 * {@link Http2Frame} objects for the downstream {@link Http2ObjectDecoder}.
 * <p>
 * A single connection is typically exposed downstream as an ordered frame stream:
 * <pre>
 *   [SETTINGS] -> [HEADERS] -> [DATA]* -> [WINDOW_UPDATE]* -> [GOAWAY] ...
 * </pre>
 * Different frame types are preserved as raw {@link Http2Frame} objects, and later semantic
 * interpretation and request/response reconstruction continue in the message layer.
 * <p>
 * Typical usage:
 * <pre>
 *   ctx.addLastDecoder("h2-frame", new Http2FrameDecoder(true));
 *   ctx.addLastDecoder("h2-object", new Http2ObjectDecoder(true));
 * </pre>
 * <p>
 * Pipeline view:
 * <pre>
 *   socket bytes
 *      -> Http2FrameDecoder
 *      -> Http2Frame
 *      -> Http2ObjectDecoder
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
 * <p>
 * This layer is responsible only for binary frame boundaries and basic validity checks. It does not
 * interpret frames as {@link net.hasor.neta.codec.http.HttpObject} instances.
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-02-24
 */
public class Http2FrameDecoder implements ProtoHandler<ByteBuf, Http2Frame> {
    private boolean inputClosing;

    private static final Logger  logger            = Logger.getLogger(Http2FrameDecoder.class);
    /** Frame header length, fixed at 9 bytes. */
    private static final int     FRAME_HEADER_SIZE = 9;
    private final        int     maxFrameSize;
    /** Reusable frame-header buffer to avoid allocating a new {@code byte[9]} per frame. */
    private final        byte[]  frameHeaderBuf    = new byte[FRAME_HEADER_SIZE];
    private static final byte[]  EMPTY_PAYLOAD     = new byte[0];
    private              int     prefaceRead;
    private              int     headerRead;
    private              byte[]  payload;
    private              int     payloadRead;
    private              boolean firstFrame        = true;
    private              boolean failed;

    /**
     * Creates a new HTTP/2 frame decoder.
     * @param serverMode {@code true} for server mode, which expects the client preface; otherwise client mode
     */
    public Http2FrameDecoder(boolean serverMode) {
        this(serverMode, new Http2Settings());
    }

    /**
     * Creates a new HTTP/2 frame decoder.
     * @param serverMode whether the decoder runs in server mode
     * @param settings local settings
     */
    public Http2FrameDecoder(boolean serverMode, Http2Settings settings) {
        Http2Settings localSettings = settings != null ? new Http2Settings(settings) : new Http2Settings();
        this.maxFrameSize = localSettings.maxFrameSize();
        this.prefaceRead = serverMode ? 0 : Http2ConnectionPreface.length();
    }

    @Override
    public void onInit(String name, int poolSize, ProtoContext context) {
        if (context.rootContext(Http2TlsSupport.class) == null) {
            new Http2TlsSupport().attach(context);
        }
    }

    @Override
    public boolean onEvent(ProtoContext context, SoEvent event) throws Throwable {
        if (event.getData() instanceof SoInputCloseEvent) {
            ((SoInputCloseEvent) event.getData()).defer();
            this.inputClosing = true;
            return false;
        }

        if (event.getData() instanceof SslHandshakeEvent handshake) {
            if (handshake.phase() == SslHandshakePhaseEnum.START) {
                context.rootContext(Http2TlsSupport.class).handshakeStarted(context, handshake);
            }
        }
        return true;
    }

    private ProtoStatus processMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<Http2Frame> dst) throws Throwable {
        if (this.failed) {
            return ProtoStatus.Abort;
        }

        Http2TlsSupport tls = context.rootContext(Http2TlsSupport.class);
        if (!tls.isReady(context)) {
            while (src.hasMore() && src.peekMessage().readableBytes() == 0) {
                src.skipMessage(1);
            }
            if (src.hasMore()) {
                tls.receivedBeforeReady(context);
            }
            if (tls.isRejected()) {
                src.skipMessage(src.queueSize());
                return ProtoStatus.Abort;
            }

            return ProtoStatus.Next;
        }

        try {
            while (dst.hasSlot()) {
                if (!this.readPreface(src)) {
                    break;
                }

                Http2Frame frame = this.readFrame(src);
                if (frame == null) {
                    break;
                }

                dst.offerMessage(frame);
                if (context.getConfig().isPrintLog()) {
                    logger.info("[H2-RCV-FRAME] ch=" + context.getChannel().getChannelId() + " " + Http2FrameType.name(frame.type()) + " flags=" + Http2Flags.describe(frame.type(), frame.flags()) + " stream=" + frame.streamId() + " len=" + frame.payloadLength());
                }
                this.firstFrame = false;
            }
            return ProtoStatus.Next;
        } catch (HttpProtocolConnectionException e) {
            this.failed = true;
            this.payload = null;
            throw e;
        }
    }

    private Http2Frame readFrame(ProtoRcvQueue<ByteBuf> src) {
        if (this.headerRead == 0 && !this.firstFrame && src.hasMore()) {
            ByteBuf input = src.peekMessage();
            int readable = input.readableBytes();
            if (readable >= FRAME_HEADER_SIZE) {
                // Read the fixed header in network order, regardless of the buffer's configured order.
                long prefix = input.getInt64(0);
                if (input.order() == ByteOrder.LITTLE_ENDIAN) {
                    prefix = Long.reverseBytes(prefix);
                }
                int length = (int) (prefix >>> 40);
                if (length <= readable - FRAME_HEADER_SIZE && length <= this.maxFrameSize) {
                    int type = (int) (prefix >>> 32) & 0xff;
                    int flags = (int) (prefix >>> 24) & 0xff;
                    long streamId = ((prefix & 0x7f_ffffL) << 8) | input.getUInt8(8);
                    byte[] bytes = length == 0 ? EMPTY_PAYLOAD : new byte[length];
                    if (length > 0) {
                        input.getBytes(FRAME_HEADER_SIZE, bytes, 0, length);
                    }
                    consume(src, input, FRAME_HEADER_SIZE + length);
                    return new Http2Frame(type, flags, streamId, bytes);
                }
            }
        }

        return this.readFragmentedFrame(src);
    }

    private Http2Frame readFragmentedFrame(ProtoRcvQueue<ByteBuf> src) {
        this.headerRead += read(src, this.frameHeaderBuf, this.headerRead, FRAME_HEADER_SIZE - this.headerRead);
        if (this.headerRead < FRAME_HEADER_SIZE) {
            return null;
        }

        byte[] header = this.frameHeaderBuf;
        int type = header[3] & 0xff;
        int flags = header[4] & 0xff;
        long streamId = ((header[5] & 0x7f) << 24) | ((header[6] & 0xff) << 16) | ((header[7] & 0xff) << 8) | (header[8] & 0xff);
        if (this.payload == null) {
            if (this.firstFrame && (type != Http2FrameType.SETTINGS || Http2Flags.ack(flags) || streamId != 0)) {
                throw new HttpProtocolConnectionException(0, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: connection preface must start with non-ACK SETTINGS on stream zero");
            }
            int length = ((header[0] & 0xff) << 16) | ((header[1] & 0xff) << 8) | (header[2] & 0xff);
            if (length > this.maxFrameSize) {
                throw new HttpProtocolConnectionException(streamId, Http2ErrorCode.FRAME_SIZE_ERROR, "HTTP/2: frame size exceeds SETTINGS_MAX_FRAME_SIZE: " + length);
            }
            this.payload = length == 0 ? EMPTY_PAYLOAD : new byte[length];
        }

        this.payloadRead += read(src, this.payload, this.payloadRead, this.payload.length - this.payloadRead);
        if (this.payloadRead < this.payload.length) {
            return null;
        }

        Http2Frame result = new Http2Frame(type, flags, streamId, this.payload);
        this.headerRead = 0;
        this.payloadRead = 0;
        this.payload = null;
        return result;
    }

    private boolean readPreface(ProtoRcvQueue<ByteBuf> src) {
        while (this.prefaceRead < Http2ConnectionPreface.length() && src.hasMore()) {
            ByteBuf input = src.peekMessage();
            int length = Math.min(input.readableBytes(), Http2ConnectionPreface.length() - this.prefaceRead);

            for (int i = 0; i < length; i++) {
                if (input.getByte(i) != Http2ConnectionPreface.byteAt(this.prefaceRead++)) {
                    throw new HttpProtocolConnectionException(0, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: invalid connection preface");
                }
            }
            consume(src, input, length);
        }
        return this.prefaceRead == Http2ConnectionPreface.length();
    }

    private static int read(ProtoRcvQueue<ByteBuf> src, byte[] target, int offset, int length) {
        int copied = 0;
        while (copied < length && src.hasMore()) {
            ByteBuf input = src.peekMessage();
            int count = Math.min(input.readableBytes(), length - copied);
            input.getBytes(0, target, offset + copied, count);
            consume(src, input, count);
            copied += count;
        }

        return copied;
    }

    private static void consume(ProtoRcvQueue<ByteBuf> src, ByteBuf input, int length) {
        input.skipReadableBytes(length);
        input.markReader();
        if (input.readableBytes() == 0) {
            // Release every consumed fragment so even a one-slot upstream queue can progress.
            src.skipMessage(1);
        }
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<Http2Frame> dst) throws Throwable {
        if (!this.inputClosing) {
            return this.processMessage(context, src, dst);
        }

        ProtoStatus status = this.processMessage(context, src, dst);
        if (status != ProtoStatus.Next || !dst.hasSlot()) {
            return status;
        }
        if (this.firstFrame || this.headerRead != 0) {
            this.failed = true;
            this.payload = null;
            throw new HttpProtocolConnectionException(0, Http2ErrorCode.PROTOCOL_ERROR, "HTTP/2: incomplete connection preface or frame at end of input");
        }

        context.fireEventRcv(SoInputCloseEvent.class, SoInputCloseEvent.INSTANCE);
        return ProtoStatus.Next;
    }

    /**
     * Releases a partially received payload and makes this decoder terminal.
     */
    @Override
    public void onClose(ProtoContext context) {
        this.payload = null;
        this.failed = true;
    }
}
