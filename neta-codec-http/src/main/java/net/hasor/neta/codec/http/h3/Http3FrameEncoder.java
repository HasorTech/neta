/*
 * Copyright 2008-2009 the original author or authors.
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
package net.hasor.neta.codec.http.h3;
import java.util.List;
import net.hasor.cobble.logging.Logger;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.SoChannel;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.transport.quic.QuicStreamChannel;
import net.hasor.neta.channel.transport.quic.QuicVarInt;

/**
 * 把 {@link Http3Frame} 编码为 HTTP/3 线格式（RFC 9114 第 7.1 节）。
 * <pre>
 * HTTP/3 Frame {
 *   Type (i),
 *   Length (i),
 *   Frame Payload (..),
 * }
 * </pre>
 * <p>
 * 在 QUIC 传输上（{@link QuicStreamChannel}）每个 frame 写成一个独立的 {@link ByteBuf}，
 * 这样 stream 上的数据可以随到随发。{@code fin} 为 {@code true} 的 frame 以及 {@link Http3Frame#END_OF_STREAM}
 * 标记随后结束这个 stream 的发送方向：启用 TLS 时发送 FIN，stream 保持半打开以便继续接收；
 * 没有 TLS 时 QUIC 层不支持只关闭发送方向，改为关闭 stream。
 * <p>
 * 没有 QUIC 传输时（虚拟通道、UDP 承载）同一批 frame 合并成一个 {@link ByteBuf}，整批交付。
 * <p>
 * <b>编码路径：</b>{@code HttpObject → Http3Frame → ByteBuf}
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-12-08
 * @see Http3FrameDecoder
 * @see Http3ObjectEncoder
 */
public class Http3FrameEncoder implements ProtoHandler<Http3Frame, ByteBuf> {
    private static final Logger  logger    = Logger.getLogger(Http3FrameEncoder.class);
    /** 可变长整数的临时缓冲区：类型和长度各占最多 8 字节。 */
    private final        byte[]  varIntBuf = new byte[16];
    private              boolean finished;
    private              long    written;

    /**
     * 创建一个新的 HTTP/3 frame 编码器，使用默认的本地 settings。
     */
    public Http3FrameEncoder() {
    }

    /**
     * 统一的 HTTP/3 settings 初始化入口。
     * <p>
     * frame 编码器本身不消费 settings，保留这个构造方法是为了整条 H3 编解码链可以用统一的方式初始化。
     * @param localSettings 本端的 settings
     */
    public Http3FrameEncoder(Http3Settings localSettings) {
    }

    @Override
    public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<Http3Frame> src, ProtoSndQueue<ByteBuf> dst) throws Throwable {
        if (!src.hasMore()) {
            return ProtoStatus.Next;
        }

        SoChannel<?> channel = context.getChannel();
        QuicStreamChannel stream = channel instanceof QuicStreamChannel ? (QuicStreamChannel) channel : null;
        boolean isPrintLog = context.getConfig().isPrintLog();
        long channelId = channel != null ? channel.getChannelId() : 0;

        if (stream == null) {
            // Without QUIC transport all frames of one round travel as a single buffer.
            if (!dst.hasSlot()) {
                return ProtoStatus.Next;
            }
            List<Http3Frame> frames = src.takeMessage(-1);
            int totalSize = 0;
            int count = 0;
            for (Http3Frame frame : frames) {
                if (frame != null && frame.type() != Http3Frame.END_OF_STREAM) {
                    totalSize += frameSize(frame);
                    count++;
                }
            }
            if (count > 0) {
                ByteBuf output = context.byteBufAllocator().buffer(totalSize);
                for (Http3Frame frame : frames) {
                    if (frame != null && frame.type() != Http3Frame.END_OF_STREAM) {
                        this.writeFrame(output, frame);
                        logFrame(isPrintLog, channelId, frame, true);
                    }
                }
                output.markWriter();
                if (!dst.offerMessage(output)) {
                    output.release();
                    throw new IllegalStateException("HTTP/3 frame output was not accepted");
                }
            }
            return ProtoStatus.Next;
        }

        while (src.hasMore()) {
            // The downstream consumer must run to free capacity for the next frame.
            if (!dst.hasSlot()) {
                return ProtoStatus.Next;
            }

            Http3Frame frame = src.takeMessage();
            if (frame == null) {
                continue;
            }
            if (frame.type() == Http3Frame.END_OF_STREAM) {
                this.finishStream(stream);
                continue;
            }
            if (this.finished) {
                logger.warn("channel(" + channelId + ") HTTP/3 frame " + Http3FrameType.name(frame.type()) + " dropped, stream " + stream.getStreamId() + " is already finished");
                continue;
            }

            ByteBuf output = context.byteBufAllocator().buffer(frameSize(frame));
            this.writeFrame(output, frame);
            output.markWriter();
            boolean accepted = false;
            try {
                accepted = dst.offerMessage(output);
                if (!accepted) {
                    throw new IllegalStateException("HTTP/3 frame output was not accepted");
                }
            } finally {
                if (!accepted) {
                    output.release();
                }
            }
            logFrame(isPrintLog, channelId, frame, false);
            if (frame.fin()) {
                this.finishStream(stream);
            }
        }

        return ProtoStatus.Next;
    }

    /** Serialized size of one frame. */
    private static int frameSize(Http3Frame frame) {
        if (frame.type() == Http3Frame.RAW) {
            return frame.payloadLength();
        }
        return QuicVarInt.encodedLength(frame.type()) + QuicVarInt.encodedLength(frame.payloadLength()) + frame.payloadLength();
    }

    /** 本编码器已经写出的字节数，RESET_STREAM 需要它作为 final size。 */
    long writtenBytes() {
        return this.written;
    }

    /** Writes one frame to the target buffer: {@code varint type + varint length + payload}. */
    private void writeFrame(ByteBuf output, Http3Frame frame) {
        this.written += frameSize(frame);
        if (frame.type() == Http3Frame.RAW) {
            // Data without frame boundaries, for example a push stream header.
            if (frame.payloadLength() > 0) {
                output.writeBytes(frame.payload(), frame.payloadOffset(), frame.payloadLength());
            }
            return;
        }
        int headerLen = QuicVarInt.encodeTo(this.varIntBuf, 0, frame.type());
        headerLen += QuicVarInt.encodeTo(this.varIntBuf, headerLen, frame.payloadLength());
        output.writeBytes(this.varIntBuf, 0, headerLen);
        if (frame.payloadLength() > 0) {
            output.writeBytes(frame.payload(), frame.payloadOffset(), frame.payloadLength());
        }
    }

    private static void logFrame(boolean isPrintLog, long channelId, Http3Frame frame, boolean bundled) {
        if (isPrintLog) {
            logger.info("[H3-SND-FRAME] ch=" + channelId + " " + Http3FrameType.name(frame.type()) + " stream=" + frame.streamId() + " fin=" + frame.fin() + " len=" + frame.payloadLength() + (bundled ? " (bundled)" : ""));
        }
    }

    private void finishStream(QuicStreamChannel stream) {
        if (this.finished) {
            return;
        }
        this.finished = true;
        stream.shutdownOutput();
    }
}
