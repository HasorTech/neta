/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.TooLongFrameException;

/** Protobuf frame formats, independent of the payload type. */
public enum AiProtobuf {
    /** Unsigned 32-bit length followed by the payload. */
    LENGTH_PREFIXED(4),
    /** gRPC messages with a flag byte before the uint32 length. */
    GRPC(5);

    @FunctionalInterface
    public interface Parser<T> {
        T parse(byte[] payload) throws IOException;
    }

    private final int headerSize;

    AiProtobuf(int headerSize) {
        this.headerSize = headerSize;
    }

    public <T> ProtoHandler<ByteBuf, T> decoder(Parser<T> parser) {
        return decoder(parser, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public <T> ProtoHandler<ByteBuf, T> decoder(Parser<T> parser, int limit) {
        return decoder(parser, limit, GrpcEncoding.IDENTITY);
    }

    public <T> ProtoHandler<ByteBuf, T> decoder(Parser<T> parser, int limit, GrpcEncoding encoding) {
        checkEncoding(encoding);
        return new FrameDecoder<>(parser, limit, encoding);
    }

    public <T> ProtoHandler<T, ByteBuf> encoder(Function<T, byte[]> serializer) {
        return encoder(serializer, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public <T> ProtoHandler<T, ByteBuf> encoder(Function<T, byte[]> serializer, int limit) {
        return encoder(serializer, limit, GrpcEncoding.IDENTITY);
    }

    public <T> ProtoHandler<T, ByteBuf> encoder(Function<T, byte[]> serializer, int limit, GrpcEncoding encoding) {
        checkEncoding(encoding);
        Objects.requireNonNull(serializer);
        checkLimit(limit);
        return (context, src, dst) -> {
            while (src.hasMore() && dst.hasSlot()) {
                byte[] payload = serializer.apply(src.peekMessage());
                if (payload.length > limit) {
                    throw new TooLongFrameException("Protobuf payload exceeds " + limit);
                }
                boolean compress = encoding != GrpcEncoding.IDENTITY;
                if (compress) {
                    payload = encoding.compress(payload);
                    if (payload.length > limit) {
                        throw new TooLongFrameException("Compressed gRPC message exceeds " + limit);
                    }
                }
                ByteBuffer frame = ByteBuffer.allocate(headerSize + payload.length);
                if (this == GRPC) {
                    frame.put((byte) (compress ? 1 : 0));
                }
                frame.putInt(payload.length).put(payload);
                ByteBuf bytes = ByteBuf.wrap(frame.array());
                if (!dst.offerMessage(bytes)) {
                    bytes.release();
                    break;
                }
                src.skipMessage(1);
            }
            return ProtoStatus.Next;
        };
    }

    private void checkEncoding(GrpcEncoding encoding) {
        if (Objects.requireNonNull(encoding) != GrpcEncoding.IDENTITY && this != GRPC) {
            throw new IllegalArgumentException("grpc-encoding only applies to gRPC");
        }
    }

    private void checkLimit(int limit) {
        if (limit < 1 || limit > Integer.MAX_VALUE - headerSize) {
            throw new IllegalArgumentException("Invalid Protobuf payload limit");
        }
    }

    private final class FrameDecoder<T> implements ProtoHandler<ByteBuf, T> {
        private final Parser<T>               parser;
        private final GrpcEncoding            encoding;
        private final int                     limit;
        private final ByteBuffer              header = ByteBuffer.allocate(headerSize);
        private       ByteBuffer              body;
        private       CompletableFuture<Void> eof;

        private FrameDecoder(Parser<T> parser, int limit, GrpcEncoding encoding) {
            this.encoding = encoding;
            checkLimit(limit);
            this.parser = Objects.requireNonNull(parser);
            this.limit = limit;
        }

        @Override
        public boolean onEvent(ProtoContext context, SoEvent event) {
            if (event.getData() instanceof SoInputCloseEvent end) {
                eof = end.defer();
            }
            return true;
        }

        @Override
        public ProtoStatus onMessage(ProtoContext context, ProtoRcvQueue<ByteBuf> src, ProtoSndQueue<T> dst) {
            while (src.hasMore() && dst.hasSlot()) {
                ByteBuf input = src.peekMessage();
                try {
                    while (input.readableBytes() > 0 && dst.hasSlot()) {
                        if (body == null) {
                            input.readBuffer(header);
                            if (header.hasRemaining()) {
                                break;
                            }
                            if (AiProtobuf.this == GRPC && header.get(0) != 0 && (header.get(0) != 1 || encoding == GrpcEncoding.IDENTITY)) {
                                throw new BadFrameException("Invalid or unnegotiated gRPC compression flag");
                            }
                            int length = header.getInt(headerSize - 4);
                            if (length < 0 || length > limit) {
                                throw new TooLongFrameException("Protobuf payload exceeds " + limit);
                            }
                            body = ByteBuffer.allocate(length);
                        }
                        input.readBuffer(body);
                        if (!body.hasRemaining()) {
                            byte[] payload = body.array();
                            body = null;
                            if (AiProtobuf.this == GRPC && header.get(0) == 1) {
                                payload = encoding.expand(payload, limit);
                            }
                            header.clear();
                            dst.offerMessage(parser.parse(payload));
                        }
                    }
                    if (input.readableBytes() > 0) {
                        break;
                    }
                    if (input.isLast()) {
                        finish();
                    }
                } catch (IOException e) {
                    src.skipMessage(1);
                    throw new BadFrameException("Invalid Protobuf payload", e);
                } catch (RuntimeException e) {
                    src.skipMessage(1);
                    throw e;
                }
                src.skipMessage(1);
            }
            if (eof != null && !src.hasMore()) {
                finish();
                eof.complete(null);
                eof = null;
            }
            return ProtoStatus.Next;
        }

        private void finish() {
            if (header.position() != 0 || body != null) {
                throw new BadFrameException("Truncated Protobuf frame");
            }
        }
    }
}
