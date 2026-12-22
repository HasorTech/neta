/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.a2a;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiProtobuf;
import net.hasor.neta.codec.ai.GrpcEncoding;
import net.hasor.neta.codec.protobuf.ProtobufSchema;

/** The RPC operation determines which request and response types travel on a gRPC stream. */
public final class A2aGrpc {
    private static final class Binding {
        private static final ProtobufSchema PROTO = ProtobufSchema.load(A2aGrpc.class.getResourceAsStream("/net/hasor/neta/codec/ai/a2a.pb"));
    }

    private final String method;
    private final int    limit;

    public A2aGrpc(String method) {
        this(method, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public A2aGrpc(String method, int maxMessageBytes) {
        if (!A2aMessage.RPC.methods().contains(method)) {
            throw new IllegalArgumentException("Unknown A2A method " + method);
        }
        ProtobufSchema.requireRuntime();
        this.method = method;
        this.limit = maxMessageBytes;
    }

    public ProtoHandler<ByteBuf, A2aBody> requestDecoder() {
        return requestDecoder(GrpcEncoding.IDENTITY);
    }

    public ProtoHandler<ByteBuf, A2aBody> requestDecoder(GrpcEncoding encoding) {
        return decoder(A2aMessage.RPC.requestType(method), encoding);
    }

    public ProtoHandler<A2aBody, ByteBuf> requestEncoder() {
        return requestEncoder(GrpcEncoding.IDENTITY);
    }

    public ProtoHandler<A2aBody, ByteBuf> requestEncoder(GrpcEncoding encoding) {
        return encoder(A2aMessage.RPC.requestType(method), encoding);
    }

    public ProtoHandler<ByteBuf, A2aBody> responseDecoder() {
        return responseDecoder(GrpcEncoding.IDENTITY);
    }

    public ProtoHandler<ByteBuf, A2aBody> responseDecoder(GrpcEncoding encoding) {
        return decoder(A2aMessage.RPC.resultType(method), encoding);
    }

    public ProtoHandler<A2aBody, ByteBuf> responseEncoder() {
        return responseEncoder(GrpcEncoding.IDENTITY);
    }

    public ProtoHandler<A2aBody, ByteBuf> responseEncoder(GrpcEncoding encoding) {
        return encoder(A2aMessage.RPC.resultType(method), encoding);
    }

    private ProtoHandler<ByteBuf, A2aBody> decoder(String type, GrpcEncoding encoding) {
        return AiProtobuf.GRPC.decoder(payload -> new A2aBody(type, Binding.PROTO.decode(type, payload)), limit, encoding);
    }

    private ProtoHandler<A2aBody, ByteBuf> encoder(String type, GrpcEncoding encoding) {
        return AiProtobuf.GRPC.encoder(item -> {
            if (!type.equals(item.getType())) {
                throw new BadFrameException("Expected " + type + " for " + method);
            }
            return Binding.PROTO.encode(type, item.getFields());
        }, limit, encoding);
    }
}
