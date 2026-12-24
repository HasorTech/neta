/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.a2a;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoHandler;
import net.hasor.neta.codec.ai.AiDecoder;
import net.hasor.neta.codec.ai.AiProtobuf;
import net.hasor.neta.codec.ai.GrpcEncoding;
import net.hasor.neta.codec.ai.protobuf.ProtobufSchema;

/** The RPC operation determines which request and response types travel on a gRPC stream. */
public final class A2aGrpc {
    private static final class Binding {
        private static final ProtobufSchema PROTO = ProtobufSchema.load(A2aGrpc.class.getResourceAsStream("/net/hasor/neta/codec/ai/a2a.pb"));
    }

    private final String requestType;
    private final String responseType;
    private final int    limit;

    public A2aGrpc(String method) {
        this(method, AiDecoder.DEFAULT_MAX_BYTES);
    }

    public A2aGrpc(String method, int maxMessageBytes) {
        ProtobufSchema.requireRuntime();
        String rpc = "lf.a2a.v1.A2AService." + method;
        this.requestType = Binding.PROTO.requestType(rpc);
        this.responseType = Binding.PROTO.responseType(rpc);
        this.limit = maxMessageBytes;
    }

    public ProtoHandler<ByteBuf, A2aBody> requestDecoder() {
        return requestDecoder(GrpcEncoding.IDENTITY);
    }

    public ProtoHandler<ByteBuf, A2aBody> requestDecoder(GrpcEncoding encoding) {
        return decoder(requestType, encoding);
    }

    public ProtoHandler<A2aBody, ByteBuf> requestEncoder() {
        return requestEncoder(GrpcEncoding.IDENTITY);
    }

    public ProtoHandler<A2aBody, ByteBuf> requestEncoder(GrpcEncoding encoding) {
        return encoder(requestType, encoding);
    }

    public ProtoHandler<ByteBuf, A2aBody> responseDecoder() {
        return responseDecoder(GrpcEncoding.IDENTITY);
    }

    public ProtoHandler<ByteBuf, A2aBody> responseDecoder(GrpcEncoding encoding) {
        return decoder(responseType, encoding);
    }

    public ProtoHandler<A2aBody, ByteBuf> responseEncoder() {
        return responseEncoder(GrpcEncoding.IDENTITY);
    }

    public ProtoHandler<A2aBody, ByteBuf> responseEncoder(GrpcEncoding encoding) {
        return encoder(responseType, encoding);
    }

    private ProtoHandler<ByteBuf, A2aBody> decoder(String type, GrpcEncoding encoding) {
        String name = type.substring(type.lastIndexOf('.') + 1);
        return AiProtobuf.GRPC.decoder(payload -> new A2aBody(name, Binding.PROTO.decode(type, payload)), limit, encoding);
    }

    private ProtoHandler<A2aBody, ByteBuf> encoder(String type, GrpcEncoding encoding) {
        return AiProtobuf.GRPC.encoder(item -> Binding.PROTO.encode(type, item.getFields()), limit, encoding);
    }
}
