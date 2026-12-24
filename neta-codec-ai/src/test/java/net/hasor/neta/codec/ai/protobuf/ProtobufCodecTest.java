/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.protobuf;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.util.Map;
import com.google.protobuf.*;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoStatus;
import net.hasor.neta.channel.data.ProtoQueue;
import net.hasor.neta.codec.BadFrameException;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ProtobufCodecTest {
    @Test
    void duplexSupportsDifferentRequestAndResponseTypes() throws IOException {
        var codec = new ProtobufDuplex<StringValue, Int32Value>(StringValue.parser());
        var bytes = new ProtoQueue<ByteBuf>(1);
        var requests = new ProtoQueue<StringValue>(1);
        var responses = new ProtoQueue<Int32Value>(1);
        var request = StringValue.of("你好");
        var frame = ByteBuf.wrap(request.toByteArray());
        bytes.offerMessage(frame);
        codec.onMessage(null, true, bytes, requests, null, null);
        assertEquals(request, requests.takeMessage());
        assertEquals(0, frame.refCnt());

        responses.offerMessage(Int32Value.of(42));
        codec.onMessage(null, false, null, null, responses, bytes);
        try {
            var payload = new byte[bytes.peekMessage().readableBytes()];
            bytes.peekMessage().getBytes(0, payload);
            assertEquals(42, Int32Value.parseFrom(payload).getValue());
        } finally {
            bytes.clearAndRelease();
        }
    }

    @Test
    void anEmptyMessageIsDifferentFromAnEmptyFlush() {
        var encoder = new ProtobufEncoder<Empty>();
        var messages = new ProtoQueue<Empty>(1);
        var frames = new ProtoQueue<ByteBuf>(1);
        assertEquals(ProtoStatus.Next, encoder.onMessage(null, messages, frames));
        assertFalse(frames.hasMore());
        messages.offerMessage(Empty.getDefaultInstance());
        encoder.onMessage(null, messages, frames);
        assertEquals(0, frames.peekMessage().readableBytes());
        new ProtobufDecoder<>(Empty.parser()).onMessage(null, frames, messages);
        assertEquals(Empty.getDefaultInstance(), messages.takeMessage());
        assertFalse(frames.hasMore());
    }

    @Test
    void backpressureLeavesTheNextFrameUntouched() {
        var messages = new ProtoQueue<StringValue>(2);
        var frames = new ProtoQueue<ByteBuf>(1);
        var decoded = new ProtoQueue<StringValue>(1);
        var codec = new ProtobufDuplex<StringValue, StringValue>(StringValue.parser());
        messages.offerMessage(StringValue.of("one"));
        messages.offerMessage(StringValue.of("two"));
        codec.onMessage(null, false, null, null, messages, frames);
        assertEquals("two", messages.peekMessage().getValue());
        codec.onMessage(null, true, frames, decoded, null, null);
        codec.onMessage(null, false, null, null, messages, frames);
        var second = frames.peekMessage();
        codec.onMessage(null, true, frames, decoded, null, null);
        assertSame(second, frames.peekMessage());
        assertEquals("one", decoded.takeMessage().getValue());
        codec.onMessage(null, true, frames, decoded, null, null);
        assertEquals("two", decoded.takeMessage().getValue());
        assertEquals(0, second.refCnt());
    }

    @Test
    void malformedMessageIsReleased() {
        var frames = new ProtoQueue<ByteBuf>(1);
        var frame = ByteBuf.wrap(new byte[] { 10, 3, 65 });
        frames.offerMessage(frame);
        var decoder = new ProtobufDecoder<>(StringValue.parser());
        assertThrows(BadFrameException.class, () -> decoder.onMessage(null, frames, new ProtoQueue<>(1)));
        assertEquals(0, frame.refCnt());
        assertFalse(frames.hasMore());
    }

    @Test
    void descriptorConversionUsesStandardProtobufBytes() throws Exception {
        var schema = load(WrappersProto.getDescriptor().toProto());
        var bytes = StringValue.of("hello").toByteArray();
        var fields = Map.of("value", "hello");
        assertArrayEquals(bytes, schema.encode("StringValue", fields));
        assertEquals(fields, schema.decode("google.protobuf.StringValue", bytes));
        assertThrows(BadFrameException.class, () -> schema.encode("Unknown", fields));
    }

    @Test
    void rpcTypesUseQualifiedNamesAcrossImports() {
        var rpc = DescriptorProtos.MethodDescriptorProto.newBuilder().setName("Get").setInputType(".a.Item").setOutputType(".b.Item");
        var service = DescriptorProtos.ServiceDescriptorProto.newBuilder().setName("Store").addMethod(rpc);
        var item = DescriptorProto.newBuilder().setName("Item");
        var input = FileDescriptorProto.newBuilder().setName("a.proto").setPackage("a").addMessageType(item).build();
        var output = FileDescriptorProto.newBuilder().setName("b.proto").setPackage("b").addDependency("a.proto").addMessageType(item).addService(service).build();

        var schema = load(output, input);
        assertEquals("a.Item", schema.requestType("b.Store.Get"));
        assertEquals("b.Item", schema.responseType("b.Store.Get"));
        assertThrows(IllegalArgumentException.class, () -> schema.requestType("b.Store.Missing"));
    }

    @Test
    void unsignedLongUsesAll64Bits() throws Exception {
        var schema = load(WrappersProto.getDescriptor().toProto());
        var fields = Map.of("value", new BigInteger("18446744073709551615"));
        byte[] bytes = UInt64Value.of(-1L).toByteArray();
        assertArrayEquals(bytes, schema.encode("UInt64Value", fields));
        assertEquals(fields, schema.decode("UInt64Value", bytes));
    }

    @Test
    void importsAndConflictingShortNames() throws Exception {
        var type = DescriptorProto.newBuilder().setName("Item");
        var first = FileDescriptorProto.newBuilder().setName("a.proto").setPackage("a").addMessageType(type).build();
        var second = FileDescriptorProto.newBuilder().setName("b.proto").setPackage("b").addMessageType(type).addDependency("a.proto").build();
        assertThrows(IllegalArgumentException.class, () -> load(second));
        var schema = load(second, first);
        assertThrows(BadFrameException.class, () -> schema.decode("Item", new byte[0]));
        assertEquals(Map.of(), schema.decode("a.Item", new byte[0]));
        assertEquals(Map.of(), schema.decode("b.Item", new byte[0]));
    }

    private static ProtobufSchema load(FileDescriptorProto... files) {
        var set = FileDescriptorSet.newBuilder().addAllFile(java.util.List.of(files)).build();
        return ProtobufSchema.load(new ByteArrayInputStream(set.toByteArray()));
    }
}
