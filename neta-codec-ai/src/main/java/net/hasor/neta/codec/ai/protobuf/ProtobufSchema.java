/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai.protobuf;
import java.io.IOException;
import java.io.InputStream;
import java.util.Map;
import java.util.Objects;

/** Descriptor-based Protobuf conversion using JSON field names, without generated message classes. */
public interface ProtobufSchema {
    /** Load a binary FileDescriptorSet, closing the input after parsing. */
    static ProtobufSchema load(InputStream input) {
        try (var stream = Objects.requireNonNull(input, "descriptor set")) {
            requireRuntime();
            return new ProtobufSchemaImpl(stream);
        } catch (IOException e) {
            throw new IllegalArgumentException("Invalid Protobuf descriptor set", e);
        }
    }

    /** Check availability before constructing a binary pipeline. */
    static void requireRuntime() {
        try {
            Class.forName("com.google.protobuf.DynamicMessage", false, ProtobufSchema.class.getClassLoader());
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException("Protobuf codecs require com.google.protobuf:protobuf-java", e);
        }
    }

    /** Resolve the input message of a fully qualified RPC method (package.Service.Method). */
    String requestType(String method);

    /** Resolve the output message of a fully qualified RPC method (package.Service.Method). */
    String responseType(String method);

    byte[] encode(String type, Map<String, ?> fields);

    Map<String, Object> decode(String type, byte[] payload) throws IOException;
}
