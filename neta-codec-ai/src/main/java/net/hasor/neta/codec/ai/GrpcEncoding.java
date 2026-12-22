/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.codec.ai;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;
import java.util.zip.InflaterInputStream;
import net.hasor.neta.codec.BadFrameException;
import net.hasor.neta.codec.TooLongFrameException;

/** grpc-encoding applies independently to each direction. A new compression context is used for each message. */
public enum GrpcEncoding {
    IDENTITY,
    GZIP,
    DEFLATE;

    byte[] compress(byte[] input) {
        var bytes = new ByteArrayOutputStream();
        try (var stream = this == GZIP ? new GZIPOutputStream(bytes) : new DeflaterOutputStream(bytes)) {
            stream.write(input);
        } catch (IOException e) {
            throw new BadFrameException("Failed to compress gRPC message", e);
        }
        return bytes.toByteArray();
    }

    byte[] expand(byte[] input, int limit) throws IOException {
        var bytes = new ByteArrayInputStream(input);
        try (var stream = this == GZIP ? new GZIPInputStream(bytes) : new InflaterInputStream(bytes)) {
            byte[] result = stream.readNBytes(limit + 1);
            if (result.length > limit) {
                throw new TooLongFrameException("Expanded gRPC message exceeds " + limit);
            }
            return result;
        }
    }
}
