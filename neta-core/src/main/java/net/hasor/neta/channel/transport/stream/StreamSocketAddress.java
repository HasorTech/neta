/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.stream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.SocketAddress;

/** One pair of Java streams. Omit one direction for a read-only or write-only channel. */
public final class StreamSocketAddress extends SocketAddress {
    private final InputStream  input;
    private final OutputStream output;

    public StreamSocketAddress(InputStream input, OutputStream output) {
        if (input == null && output == null) {
            throw new IllegalArgumentException("At least one stream is required");
        }
        this.input = input;
        this.output = output;
    }

    public InputStream getInputStream() {
        return this.input;
    }

    public OutputStream getOutputStream() {
        return this.output;
    }
}
