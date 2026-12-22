/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.stream;
import java.net.SocketAddress;
import net.hasor.neta.channel.AsyncChannel;
import net.hasor.neta.channel.SoConfig;
import net.hasor.neta.channel.SoContext;
import net.hasor.neta.channel.transport.LocalProvider;

/** Adapts caller-supplied Java blocking streams. */
public final class StreamProvider extends LocalProvider {
    public static final String NAME = "STREAM";

    @Override
    public AsyncChannel createClientChannel(long id, SoContext context, SocketAddress remote, SoConfig config) {
        return new StreamTransport(id, context, (StreamSocketAddress) remote, (StreamSoConfig) config);
    }
}
