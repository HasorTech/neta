/*
 * Copyright 2015-2026 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.neta.channel.transport.unix;
import java.io.IOException;
import java.net.SocketAddress;
import java.net.UnixDomainSocketAddress;
import net.hasor.neta.channel.*;
import net.hasor.neta.channel.transport.LocalProvider;

/** File-system addressed native Unix-domain sockets. */
public final class UnixProvider extends LocalProvider {
    public static final String NAME = "UNIX";

    @Override
    public AsyncServerChannel createServerChannel(long id, SoContext context, SocketAddress address, SoConfig config) throws IOException {
        return new UnixServer(id, (SoContextService) context, (UnixDomainSocketAddress) address, (UnixSoConfig) config);
    }

    @Override
    public AsyncChannel createClientChannel(long id, SoContext context, SocketAddress remote, SoConfig config) throws IOException {
        return new UnixTransport(id, (SoContextService) context, (UnixDomainSocketAddress) remote, (UnixSoConfig) config);
    }
}
