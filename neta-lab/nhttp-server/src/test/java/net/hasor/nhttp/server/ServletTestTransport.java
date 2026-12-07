/*
 * Copyright 2015-2022 the original author or authors.
 * Licensed under the Apache License, Version 2.0.
 */
package net.hasor.nhttp.server;
import java.net.InetSocketAddress;
import java.util.Objects;
import net.hasor.neta.channel.NetListen;

public final class ServletTestTransport {
    private ServletTestTransport() {
    }

    public static NetListen start(NetaHttpServer server, boolean secure) throws Exception {
        InetSocketAddress loopback = new InetSocketAddress("127.0.0.1", 0);
        if (secure) {
            server.startSSL(loopback);
        } else {
            server.start(loopback);
        }

        return listener(server);
    }

    public static NetListen listener(NetaHttpServer server) {
        InetSocketAddress address = Objects.requireNonNull(server.getLocalAddress(), "HTTP server has no active listener");
        return Objects.requireNonNull(server.getNetManager().findListen(address.getPort()), "No listener is registered for " + address);
    }
}
