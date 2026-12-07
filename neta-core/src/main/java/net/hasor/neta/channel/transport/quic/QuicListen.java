/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.channel.transport.quic;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.security.GeneralSecurityException;
import net.hasor.neta.channel.ProtoInitializer;
import net.hasor.neta.channel.SoConfig;
import net.hasor.neta.channel.SoContextService;
import net.hasor.neta.channel.transport.udp.UdpNetListen;

/**
 * QUIC listening endpoint.
 * <p>Because QUIC is built on top of UDP, this type extends {@link UdpNetListen} and carries listening-phase state such as the listen address, initializer, and context.
 * @author 赵永春 (zyc@hasor.net)
 */
class QuicListen extends UdpNetListen {
    private final    QuicAsyncServerChannel server;
    private volatile InetSocketAddress      boundAddress;

    QuicListen(long channelId, InetSocketAddress listenAddr, QuicAsyncServerChannel channel, ProtoInitializer initializer, SoContextService context, SoConfig soConfig) {
        super(channelId, listenAddr, listenAddr.getPort(), channel, initializer, context, soConfig);
        this.server = channel;
        this.boundAddress = listenAddr;
    }

    byte[] addressTokenFrame(SocketAddress target, QuicVersion version) throws GeneralSecurityException {
        return this.server == null ? null : this.server.addressTokenFrame(target, version);
    }

    QuicAsyncServerChannel serverChannel() {
        return this.server;
    }

    int cachedTicketCount() {
        return this.server.cachedTicketCount();
    }

    void boundTo(InetSocketAddress address) {
        this.boundAddress = address;
    }

    @Override
    public SocketAddress getLocalAddr() {
        return this.boundAddress;
    }

    @Override
    public int getListenPort() {
        return this.boundAddress.getPort();
    }
}
