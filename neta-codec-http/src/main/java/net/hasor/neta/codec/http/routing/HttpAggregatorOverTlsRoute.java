/*
 * Copyright 2008-2009 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0.
 * See the LICENSE.txt file for the full license.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
package net.hasor.neta.codec.http.routing;
import net.hasor.neta.bytebuf.ByteBuf;
import net.hasor.neta.channel.ProtoContext;
import net.hasor.neta.channel.data.ProtoRcvQueue;
import net.hasor.neta.channel.data.ProtoSndQueue;
import net.hasor.neta.channel.routing.ProtoRoutingDataSelector;

/**
 * HTTPS aggregate route selector using the negotiated TLS application protocol.
 * <p>Like {@link Http2OverTlsRoute}, this selector waits for the TLS handshake and selects
 * HTTP/2 only when ALPN negotiated {@code h2}. A decrypted PRI preface or {@code Upgrade: h2c}
 * cannot override the negotiated protocol. HTTP/2 prior knowledge and legacy h2c detection
 * belong to cleartext {@link HttpAggregatorRoute} entries, not HTTPS entries.</p>
 * <p>Install after {@code SslDuplex} and configure {@link #BRANCH_H1} and {@link #BRANCH_H2}.
 * This selector does not select {@link #BRANCH_H2C}.</p>
 * @author 赵永春 (zyc@hasor.net)
 * @version : 2026-04-08
 * @see Http2OverTlsRoute
 * @see HttpAggregatorRoute
 */
public class HttpAggregatorOverTlsRoute implements ProtoRoutingDataSelector<ByteBuf, ByteBuf>, HttpRouteKey {
    private final Http2OverTlsRoute tlsRoute = new Http2OverTlsRoute();

    @Override
    public String route(ProtoContext context, ProtoRcvQueue<ByteBuf> rcvUp, ProtoSndQueue<ByteBuf> sndDown) {
        return this.tlsRoute.route(context, rcvUp, sndDown);
    }
}
